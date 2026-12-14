//! Readiness for nonblocking calls on a UDP socket.

use std::fmt;
use std::future::poll_fn;
use std::io;
use std::net::{SocketAddr, UdpSocket as StdUdp};
#[cfg(unix)]
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
#[cfg(windows)]
use std::os::windows::io::{AsRawSocket, AsSocket, BorrowedSocket, RawSocket};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Mutex, PoisonError};
use std::task::{Context, Poll, Waker, ready};

use crate::io::portable::Interest;

// The engine's half: `Socket`, the standard library's socket with what the
// engine keeps to wait on it, which it dereferences to; `Wait`, one wait
// for the socket to be ready one way; and `UdpSocket::poll_level`, which
// waits with one.
#[cfg_attr(ruio_uring, path = "../../../uring/portable_udp/backend.rs")]
#[cfg_attr(ruio_iocp, path = "../../../iocp/portable_udp/backend.rs")]
#[cfg_attr(any(ruio_epoll, ruio_kqueue), path = "udp_readiness.rs")]
mod backend;
use backend::{Socket, Wait};

struct Receiver(Mutex<ReceiveState>);

struct ReceiveState {
    // None while a poll runs. The backend can call waker or reactor code;
    // no user code may run with the receive mutex held.
    wait: Option<Wait>,
    next: Option<Waker>,
}

impl Default for Receiver {
    fn default() -> Self {
        Self(Mutex::new(ReceiveState {
            wait: Some(Wait::default()),
            next: None,
        }))
    }
}

impl Receiver {
    fn poll(
        &self,
        cx: &mut Context<'_>,
        op: impl FnOnce(&mut Wait, &mut Context<'_>) -> Poll<io::Result<()>>,
    ) -> Poll<io::Result<()>> {
        let waker = cx.waker().clone();
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(wait) = state.wait.take() else {
            let previous = state.next.replace(waker);
            drop(state);
            drop(previous);
            return Poll::Pending;
        };
        drop(state);
        let mut polling = Receiving {
            receiver: self,
            wait,
        };
        op(&mut polling.wait, cx)
    }
}

/// Return the wait even if a reactor panics. A concurrent caller that
/// could not reach the backend must get another poll.
struct Receiving<'a> {
    receiver: &'a Receiver,
    wait: Wait,
}

impl Drop for Receiving<'_> {
    fn drop(&mut self) {
        let next = {
            let mut state = self
                .receiver
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.wait = Some(std::mem::take(&mut self.wait));
            state.next.take()
        };
        if let Some(waker) = next {
            waker.wake();
        }
    }
}

#[derive(Clone, Copy)]
enum Direction {
    Read = 1,
    Write = 2,
}

/// An already-bound UDP socket for a caller that sends and receives its own
/// datagrams, for example with a QUIC library's batched message calls.
/// This type only waits for readiness: a wait never consumes a packet or
/// borrows the caller's buffers.
///
/// The socket is `Send + Sync`. Waits use a ruio runtime or its configured
/// [foreign socket reactor](crate::io::set_foreign_reactor), or fall back to
/// a configured foreign ring, epoll instance, kqueue or completion port. A
/// wait with no target returns `Unsupported`. Immediate calls through
/// [`try_io`](Self::try_io) need no runtime. A pending native wait on
/// io_uring or Windows stays on the engine that armed it; keep that engine
/// running. On epoll and kqueue the wait follows the polling runtime. On
/// Windows the socket itself is not attached to a port.
///
/// ```
/// use std::future::poll_fn;
/// use std::net::UdpSocket as StdUdp;
/// use ruio::io::portable::Interest;
/// use ruio::net::portable::UdpSocket;
///
/// # ruio::Runtime::new()?.block_on(async {
/// let socket = UdpSocket::from_std(StdUdp::bind("127.0.0.1:0")?)?;
/// let peer = StdUdp::bind("127.0.0.1:0")?;
/// peer.send_to(b"hello", socket.local_addr()?)?;
/// let mut buf = [0; 32];
/// let n = loop {
///     poll_fn(|cx| socket.poll_recv_ready(cx)).await?;
///     match socket.try_io(Interest::READABLE, |s| s.recv(&mut buf)) {
///         Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
///         result => break result?,
///     }
/// };
/// assert_eq!(&buf[..n], b"hello");
/// # Ok::<(), std::io::Error>(())
/// # })?;
/// # Ok::<(), std::io::Error>(())
/// ```
pub struct UdpSocket {
    // Cancel a retained receive poll before closing its socket.
    read: Receiver,
    // Readiness hints only; the system call decides whether I/O can proceed.
    ready: AtomicU8,
    socket: Socket,
}

impl UdpSocket {
    /// Adopts `socket` in place and makes it nonblocking, without a runtime
    /// or a second bind. Socket options, peer and local address are kept.
    /// Do not change its blocking mode (including through a duplicate)
    /// while using it here.
    pub fn from_std(socket: StdUdp) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        Ok(Self {
            read: Receiver::default(),
            ready: AtomicU8::new(0),
            socket: Socket::new(socket),
        })
    }

    /// The socket's local address.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// Polls for the next receive opportunity. Like Tokio's poll method
    /// this retains one receive wait per socket; the latest waker replaces
    /// the previous one. Readiness is a hint, not a datagram count.
    pub fn poll_recv_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_ready(cx, Direction::Read, |cx| {
            self.read
                .poll(cx, |wait, cx| self.poll_level(cx, Direction::Read, wait))
        })
    }

    /// Waits for room to send. Each future has an independent wait; dropping
    /// or moving one sender does not replace another sender's waker.
    pub async fn writable(&self) -> io::Result<()> {
        let mut wait = Wait::default();
        poll_fn(|cx| {
            self.poll_ready(cx, Direction::Write, |cx| {
                self.poll_level(cx, Direction::Write, &mut wait)
            })
        })
        .await
    }

    /// Runs `call` once on the original nonblocking socket. Only `WouldBlock`
    /// invalidates readiness, and only for the given direction. In particular
    /// a zero-length datagram is a successful message, not EOF. Errors other
    /// than `WouldBlock` pass through without retrying.
    ///
    /// Supply exactly [`Interest::READABLE`] or [`Interest::WRITABLE`],
    /// matching the one operation performed, otherwise `InvalidInput` is
    /// returned without calling the closure.
    pub fn try_io<R>(
        &self,
        interest: Interest,
        call: impl FnOnce(&StdUdp) -> io::Result<R>,
    ) -> io::Result<R> {
        let direction = match interest {
            Interest::READABLE => Direction::Read,
            Interest::WRITABLE => Direction::Write,
            _ => return Err(io::ErrorKind::InvalidInput.into()),
        };
        let result = call(&self.socket);
        if result
            .as_ref()
            .is_err_and(|e| e.kind() == io::ErrorKind::WouldBlock)
        {
            self.ready.fetch_and(!(direction as u8), Ordering::Relaxed);
        }
        result
    }

    fn poll_ready(
        &self,
        cx: &mut Context<'_>,
        direction: Direction,
        poll: impl FnOnce(&mut Context<'_>) -> Poll<io::Result<()>>,
    ) -> Poll<io::Result<()>> {
        let budget = ready!(crate::coop::poll_proceed(cx));
        let bit = direction as u8;
        // Relaxed: hints publish no user data. Clearing a racing hint is
        // safe because the next wait checks the current socket level.
        if self.ready.load(Ordering::Relaxed) & bit == 0 {
            ready!(poll(cx))?;
            self.ready.fetch_or(bit, Ordering::Relaxed);
        }
        budget.made_progress();
        Poll::Ready(Ok(()))
    }
}

#[cfg(unix)]
impl AsFd for UdpSocket {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.socket.as_fd()
    }
}

#[cfg(unix)]
impl AsRawFd for UdpSocket {
    fn as_raw_fd(&self) -> RawFd {
        self.as_fd().as_raw_fd()
    }
}

#[cfg(windows)]
impl AsSocket for UdpSocket {
    fn as_socket(&self) -> BorrowedSocket<'_> {
        self.socket.as_socket()
    }
}

#[cfg(windows)]
impl AsRawSocket for UdpSocket {
    fn as_raw_socket(&self) -> RawSocket {
        self.as_socket().as_raw_socket()
    }
}

impl fmt::Debug for UdpSocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UdpSocket")
            .field("socket", &self.socket)
            .finish_non_exhaustive()
    }
}
