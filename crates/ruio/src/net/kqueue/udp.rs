use std::io;
use std::mem::MaybeUninit;
use std::net::{self, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ruio_kqueue::{Readiness, Registration};
use socket2::{SockAddr, SockRef};

use super::{current, inet, initialized, poll_retry, writable};
use crate::buf::{BufResult, IoBuf, IoBufMut};
use crate::time::{Sleep, sleep};

/// A nonblocking UDP socket bound to the local kqueue.
#[derive(Debug)]
pub struct UdpSocket(Registration);

impl UdpSocket {
    /// Binds the first address that works in the current runtime. As with
    /// [`std::net::UdpSocket::bind`], host names are resolved synchronously.
    pub fn bind(addr: impl net::ToSocketAddrs) -> io::Result<Self> {
        let handle = current()?;
        let socket = net::UdpSocket::bind(addr)?;
        socket.set_nonblocking(true)?;
        Ok(Self(handle.register_owned(socket.into())?))
    }

    /// Returns the bound IP address and port.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        inet(SockRef::from(&self.0).local_addr()?)
    }

    /// Returns the connected peer, or [`io::ErrorKind::NotConnected`] if none is set.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        inet(SockRef::from(&self.0).peer_addr()?)
    }

    /// Selects the peer for [`send`](Self::send) and filters incoming datagrams
    /// to that peer. There is no handshake. Host names are resolved on the
    /// calling thread, and the first address that works is used.
    pub fn connect(&self, addr: impl net::ToSocketAddrs) -> io::Result<()> {
        let socket = SockRef::from(&self.0);
        let mut last = None;
        for peer in addr.to_socket_addrs()? {
            match socket.connect(&peer.into()) {
                Ok(()) => return Ok(()),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no peer address")))
    }

    /// Sends the initialized bytes as one datagram to the connected peer,
    /// even when `buf` is empty.
    pub fn send<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
        Write(DatagramOp::new(&self.0, buf))
    }

    /// Receives one datagram, from the selected peer on a connected socket.
    /// Returns the number of bytes copied, discarding any tail that did not fit.
    pub fn recv<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
        Read(DatagramOp::new(&self.0, buf))
    }

    /// Sends the initialized bytes as one datagram, even when `buf` is empty.
    pub fn send_to<B: IoBuf>(&self, buf: B, addr: SocketAddr) -> SendTo<'_, B> {
        SendTo {
            op: DatagramOp::new(&self.0, buf),
            to: addr.into(),
        }
    }

    /// Receives one datagram and its sender. The result counts the bytes
    /// copied; any tail beyond the buffer's capacity is discarded.
    pub fn recv_from<B: IoBufMut>(&self, buf: B) -> RecvFrom<'_, B> {
        RecvFrom(DatagramOp::new(&self.0, buf))
    }
}

/// While a call would block, only its readiness wait is in the kernel;
/// the operation keeps its buffer and can return it immediately on timeout.
#[derive(Debug)]
struct DatagramOp<'a, B> {
    registration: &'a Registration,
    buf: Option<B>,
    wait: Option<Readiness>,
    limit: Limit,
}

#[derive(Debug)]
enum Limit {
    BeforePoll(Option<Duration>),
    Started(Option<Sleep>),
}

// No field is structurally pinned; the buffer may move as IoBuf promises.
impl<B: IoBuf> Unpin for DatagramOp<'_, B> {}

impl<'a, B: IoBuf> DatagramOp<'a, B> {
    fn new(registration: &'a Registration, buf: B) -> Self {
        Self {
            registration,
            buf: Some(buf),
            wait: None,
            limit: Limit::BeforePoll(None),
        }
    }

    fn timeout(&mut self, duration: Duration) {
        if let Limit::BeforePoll(limit) = &mut self.limit {
            *limit = Some(duration);
        }
    }

    fn poll_with<T>(
        &mut self,
        cx: &mut Context<'_>,
        ready: fn(&Registration) -> Readiness,
        mut syscall: impl FnMut(&SockRef<'_>, &mut B) -> io::Result<T>,
    ) -> Poll<BufResult<T, B>> {
        if let Limit::BeforePoll(limit) = self.limit {
            self.limit = Limit::Started(limit.map(sleep));
        }
        let buf = self.buf.as_mut().expect("polled after completion");
        let socket = SockRef::from(self.registration);
        let result = match poll_retry(cx, &mut self.wait, self.registration, ready, || {
            syscall(&socket, buf)
        }) {
            Poll::Ready(result) => result,
            Poll::Pending => {
                let Limit::Started(Some(timer)) = &mut self.limit else {
                    return Poll::Pending;
                };
                ready!(Pin::new(timer).poll(cx));
                self.wait = None;
                Err(io::ErrorKind::TimedOut.into())
            }
        };
        self.limit = Limit::Started(None);
        Poll::Ready((result, self.buf.take().unwrap()))
    }
}

/// Both forms consume one whole datagram, even when the caller has no room.
/// The callback selects recv or recv_from; its count is used to initialize `buf`.
///
/// # Safety
/// On success `recv` must have initialized the first `n` bytes of its slice,
/// where `n` is the returned count and cannot exceed the slice length.
unsafe fn receive<B: IoBufMut, A>(
    buf: &mut B,
    recv: impl FnOnce(&mut [MaybeUninit<u8>]) -> io::Result<(usize, A)>,
) -> io::Result<(usize, A)> {
    let dst = writable(buf);
    if dst.is_empty() {
        // Consume the packet even with no room for payload. Do not count
        // the scratch byte as part of the caller's buffer.
        let (_, addr) = recv(&mut [MaybeUninit::uninit()])?;
        return Ok((0, addr));
    }
    let (n, addr) = recv(dst)?;
    // SAFETY: the callback guarantees that these n bytes were initialized.
    unsafe { buf.set_init(n) };
    Ok((n, addr))
}

/// The future of [`UdpSocket::send`]. Returns the original buffer on success or error.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct Write<'a, B>(DatagramOp<'a, B>);

impl<B: IoBuf> Write<'_, B> {
    /// Bounds the send from its first poll, returning `TimedOut` and the buffer.
    /// Has no effect once the send has started.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.0.timeout(duration);
        self
    }
}

impl<B: IoBuf> Future for Write<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_with(cx, Registration::writable, |socket, buf| {
            socket.send(initialized(buf))
        })
    }
}

/// The future of [`UdpSocket::recv`]. Returns the original buffer on success or error.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct Read<'a, B>(DatagramOp<'a, B>);

impl<B: IoBufMut> Read<'_, B> {
    /// Bounds the receive from its first poll, returning `TimedOut` and the buffer.
    /// Has no effect once the receive has started.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.0.timeout(duration);
        self
    }
}

impl<B: IoBufMut> Future for Read<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_with(cx, Registration::readable, |socket, buf| {
            // SAFETY: recv without MSG_TRUNC reports the number of bytes copied.
            let (n, ()) = unsafe { receive(buf, |dst| Ok((socket.recv(dst)?, ())))? };
            Ok(n)
        })
    }
}

/// The future of [`UdpSocket::send_to`]. Returns the original buffer on
/// success or error. Dropping a pending send cancels its readiness wait.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct SendTo<'a, B> {
    op: DatagramOp<'a, B>,
    to: SockAddr,
}

impl<B: IoBuf> SendTo<'_, B> {
    /// Bounds the send from its first poll, returning `TimedOut` and the buffer.
    /// Has no effect once the send has started.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.timeout(duration);
        self
    }
}

impl<B: IoBuf> Future for SendTo<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self { op, to } = self.get_mut();
        op.poll_with(cx, Registration::writable, |socket, buf| {
            socket.send_to(initialized(buf), to)
        })
    }
}

/// The future of [`UdpSocket::recv_from`]. Returns the original buffer on
/// success or error. Dropping a pending receive leaves the next datagram alone.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct RecvFrom<'a, B>(DatagramOp<'a, B>);

impl<B: IoBufMut> RecvFrom<'_, B> {
    /// Bounds the receive from its first poll, returning `TimedOut` and the buffer.
    /// Has no effect once the receive has started.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.0.timeout(duration);
        self
    }
}

impl<B: IoBufMut> Future for RecvFrom<'_, B> {
    type Output = BufResult<(usize, SocketAddr), B>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_with(cx, Registration::readable, |socket, buf| {
            // SAFETY: recv_from without MSG_TRUNC reports the number of bytes copied.
            let (n, from) = unsafe { receive(buf, |dst| socket.recv_from(dst))? };
            Ok((n, inet(from)?))
        })
    }
}
