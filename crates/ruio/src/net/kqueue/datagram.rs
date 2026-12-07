use std::io;
use std::mem::MaybeUninit;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ruio_kqueue::{Readiness, Registration};
use socket2::{SockAddr, SockAddrStorage, SockRef};

use super::{initialized, poll_retry, writable};
use crate::buf::{BufResult, IoBuf, IoBufMut};
use crate::time::{Sleep, sleep};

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
                Err(io::ErrorKind::TimedOut.into())
            }
        };
        self.complete(result)
    }

    fn complete<T>(&mut self, result: io::Result<T>) -> Poll<BufResult<T, B>> {
        self.wait = None;
        self.limit = Limit::Started(None);
        Poll::Ready((result, self.buf.take().expect("polled after completion")))
    }
}

/// Darwin can report the full, untruncated length of a Unix address that
/// does not fit in sockaddr_storage. Check it before building a SockAddr.
///
/// # Safety
/// `read` must be a socket syscall that writes the address and its length.
pub(super) unsafe fn read_addr(
    read: impl FnOnce(*mut libc::sockaddr, *mut libc::socklen_t) -> libc::ssize_t,
) -> io::Result<(usize, SockAddr)> {
    let init = |addr: *mut SockAddrStorage, len: *mut libc::socklen_t| {
        // SAFETY: try_init supplies a pointer to its initialized length.
        let len = unsafe { &mut *len };
        let capacity = *len;
        let n = read(addr.cast(), len);
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        if *len > capacity {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated socket address",
            ));
        }
        Ok(n as usize)
    };
    // SAFETY: read is a socket syscall writing the address into the
    // zeroed storage, and init rejects lengths beyond that storage.
    unsafe { SockAddr::try_init(init) }
}

fn recv_from(socket: &SockRef<'_>, dst: &mut [MaybeUninit<u8>]) -> io::Result<(usize, SockAddr)> {
    // Darwin rejects lengths of INT_MAX or greater in socket syscalls.
    let len = dst.len().min(libc::c_int::MAX as usize - 1);
    let recv = |addr, addrlen| {
        // SAFETY: dst has room for len bytes; read_addr supplies the
        // address storage and its initialized length.
        unsafe {
            libc::recvfrom(
                socket.as_raw_fd(),
                dst.as_mut_ptr().cast(),
                len,
                0,
                addr,
                addrlen,
            )
        }
    };
    // SAFETY: recvfrom writes the source address and its length.
    unsafe { read_addr(recv) }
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

/// Sends a datagram to a connected peer, returning the buffer on success or error.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct Write<'a, B>(DatagramOp<'a, B>);

impl<'a, B: IoBuf> Write<'a, B> {
    pub(super) fn new(registration: &'a Registration, buf: B) -> Self {
        Self(DatagramOp::new(registration, buf))
    }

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
            socket.send_with_flags(initialized(buf), libc::MSG_NOSIGNAL)
        })
    }
}

/// Receives one datagram, returning the buffer on success or error.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct Read<'a, B>(DatagramOp<'a, B>);

impl<'a, B: IoBufMut> Read<'a, B> {
    pub(super) fn new(registration: &'a Registration, buf: B) -> Self {
        Self(DatagramOp::new(registration, buf))
    }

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

/// Sends a datagram to an address, returning the buffer on
/// success or error. Dropping a pending send cancels its readiness wait.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct SendTo<'a, B> {
    op: DatagramOp<'a, B>,
    to: Result<SockAddr, Option<io::Error>>,
}

impl<'a, B: IoBuf> SendTo<'a, B> {
    pub(super) fn new(registration: &'a Registration, buf: B, to: io::Result<SockAddr>) -> Self {
        Self {
            op: DatagramOp::new(registration, buf),
            to: to.map_err(Some),
        }
    }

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
        let to = match to {
            Ok(to) => to,
            Err(error) => return op.complete(Err(error.take().expect("polled after completion"))),
        };
        op.poll_with(cx, Registration::writable, |socket, buf| {
            socket.send_to_with_flags(initialized(buf), to, libc::MSG_NOSIGNAL)
        })
    }
}

/// Receives one datagram and its sender, returning the buffer on
/// success or error. Dropping a pending receive leaves the next datagram alone.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct RecvFrom<'a, B, A = SocketAddr> {
    op: DatagramOp<'a, B>,
    decode: fn(SockAddr) -> io::Result<A>,
}

impl<'a, B: IoBufMut, A> RecvFrom<'a, B, A> {
    pub(super) fn new(
        registration: &'a Registration,
        buf: B,
        decode: fn(SockAddr) -> io::Result<A>,
    ) -> Self {
        Self {
            op: DatagramOp::new(registration, buf),
            decode,
        }
    }

    /// Bounds the receive from its first poll, returning `TimedOut` and the buffer.
    /// Has no effect once the receive has started.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.timeout(duration);
        self
    }
}

impl<B: IoBufMut, A> Future for RecvFrom<'_, B, A> {
    type Output = BufResult<(usize, A), B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self { op, decode } = self.get_mut();
        op.poll_with(cx, Registration::readable, |socket, buf| {
            // SAFETY: recv_from reports the number of bytes copied.
            let (n, from) = unsafe { receive(buf, |dst| recv_from(socket, dst))? };
            Ok((n, decode(from)?))
        })
    }
}
