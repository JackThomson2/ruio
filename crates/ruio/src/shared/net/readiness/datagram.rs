use std::io;
use std::mem::MaybeUninit;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use super::engine::{Interest, Registration};
#[cfg(ruio_kqueue)]
use socket2::MaybeUninitSlice;
use socket2::{SockAddr, SockAddrStorage, SockRef};

#[cfg(ruio_kqueue)]
use super::{UdpRecvMeta, engine::SharedUdp, udp_message};
use super::{initialized, op::Operation, stream::recv_stream, writable};
use crate::buf::{BufResult, IoBuf, IoBufMut};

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
    let recv = |addr, addrlen| {
        // SAFETY: dst is writable for its length; read_addr supplies the
        // address storage and its initialized length.
        unsafe {
            libc::recvfrom(
                socket.as_raw_fd(),
                dst.as_mut_ptr().cast(),
                dst.len(),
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
    let len = dst.len().min(super::MAX_BYTES);
    let (n, addr) = recv(&mut dst[..len])?;
    // SAFETY: the callback guarantees that these n bytes were initialized.
    unsafe { buf.set_init(n) };
    Ok((n, addr))
}

/// The same source selects both where to take bytes and where to wait.
/// For a shared UDP member the readable fd signals the inbox, not the
/// member's real socket. No receive may bypass the router.
#[derive(Clone, Copy, Debug)]
pub(super) enum Input<'a> {
    Stream(&'a Registration),
    Packet(&'a Registration),
    #[cfg(ruio_kqueue)]
    Shared(&'a SharedUdp),
}

impl<'a> Input<'a> {
    pub(super) fn registration(self) -> &'a Registration {
        match self {
            Self::Stream(reg) | Self::Packet(reg) => reg,
            #[cfg(ruio_kqueue)]
            Self::Shared(member) => member.readable(),
        }
    }

    pub(super) fn eof(self, n: usize) -> bool {
        n == 0 && matches!(self, Self::Stream(_))
    }

    pub(super) fn peek(self) -> io::Result<()> {
        match self {
            Self::Stream(reg) | Self::Packet(reg) => SockRef::from(reg)
                .peek(&mut [MaybeUninit::uninit()])
                .map(drop),
            #[cfg(ruio_kqueue)]
            Self::Shared(member) => member.peek(),
        }
    }

    pub(super) fn read<B: IoBufMut>(self, buf: &mut B) -> io::Result<usize> {
        match self {
            Self::Stream(_) if buf.bytes_total() == 0 => Ok(0),
            Self::Stream(reg) => {
                // SAFETY: recv without MSG_TRUNC reports only copied bytes.
                unsafe { receive(buf, |dst| Ok((recv_stream(reg, dst)?, ()))) }.map(|(n, ())| n)
            }
            Self::Packet(reg) => {
                // SAFETY: recv without MSG_TRUNC reports only copied bytes.
                unsafe { receive(buf, |dst| Ok((SockRef::from(reg).recv(dst)?, ()))) }
                    .map(|(n, ())| n)
            }
            #[cfg(ruio_kqueue)]
            Self::Shared(member) => shared_packet(member, buf).map(|(n, _, _)| n),
        }
    }

    fn read_from<B: IoBufMut>(self, buf: &mut B) -> io::Result<(usize, SockAddr)> {
        match self {
            Self::Stream(reg) | Self::Packet(reg) => {
                // SAFETY: recv_from reports the number of bytes copied.
                unsafe { receive(buf, |dst| recv_from(&SockRef::from(reg), dst)) }
            }
            #[cfg(ruio_kqueue)]
            Self::Shared(member) => shared_packet(member, buf).map(|(n, from, _)| (n, from.into())),
        }
    }

    #[cfg(ruio_kqueue)]
    pub(super) fn addressed<B: IoBufMut>(self, buf: &mut B) -> io::Result<(SocketAddr, bool)> {
        let reg = match self {
            Self::Stream(reg) | Self::Packet(reg) => reg,
            Self::Shared(member) => {
                return shared_packet(member, buf).map(|(_, from, cut)| (from, cut));
            }
        };
        // SAFETY: recvmsg without input MSG_TRUNC reports the copied
        // length; truncation of the original packet is an output flag.
        let (_, (addr, truncated)) = unsafe {
            receive(buf, |dst| {
                let mut bufs = [MaybeUninitSlice::new(dst)];
                let (n, flags, addr) = SockRef::from(reg).recv_from_vectored(&mut bufs)?;
                Ok((n, (addr, flags.is_truncated())))
            })
        }?;
        Ok((super::inet(addr)?, truncated))
    }

    #[cfg(ruio_kqueue)]
    pub(super) fn message<B: IoBufMut>(self, buf: &mut B) -> io::Result<UdpRecvMeta> {
        match self {
            Self::Packet(reg) => udp_message::recv(reg, buf),
            Self::Shared(member) => {
                let (_, from, cut) = shared_packet(member, buf)?;
                let mut meta = UdpRecvMeta::new(from);
                meta.payload_truncated = cut;
                Ok(meta)
            }
            Self::Stream(_) => Err(io::ErrorKind::Unsupported.into()),
        }
    }
}

#[cfg(ruio_kqueue)]
fn shared_packet<B: IoBufMut>(
    member: &SharedUdp,
    buf: &mut B,
) -> io::Result<(usize, SocketAddr, bool)> {
    let (n, from, cut) = member.recv(writable(buf))?;
    // SAFETY: SharedUdp::recv copied n initialized bytes into the buffer.
    unsafe { buf.set_init(n) };
    Ok((n, from, cut))
}

/// Sends a datagram to an address, returning the buffer on
/// success or error. Dropping a pending send cancels its readiness wait.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct SendTo<'a, B> {
    op: Operation<'a, B>,
    to: Result<SockAddr, Option<io::Error>>,
}

impl<'a, B: IoBuf> SendTo<'a, B> {
    pub(super) fn new(registration: &'a Registration, buf: B, to: io::Result<SockAddr>) -> Self {
        Self {
            op: Operation::new(registration, buf),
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
        op.poll_with(cx, Interest::Writable, |socket, buf| {
            socket.send_to_with_flags(initialized(buf), to, libc::MSG_NOSIGNAL)
        })
    }
}

/// Receives one datagram and its sender, returning the buffer on
/// success or error. Dropping a pending receive leaves the next datagram alone.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct RecvFrom<'a, B, A = SocketAddr> {
    op: Operation<'a, B>,
    input: Input<'a>,
    decode: fn(SockAddr) -> io::Result<A>,
}

impl<'a, B: IoBufMut, A> RecvFrom<'a, B, A> {
    pub(super) fn new(input: Input<'a>, buf: B, decode: fn(SockAddr) -> io::Result<A>) -> Self {
        Self {
            op: Operation::new(input.registration(), buf),
            input,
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
        let Self { op, input, decode } = self.get_mut();
        op.poll(cx, |cx, reg, wait, buf| {
            super::poll_retry(cx, wait, reg, Interest::Readable, || {
                let (n, from) = input.read_from(buf)?;
                Ok((n, decode(from)?))
            })
        })
    }
}
