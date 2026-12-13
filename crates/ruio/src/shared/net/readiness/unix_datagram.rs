use std::io;
use std::os::fd::{AsFd, AsRawFd};
use std::path::Path;

use super::engine::Registration;
use socket2::{Domain, SockRef, Type};

use super::datagram::{Input, read_addr};
use super::{
    Read, RecvFrom, RecvStream, SendTo, UnixAddr, Write, backend, current, pathname, unix_addr,
};
use crate::buf::{BufPool, IoBuf, IoBufMut};

/// A nonblocking Unix datagram socket bound to the current runtime.
#[derive(Debug)]
pub struct UnixDatagram(Registration);

impl UnixDatagram {
    /// Binds a new socket at `path`. An existing entry is not replaced, and
    /// the caller is responsible for removing the pathname after use.
    pub fn bind(path: impl AsRef<Path>) -> io::Result<Self> {
        let addr = pathname(path.as_ref())?;
        let socket = Self::unbound()?;
        SockRef::from(&socket.0).bind(&addr)?;
        Ok(socket)
    }

    /// Creates a socket without a pathname on the current runtime.
    pub fn unbound() -> io::Result<Self> {
        let handle = current()?;
        let socket = backend::socket(Domain::UNIX, Type::DGRAM)?;
        handle.register_owned(socket.into()).map(Self)
    }

    /// Makes two connected, unnamed datagram sockets on the current runtime.
    pub fn pair() -> io::Result<(Self, Self)> {
        let handle = current()?;
        let (a, b) = backend::pair(Type::DGRAM)?;
        Ok((
            Self(handle.register_owned(a.into())?),
            Self(handle.register_owned(b.into())?),
        ))
    }

    /// Sets the peer for [`send`](Self::send) to the socket bound to `path`.
    pub fn connect(&self, path: impl AsRef<Path>) -> io::Result<()> {
        SockRef::from(&self.0).connect(&pathname(path.as_ref())?)
    }

    /// Returns the local address, which may be unnamed.
    pub fn local_addr(&self) -> io::Result<UnixAddr> {
        unix_addr(SockRef::from(&self.0).local_addr()?)
    }

    /// Returns the connected peer, which may be unnamed, or
    /// [`io::ErrorKind::NotConnected`] if no peer is set.
    pub fn peer_addr(&self) -> io::Result<UnixAddr> {
        let peer = |addr, len| {
            // SAFETY: read_addr supplies the address storage and length.
            unsafe { libc::getpeername(self.0.as_fd().as_raw_fd(), addr, len) as isize }
        };
        // SAFETY: getpeername writes the peer address and its length.
        let (_, addr) = unsafe { read_addr(peer) }?;
        unix_addr(addr)
    }

    /// Sends the initialized bytes as one datagram to the connected peer,
    /// even when `buf` is empty.
    pub fn send<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
        Write::packet(&self.0, buf)
    }

    /// Receives one datagram. Returns the number of bytes copied, discarding
    /// any tail that did not fit, even if the buffer has zero capacity.
    pub fn recv<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
        Read::new(Input::Packet(&self.0), buf)
    }

    /// Receives datagrams into buffers of `pool` without their sender
    /// addresses; see [`RecvStream`].
    pub fn recv_stream(&self, pool: &BufPool) -> RecvStream<'_> {
        RecvStream::packets(Input::Packet(&self.0), pool)
    }

    /// Sends the initialized bytes as one datagram to `path`, even when
    /// `buf` is empty. An invalid pathname returns `InvalidInput`.
    pub fn send_to<B: IoBuf>(&self, buf: B, path: impl AsRef<Path>) -> SendTo<'_, B> {
        SendTo::new(&self.0, buf, pathname(path.as_ref()))
    }

    /// Sends a datagram to `addr`, such as the address from
    /// [`recv_from`](Self::recv_from). An unnamed address returns `InvalidInput`.
    pub fn send_to_addr<B: IoBuf>(&self, buf: B, addr: &UnixAddr) -> SendTo<'_, B> {
        self.send_to(buf, addr.as_pathname().unwrap_or_else(|| Path::new("")))
    }

    /// Receives one datagram and its sender, which may be unnamed. The result
    /// counts the bytes copied; any tail beyond the buffer's capacity is discarded.
    pub fn recv_from<B: IoBufMut>(&self, buf: B) -> RecvFrom<'_, B, UnixAddr> {
        RecvFrom::new(Input::Packet(&self.0), buf, unix_addr)
    }
}
