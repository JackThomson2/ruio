use std::io;
use std::net::{self, SocketAddr};

use ruio_kqueue::Registration;
use socket2::SockRef;

use super::{Read, RecvFrom, RecvFromStream, RecvStream, SendTo, Write, current, inet};
use crate::buf::{BufPool, IoBuf, IoBufMut};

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

    /// Sets `SO_BROADCAST`, which allows sending to broadcast addresses.
    pub fn set_broadcast(&self, broadcast: bool) -> io::Result<()> {
        SockRef::from(&self.0).set_broadcast(broadcast)
    }

    /// Returns whether `SO_BROADCAST` is enabled.
    pub fn broadcast(&self) -> io::Result<bool> {
        SockRef::from(&self.0).broadcast()
    }

    /// Sends the initialized bytes as one datagram to the connected peer,
    /// even when `buf` is empty.
    pub fn send<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
        Write::packet(&self.0, buf)
    }

    /// Receives one datagram, from the selected peer on a connected socket.
    /// Returns the number of bytes copied, discarding any tail that did not fit.
    pub fn recv<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
        Read::packet(&self.0, buf)
    }

    /// Receives datagrams into buffers of `pool` without their sender
    /// addresses; see [`RecvStream`].
    pub fn recv_stream(&self, pool: &BufPool) -> RecvStream<'_> {
        RecvStream::packets(&self.0, pool)
    }

    /// Receives datagrams and their sender addresses into buffers of `pool`;
    /// see [`RecvFromStream`].
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] if there is no room for a
    /// payload after leaving out the header and address.
    pub fn recv_from_stream(&self, pool: &BufPool) -> io::Result<RecvFromStream<'_>> {
        RecvFromStream::new(&self.0, pool, self.local_addr()?)
    }

    /// Sends the initialized bytes as one datagram, even when `buf` is empty.
    pub fn send_to<B: IoBuf>(&self, buf: B, addr: SocketAddr) -> SendTo<'_, B> {
        SendTo::new(&self.0, buf, Ok(addr.into()))
    }

    /// Receives one datagram and its sender. The result counts the bytes
    /// copied; any tail beyond the buffer's capacity is discarded.
    pub fn recv_from<B: IoBufMut>(&self, buf: B) -> RecvFrom<'_, B> {
        RecvFrom::new(&self.0, buf, inet)
    }
}
