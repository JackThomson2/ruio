use std::io;
use std::net::{self, SocketAddr};

use ruio_kqueue::{Registration, SharedUdp};
use socket2::SockRef;

use super::datagram::Input;
use super::{
    Read, RecvFrom, RecvFromStream, RecvStream, SendTo, Write, current, first_bound, inet,
};
use crate::buf::{BufPool, IoBuf, IoBufMut};

/// A nonblocking UDP socket bound to the local kqueue.
#[derive(Debug)]
pub struct UdpSocket(Binding);

#[derive(Debug)]
enum Binding {
    Plain(Registration),
    Shared(SharedUdp),
}

impl UdpSocket {
    /// Binds the first address that works in the current runtime. As with
    /// [`std::net::UdpSocket::bind`], host names are resolved synchronously.
    pub fn bind(addr: impl net::ToSocketAddrs) -> io::Result<Self> {
        let handle = current()?;
        let socket = net::UdpSocket::bind(addr)?;
        socket.set_nonblocking(true)?;
        Ok(Self(Binding::Plain(handle.register_owned(socket.into())?)))
    }

    /// Binds one UDP socket per caller to the same local address. With group
    /// membership and connected peers unchanged, unicast packets from a
    /// sender are routed to one eligible member in this process. Senders
    /// need not distribute evenly. To share an ephemeral port, pass the
    /// first member's [`local_addr`](Self::local_addr) to subsequent binds.
    ///
    /// A group has one ingress thread and a bounded queue per member. An
    /// overflowing queue drops new packets instead of sending them to a
    /// different core. Sends, peer selection and socket options remain
    /// native operations on the calling member's independent socket.
    /// Multicast, broadcast and traffic received by other processes are not
    /// covered by the unicast routing guarantee.
    pub fn bind_reuseport(addr: impl net::ToSocketAddrs) -> io::Result<Self> {
        first_bound(addr, SharedUdp::bind).map(|member| Self(Binding::Shared(member)))
    }

    fn socket(&self) -> &Registration {
        match &self.0 {
            Binding::Plain(socket) => socket,
            Binding::Shared(member) => member.socket(),
        }
    }

    fn input(&self) -> Input<'_> {
        match &self.0 {
            Binding::Plain(socket) => Input::Packet(socket),
            Binding::Shared(member) => Input::Shared(member),
        }
    }

    /// Returns the bound IP address and port.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        inet(SockRef::from(self.socket()).local_addr()?)
    }

    /// Returns the connected peer, or [`io::ErrorKind::NotConnected`] if none is set.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        inet(SockRef::from(self.socket()).peer_addr()?)
    }

    /// Selects the peer for [`send`](Self::send) and filters incoming datagrams
    /// to that peer. There is no handshake. Host names are resolved on the
    /// calling thread, and the first address that works is used.
    pub fn connect(&self, addr: impl net::ToSocketAddrs) -> io::Result<()> {
        let mut last = None;
        for peer in addr.to_socket_addrs()? {
            let result = match &self.0 {
                Binding::Plain(socket) => SockRef::from(socket).connect(&peer.into()),
                Binding::Shared(member) => member.connect(peer),
            };
            match result {
                Ok(()) => return Ok(()),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no peer address")))
    }

    /// Sets `SO_BROADCAST`, which allows sending to broadcast addresses.
    pub fn set_broadcast(&self, broadcast: bool) -> io::Result<()> {
        SockRef::from(self.socket()).set_broadcast(broadcast)
    }

    /// Returns whether `SO_BROADCAST` is enabled.
    pub fn broadcast(&self) -> io::Result<bool> {
        SockRef::from(self.socket()).broadcast()
    }

    /// Sends the initialized bytes as one datagram to the connected peer,
    /// even when `buf` is empty.
    pub fn send<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
        Write::packet(self.socket(), buf)
    }

    /// Receives one datagram, from the selected peer on a connected socket.
    /// Returns the number of bytes copied, discarding any tail that did not fit.
    pub fn recv<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
        Read::new(self.input(), buf)
    }

    /// Receives datagrams into buffers of `pool` without their sender
    /// addresses; see [`RecvStream`].
    pub fn recv_stream(&self, pool: &BufPool) -> RecvStream<'_> {
        RecvStream::packets(self.input(), pool)
    }

    /// Receives datagrams and their sender addresses into buffers of `pool`;
    /// see [`RecvFromStream`].
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] if there is no room for a
    /// payload after leaving out the header and address.
    pub fn recv_from_stream(&self, pool: &BufPool) -> io::Result<RecvFromStream<'_>> {
        RecvFromStream::new(self.input(), pool, self.local_addr()?)
    }

    /// Sends the initialized bytes as one datagram, even when `buf` is empty.
    pub fn send_to<B: IoBuf>(&self, buf: B, addr: SocketAddr) -> SendTo<'_, B> {
        SendTo::new(self.socket(), buf, Ok(addr.into()))
    }

    /// Receives one datagram and its sender. The result counts the bytes
    /// copied; any tail beyond the buffer's capacity is discarded.
    pub fn recv_from<B: IoBufMut>(&self, buf: B) -> RecvFrom<'_, B> {
        RecvFrom::new(self.input(), buf, inet)
    }
}
