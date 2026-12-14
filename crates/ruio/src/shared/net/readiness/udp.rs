use std::io;
use std::net::{self, SocketAddr};

use socket2::SockRef;

use super::datagram::Input;
use super::engine::Registration;
use super::{
    Read, RecvFrom, RecvFromStream, RecvMsgStream, RecvStream, SendBatch, SendMsg, SendMsgBatch,
    SendTo, SendToBatch, UdpCapabilities, UdpRecvOptions, UdpSendMeta, Write, current, inet,
};
use crate::buf::{BufPool, IoBuf, IoBufMut};

// The system's half: its calls that take several datagrams at once, the
// socket options and control messages that carry a packet's metadata, and
// what a socket is bound as where sockets share a port.
#[cfg_attr(ruio_epoll, path = "../../../epoll/net/udp/backend.rs")]
#[cfg_attr(ruio_kqueue, path = "../../../kqueue/net/udp/backend.rs")]
pub(super) mod backend;
use backend::Binding;

/// A nonblocking UDP socket bound to the current runtime.
#[derive(Debug)]
pub struct UdpSocket(Binding);

impl UdpSocket {
    /// Binds the first address that works in the current runtime. As with
    /// [`std::net::UdpSocket::bind`], host names are resolved synchronously.
    pub fn bind(addr: impl net::ToSocketAddrs) -> io::Result<Self> {
        let handle = current()?;
        let socket = net::UdpSocket::bind(addr)?;
        socket.set_nonblocking(true)?;
        Ok(Self(handle.register_owned(socket.into())?.into()))
    }

    /// Adopts the original socket, keeping its binding, peer and queued data.
    /// The socket becomes nonblocking and is registered on the current runtime.
    #[cfg_attr(
        ruio_kqueue,
        doc = "Returns `Unsupported` if `SO_DONTTRUNC` is enabled, since its reads
can leave a partial datagram queued."
    )]
    pub fn from_std_with_messages(
        socket: net::UdpSocket,
        options: UdpRecvOptions,
    ) -> io::Result<(Self, UdpCapabilities)> {
        let handle = current()?;
        let capabilities = backend::adopt(&SockRef::from(&socket), options)?;
        socket.set_nonblocking(true)?;
        let socket = Self(handle.register_owned(socket.into())?.into());
        Ok((socket, capabilities))
    }

    /// Enables the requested receive controls when available. Options already
    /// enabled on the socket are left in place.
    #[cfg_attr(
        ruio_kqueue,
        doc = "Reuseport members receive through an inbox that does not carry
optional controls. Darling uses payloads and peer addresses only; its
controls do not use the native ABI."
    )]
    #[cfg_attr(
        ruio_epoll,
        doc = "Only use [`recv_msg_stream`](Self::recv_msg_stream) to receive if
coalescing is enabled; ordinary receives cannot report a stride."
    )]
    pub fn configure_messages(&mut self, options: UdpRecvOptions) -> io::Result<UdpCapabilities> {
        self.0.configure(options)
    }

    fn socket(&self) -> &Registration {
        self.0.socket()
    }

    fn input(&self) -> Input<'_> {
        self.0.input()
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
            match self.0.connect(peer) {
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

    /// Sends a batch of datagrams to the connected peer in a single batched
    /// syscall (`sendmsg_x` on Darwin and `sendmmsg` on Linux, up to 64
    /// datagrams per call). Returns the number of datagrams sent from the
    /// front of `bufs` along with the original `Vec`.
    pub fn send_batch<B: IoBuf>(&self, bufs: Vec<B>) -> SendBatch<'_, B> {
        SendBatch::new(self.socket(), bufs)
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

    /// Receives datagrams and available packet metadata, using each lease's
    /// full capacity for payload.
    #[cfg_attr(
        ruio_kqueue,
        doc = "Reuseport members yield inbox datagrams with no optional metadata."
    )]
    #[cfg_attr(
        ruio_epoll,
        doc = "A coalesced receive is one item: size the pool's buffers for the
largest, and use [`UdpMessage::stride`](super::UdpMessage::stride) before
handing its data to a packet consumer."
    )]
    pub fn recv_msg_stream(&self, pool: &BufPool) -> io::Result<RecvMsgStream<'_>> {
        Ok(RecvMsgStream::new(self.input(), pool))
    }

    /// Sends one datagram to the given destination, with per-packet source
    /// and ECN controls if supported.
    #[cfg_attr(ruio_kqueue, doc = "Segmentation is unsupported.")]
    #[cfg_attr(
        ruio_epoll,
        doc = "A send with a segment size goes out as the datagrams that size
makes of the buffer, and fails if the route or the kernel cannot carry them:
it is not retried as one datagram."
    )]
    /// The send fails rather than transmitting without a requested control
    /// on providers known not to honor it.
    /// Like [`send_to`](Self::send_to), this uses a native addressed send;
    /// use [`send`](Self::send) for a connected socket.
    pub fn send_msg<B: IoBuf>(&self, buf: B, meta: UdpSendMeta) -> SendMsg<'_, B> {
        SendMsg::new(self.socket(), buf, meta)
    }

    /// Sends a batch of UDP messages with per-packet controls in a single
    /// batched syscall (`sendmsg_x` on Darwin and `sendmmsg` on Linux, up to
    /// 32 messages per call). Returns the number of messages sent from the
    /// front of `packets` along with the original `Vec`.
    pub fn send_msg_batch<B: IoBuf>(&self, packets: Vec<(B, UdpSendMeta)>) -> SendMsgBatch<'_, B> {
        SendMsgBatch::new(self.socket(), packets)
    }

    /// Sends the initialized bytes as one datagram, even when `buf` is empty.
    pub fn send_to<B: IoBuf>(&self, buf: B, addr: SocketAddr) -> SendTo<'_, B> {
        SendTo::new(self.socket(), buf, Ok(addr.into()))
    }

    /// Sends a batch of addressed datagrams in a single batched syscall
    /// (`sendmsg_x` on Darwin and `sendmmsg` on Linux, up to 64 datagrams
    /// per call). Returns the number of datagrams sent from the front of
    /// `packets` along with the original `Vec`.
    pub fn send_to_batch<B: IoBuf>(&self, packets: Vec<(B, SocketAddr)>) -> SendToBatch<'_, B> {
        SendToBatch::new(self.socket(), packets)
    }

    /// Receives one datagram and its sender. The result counts the bytes
    /// copied; any tail beyond the buffer's capacity is discarded.
    pub fn recv_from<B: IoBufMut>(&self, buf: B) -> RecvFrom<'_, B> {
        RecvFrom::new(self.input(), buf, inet)
    }
}
