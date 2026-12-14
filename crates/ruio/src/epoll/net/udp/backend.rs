//! Linux's half of the UDP socket: `recvmmsg` and `sendmmsg`, which take
//! several datagrams in a call; the socket options and control messages
//! that carry a packet's metadata, which are `ruio_udp::linux`'s, as they
//! are the io_uring build's; and the sockets of a shared port, among which
//! the kernel spreads the senders itself.

use std::io;
use std::mem::{self, MaybeUninit};
use std::net::{self, SocketAddr};
use std::num::NonZeroUsize;
use std::os::fd::{AsFd, RawFd};
use std::ptr;

use ruio_epoll::Registration;
use ruio_udp::linux;
use socket2::{SockAddr, SockRef, Type};

use super::UdpSocket;
use crate::net::datagram::Input;
use crate::net::{UdpCapabilities, UdpRecvMeta, UdpRecvOptions, UdpSendMeta, current, first_bound};

/// The most datagrams one call is given.
pub(in crate::net) const MAX_BATCH: usize = 64;

/// The flags of a received message that say its payload was cut short.
pub(in crate::net) const TRUNCATED: libc::c_int = libc::MSG_TRUNC;

/// Whether the system has `recvmmsg`, as Linux has had since 2.6.33. A
/// sandbox that refuses the call says so as it is made, and the receive
/// then takes one datagram.
pub(in crate::net) fn recv_available() -> bool {
    true
}

/// Whether the system has `sendmmsg`, as Linux has had since 3.0. A sandbox
/// that refuses the call says so as it is made, and the send then sends one
/// datagram.
pub(in crate::net) fn send_available() -> bool {
    true
}

/// One datagram of a batched call: its buffers, and its address and control
/// messages where it has them, or the room for them.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::net) struct Message(libc::mmsghdr);

impl Message {
    /// A datagram of the `iovlen` buffers at `iov`.
    pub(in crate::net) fn new(iov: *mut libc::iovec, iovlen: usize) -> Self {
        // SAFETY: null pointers and zero lengths form an empty header.
        let mut msg: libc::mmsghdr = unsafe { mem::zeroed() };
        msg.msg_hdr.msg_iov = iov;
        msg.msg_hdr.msg_iovlen = iovlen as _;
        Self(msg)
    }

    /// With the address at `name`: `len` bytes of it, or of room for one.
    pub(in crate::net) fn name(mut self, name: *mut libc::c_void, len: libc::socklen_t) -> Self {
        self.0.msg_hdr.msg_name = name;
        self.0.msg_hdr.msg_namelen = len;
        self
    }

    /// With the control messages at `control`: `len` bytes of them, or of
    /// room for them.
    pub(in crate::net) fn control(mut self, control: *mut libc::c_void, len: usize) -> Self {
        self.0.msg_hdr.msg_control = control;
        self.0.msg_hdr.msg_controllen = len as _;
        self
    }

    /// The length of the address a receive wrote.
    pub(in crate::net) fn name_len(&self) -> libc::socklen_t {
        self.0.msg_hdr.msg_namelen
    }

    /// The bytes of the datagram a receive copied into the buffers.
    pub(in crate::net) fn data_len(&self) -> usize {
        self.0.msg_len as usize
    }

    /// The length of the control messages a receive had for the datagram.
    pub(in crate::net) fn control_len(&self) -> usize {
        self.0.msg_hdr.msg_controllen as _
    }

    /// The flags a receive set.
    pub(in crate::net) fn flags(&self) -> libc::c_int {
        self.0.msg_hdr.msg_flags
    }
}

/// The number of messages a call is given of `msgs`.
fn count(msgs: &[Message]) -> libc::c_uint {
    libc::c_uint::try_from(msgs.len()).unwrap_or(libc::c_uint::MAX)
}

/// Receives up to `msgs.len()` datagrams without waiting, and returns how
/// many it filled, from the first: at least one, as a call that fills none
/// would block.
///
/// # Safety
///
/// `fd` is a live socket, and every pointer in `msgs` is to memory that is
/// writable for the length beside it and that no other of them covers.
pub(in crate::net) unsafe fn recv(fd: RawFd, msgs: &mut [Message]) -> io::Result<NonZeroUsize> {
    let count = count(msgs);
    let msgs = msgs.as_mut_ptr().cast::<libc::mmsghdr>();
    // SAFETY: a `Message` is its header and nothing else, and the rest is
    // the caller's, as this function's.
    let received = unsafe { libc::recvmmsg(fd, msgs, count, libc::MSG_DONTWAIT, ptr::null_mut()) };
    let received = usize::try_from(received).map_err(|_| io::Error::last_os_error())?;
    NonZeroUsize::new(received).ok_or_else(|| io::ErrorKind::WouldBlock.into())
}

/// Sends up to `msgs.len()` datagrams without waiting, and returns how many
/// it sent, from the first. The kernel writes into each header how much of
/// its datagram went.
///
/// # Safety
///
/// `fd` is a live socket, and every pointer in `msgs` is to memory that is
/// readable for the length beside it.
pub(in crate::net) unsafe fn send(fd: RawFd, msgs: &mut [Message]) -> io::Result<usize> {
    let count = count(msgs);
    let msgs = msgs.as_mut_ptr().cast::<libc::mmsghdr>();
    // SAFETY: a `Message` is its header and nothing else, and the rest is
    // the caller's, as this function's.
    let sent = unsafe { libc::sendmmsg(fd, msgs, count, libc::MSG_DONTWAIT) };
    usize::try_from(sent).map_err(|_| io::Error::last_os_error())
}

/// What a UDP socket is bound as: a socket and no more, as the kernel
/// delivers to each socket of a shared port itself.
#[derive(Debug)]
pub(in crate::net) struct Binding(Registration);

impl From<Registration> for Binding {
    fn from(socket: Registration) -> Self {
        Self(socket)
    }
}

impl Binding {
    /// The socket itself, which sends and has the options.
    pub(in crate::net) fn socket(&self) -> &Registration {
        &self.0
    }

    /// Where the socket's datagrams are received from.
    pub(in crate::net) fn input(&self) -> Input<'_> {
        Input::Packet(&self.0)
    }

    /// Selects `peer` for the socket's sends and receives.
    pub(in crate::net) fn connect(&self, peer: SocketAddr) -> io::Result<()> {
        SockRef::from(&self.0).connect(&peer.into())
    }

    /// Asks for the receive controls of `options` and returns the socket's
    /// limits.
    pub(in crate::net) fn configure(&self, options: UdpRecvOptions) -> io::Result<UdpCapabilities> {
        linux::configure(self.0.as_fd(), options)
    }
}

/// Asks for the receive controls of `options` on a socket from elsewhere,
/// and returns its limits. Linux has no option to refuse a socket for.
pub(in crate::net) fn adopt(
    socket: &SockRef<'_>,
    options: UdpRecvOptions,
) -> io::Result<UdpCapabilities> {
    linux::configure(socket.as_fd(), options)
}

/// Room for the control messages of one send.
pub(in crate::net) type SendControl = linux::SendControl;

/// Writes the control messages of a send by `meta` into `slot` and returns
/// them. No send is without: one of a single datagram says so, over
/// whatever `UDP_SEGMENT` the socket was given. A segmented send is refused
/// on a kernel that would ignore the message and send the buffer whole.
pub(in crate::net) fn encode_send_control<'a>(
    socket: &SockRef<'_>,
    meta: UdpSendMeta,
    slot: &'a mut MaybeUninit<SendControl>,
) -> io::Result<&'a [u8]> {
    if meta.segment_size.is_some() && !linux::segments(socket.as_fd())? {
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok(slot.write(SendControl::encode(meta)?).as_bytes())
}

/// Whether a receive takes its control messages, which are Linux's own.
pub(in crate::net) fn native_controls() -> bool {
    true
}

/// Reads the control messages of a receive into `meta`. Ones that are not
/// what the kernel writes mark the controls incomplete, so that no stride
/// is taken from them.
pub(in crate::net) fn decode_controls(bytes: &[u8], meta: &mut UdpRecvMeta) {
    let controls = (!meta.control_truncated).then_some(bytes);
    match linux::decode(meta.peer, meta.payload_truncated, controls) {
        Ok(decoded) => *meta = decoded,
        Err(_) => meta.control_truncated = true,
    }
}

impl UdpSocket {
    /// Binds as [`bind`](Self::bind) does, but with `SO_REUSEPORT`: sockets
    /// that all have it can bind one address, and the kernel spreads the
    /// datagrams among them by a hash of each one's addresses and ports,
    /// so that a sender's datagrams all reach one socket. To share an
    /// ephemeral port, pass the first socket's
    /// [`local_addr`](Self::local_addr) to the binds after it.
    ///
    /// Returns `AddrInUse` if a socket bound without `SO_REUSEPORT`, or
    /// another user's, has the address.
    pub fn bind_reuseport(addr: impl net::ToSocketAddrs) -> io::Result<Self> {
        let handle = current()?;
        let socket = first_bound(addr, |addr| {
            let addr = SockAddr::from(addr);
            let socket = crate::net::backend::socket(addr.domain(), Type::DGRAM)?;
            socket.set_reuse_port(true)?;
            socket.bind(&addr)?;
            Ok(socket)
        })?;
        Ok(Self(handle.register_owned(socket.into())?.into()))
    }
}
