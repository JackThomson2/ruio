//! Darwin's half of the UDP socket: `recvmsg_x` and `sendmsg_x`, which take
//! several datagrams in a call; the socket options and control messages
//! that carry a packet's metadata; and the sockets of a shared port, whose
//! routing Darwin leaves to the process.

use std::ffi::CStr;
use std::io;
use std::mem::MaybeUninit;
use std::net::{self, IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::os::fd::{AsRawFd, RawFd};
use std::ptr;
use std::slice;
use std::sync::OnceLock;
use std::time::Duration;

use ruio_kqueue::msgx::{self, MsgHdrX, is_darling};
use ruio_kqueue::{Registration, SharedUdp};
use socket2::SockRef;

use super::UdpSocket;
use crate::net::datagram::Input;
use crate::net::udp_message::unavailable;
use crate::net::{
    EcnCodepoint, UdpCapabilities, UdpRecvMeta, UdpRecvOptions, UdpSendMeta, first_bound,
    interrupted,
};

pub(in crate::net) use ruio_kqueue::msgx::{MAX_BATCH, recv_available, send_available};

/// The flags of a received message that say its payload was cut short.
pub(in crate::net) const TRUNCATED: libc::c_int = libc::MSG_TRUNC | libc::MSG_RCVMORE;

/// One datagram of a batched call: its buffers, and its address and control
/// messages where it has them, or the room for them.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::net) struct Message(MsgHdrX);

impl Message {
    /// A datagram of the `iovlen` buffers at `iov`.
    pub(in crate::net) fn new(iov: *mut libc::iovec, iovlen: usize) -> Self {
        Self(MsgHdrX {
            msg_iov: iov,
            msg_iovlen: iovlen as _,
            ..MsgHdrX::EMPTY
        })
    }

    /// With the address at `name`: `len` bytes of it, or of room for one.
    pub(in crate::net) fn name(mut self, name: *mut libc::c_void, len: libc::socklen_t) -> Self {
        self.0.msg_name = name;
        self.0.msg_namelen = len;
        self
    }

    /// With the control messages at `control`: `len` bytes of them, or of
    /// room for them.
    pub(in crate::net) fn control(mut self, control: *mut libc::c_void, len: usize) -> Self {
        self.0.msg_control = control;
        self.0.msg_controllen = len as _;
        self
    }

    /// The length of the address a receive wrote.
    pub(in crate::net) fn name_len(&self) -> libc::socklen_t {
        self.0.msg_namelen
    }

    /// The bytes of the datagram a receive copied into the buffers.
    pub(in crate::net) fn data_len(&self) -> usize {
        self.0.msg_datalen
    }

    /// The length of the control messages a receive had for the datagram.
    pub(in crate::net) fn control_len(&self) -> usize {
        self.0.msg_controllen as usize
    }

    /// The flags a receive set.
    pub(in crate::net) fn flags(&self) -> libc::c_int {
        self.0.msg_flags
    }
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
    // SAFETY: a `Message` is its header and nothing else.
    let msgs =
        unsafe { slice::from_raw_parts_mut(msgs.as_mut_ptr().cast::<MsgHdrX>(), msgs.len()) };
    // SAFETY: the caller's, as this function's.
    let received = unsafe { msgx::recvmsg_x(fd, msgs, libc::MSG_DONTWAIT) }?;
    NonZeroUsize::new(received).ok_or_else(|| io::ErrorKind::WouldBlock.into())
}

/// Sends up to `msgs.len()` datagrams without waiting, and returns how many
/// it sent, from the first.
///
/// # Safety
///
/// `fd` is a live socket, and every pointer in `msgs` is to memory that is
/// readable for the length beside it.
pub(in crate::net) unsafe fn send(fd: RawFd, msgs: &mut [Message]) -> io::Result<usize> {
    // SAFETY: a `Message` is its header and nothing else.
    let msgs = unsafe { slice::from_raw_parts(msgs.as_ptr().cast::<MsgHdrX>(), msgs.len()) };
    // SAFETY: the caller's, as this function's. XNU rejects `MSG_NOSIGNAL`
    // on connected `sendmsg_x`, and UDP does not raise SIGPIPE.
    unsafe { msgx::sendmsg_x(fd, msgs, libc::MSG_DONTWAIT) }
}

// The legacy RFC 2292 option can be inherited from an adopted socket.
const IPV6_2292PKTINFO: libc::c_int = 19;

/// What a UDP socket is bound as: a socket of its own, or a member of a
/// port that `bind_reuseport` shares, which takes its datagrams from an
/// inbox.
#[derive(Debug)]
pub(in crate::net) enum Binding {
    Plain(Registration),
    Shared(SharedUdp),
}

impl From<Registration> for Binding {
    fn from(socket: Registration) -> Self {
        Self::Plain(socket)
    }
}

impl Binding {
    /// The socket itself, which sends and has the options.
    pub(in crate::net) fn socket(&self) -> &Registration {
        match self {
            Self::Plain(socket) => socket,
            Self::Shared(member) => member.socket(),
        }
    }

    /// Where the socket's datagrams are received from.
    pub(in crate::net) fn input(&self) -> Input<'_> {
        match self {
            Self::Plain(socket) => Input::Packet(socket),
            Self::Shared(member) => Input::Shared(member),
        }
    }

    /// Selects `peer` for the socket's sends and receives.
    pub(in crate::net) fn connect(&self, peer: SocketAddr) -> io::Result<()> {
        match self {
            Self::Plain(socket) => SockRef::from(socket).connect(&peer.into()),
            Self::Shared(member) => member.connect(peer),
        }
    }

    /// Asks for the receive controls of `options`, where the socket's
    /// receives carry controls, and returns its limits. An inbox carries
    /// none.
    pub(in crate::net) fn configure(&self, options: UdpRecvOptions) -> io::Result<UdpCapabilities> {
        match self {
            Self::Plain(socket) => configure(&SockRef::from(socket), Some(options)),
            Self::Shared(member) => configure(&SockRef::from(member.socket()), None),
        }
    }
}

/// Checks that a socket from elsewhere can be this runtime's, asks for the
/// receive controls of `options` on it, and returns its limits.
pub(in crate::net) fn adopt(
    socket: &SockRef<'_>,
    options: UdpRecvOptions,
) -> io::Result<UdpCapabilities> {
    check_adoption(socket)?;
    configure(socket, Some(options))
}

fn configure(socket: &SockRef<'_>, options: Option<UdpRecvOptions>) -> io::Result<UdpCapabilities> {
    let ipv4 = socket.local_addr()?.is_ipv4();
    // Darling's socket option and cmsg translations don't provide the Darwin
    // UDP metadata ABI. Don't enable controls that we can't decode.
    if let Some(options) = options.filter(|_| !is_darling()) {
        if options.dst_ip {
            if ipv4 {
                enable(socket, libc::IPPROTO_IP, libc::IP_PKTINFO)?;
            } else {
                // Darwin uses the IPv6 controls for IPv4-mapped receives too.
                enable(socket, libc::IPPROTO_IPV6, libc::IPV6_RECVPKTINFO)?;
            }
        }
        if options.ecn {
            if ipv4 {
                enable(socket, libc::IPPROTO_IP, libc::IP_RECVTOS)?;
            } else {
                enable(socket, libc::IPPROTO_IPV6, libc::IPV6_RECVTCLASS)?;
            }
        }
        if options.timestamp {
            enable(socket, libc::SOL_SOCKET, libc::SO_TIMESTAMP)?;
        }
    }

    // Darwin has no UDP segmentation or receive coalescing socket options
    // to enable or inherit. In particular, the member inbox still receives
    // one datagram at a time. Fragmentation can be disabled independently
    // by the owner of an adopted socket. Unknown settings count as enabled
    // fragmentation, including IPv4 on a potentially dual-stack socket.
    let may_fragment = if ipv4 {
        !enabled(socket, libc::IPPROTO_IP, libc::IP_DONTFRAG)
    } else {
        !enabled(socket, libc::IPPROTO_IPV6, libc::IPV6_DONTFRAG)
            || !socket.only_v6().unwrap_or(false)
    };
    let mut capabilities = UdpCapabilities::default();
    capabilities.may_fragment = may_fragment;
    Ok(capabilities)
}

fn enable(socket: &SockRef<'_>, level: libc::c_int, option: libc::c_int) -> io::Result<()> {
    let on: libc::c_int = 1;
    let result = interrupted(|| {
        // SAFETY: the socket is live and these options take a C int.
        let n = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                level,
                option,
                ptr::from_ref(&on).cast(),
                size_of_val(&on) as _,
            )
        };
        if n == -1 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    });
    match result {
        Err(err) if unavailable(&err) => Ok(()),
        // Darwin will not mix modern packet info with inherited RFC 2292
        // controls. Leave those in place and decode either packet-info ABI.
        Err(err)
            if level == libc::IPPROTO_IPV6
                && option == libc::IPV6_RECVPKTINFO
                && err.raw_os_error() == Some(libc::EINVAL) =>
        {
            enable(socket, level, IPV6_2292PKTINFO)
        }
        result => result,
    }
}

fn get_int(
    socket: &SockRef<'_>,
    level: libc::c_int,
    option: libc::c_int,
) -> io::Result<libc::c_int> {
    let mut value: libc::c_int = 0;
    interrupted(|| {
        let mut len = size_of_val(&value) as libc::socklen_t;
        // SAFETY: the socket is live and value has len writable bytes.
        let n = unsafe {
            libc::getsockopt(
                socket.as_raw_fd(),
                level,
                option,
                ptr::from_mut(&mut value).cast(),
                &mut len,
            )
        };
        match n {
            -1 => Err(io::Error::last_os_error()),
            _ if len as usize != size_of_val(&value) => Err(io::ErrorKind::InvalidData.into()),
            _ => Ok(value),
        }
    })
}

fn enabled(socket: &SockRef<'_>, level: libc::c_int, option: libc::c_int) -> bool {
    get_int(socket, level, option).is_ok_and(|value| value == 1)
}

/// Refuses a socket that `SO_DONTTRUNC` has leave a datagram's tail queued
/// for the next read.
fn check_adoption(socket: &SockRef<'_>) -> io::Result<()> {
    match get_int(socket, libc::SOL_SOCKET, libc::SO_DONTTRUNC) {
        Ok(0) => Ok(()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "SO_DONTTRUNC is incompatible with UDP message boundaries",
        )),
        Err(err) if unavailable(&err) => Ok(()),
        // Darling's SOL_SOCKET translator returns EINVAL for unimplemented
        // options. SO_DONTTRUNC has no Linux equivalent there.
        Err(err) if err.raw_os_error() == Some(libc::EINVAL) && is_darling() => Ok(()),
        Err(err) => Err(err),
    }
}

/// Room for the control messages of one send. Darwin aligns both control
/// headers and their padding to four bytes.
#[repr(align(4))]
#[derive(Clone, Copy)]
pub(in crate::net) struct SendControl([u8; SEND_CONTROL]);

const fn cmsg_len(len: usize) -> usize {
    // SAFETY: CMSG_LEN only computes a size.
    unsafe { libc::CMSG_LEN(len as _) as usize }
}

const fn cmsg_space(len: usize) -> usize {
    // SAFETY: CMSG_SPACE only computes a size.
    unsafe { libc::CMSG_SPACE(len as _) as usize }
}

const HEADER: usize = cmsg_len(0);
const SEND_CONTROL: usize =
    cmsg_space(size_of::<libc::in6_pktinfo>()) + cmsg_space(size_of::<libc::c_int>());

/// Appends one ancillary record to a zeroed buffer.
///
/// # Safety
/// T must have no padding; all its bytes will be passed to sendmsg.
unsafe fn push_control<T>(
    control: &mut [u8],
    level: libc::c_int,
    kind: libc::c_int,
    value: T,
) -> usize {
    let len = cmsg_len(size_of::<T>());
    let record = &mut control[..len];
    let header = libc::cmsghdr {
        cmsg_len: len as _,
        cmsg_level: level,
        cmsg_type: kind,
    };
    // SAFETY: record fits the header; Darwin's cmsghdr has no padding.
    unsafe {
        record
            .as_mut_ptr()
            .cast::<libc::cmsghdr>()
            .write_unaligned(header)
    };
    // SAFETY: the record also fits T and the caller guarantees no padding.
    unsafe {
        record[HEADER..]
            .as_mut_ptr()
            .cast::<T>()
            .write_unaligned(value);
    }
    cmsg_space(size_of::<T>())
}

fn ipv4_send_ecn() -> bool {
    static SUPPORTED: OnceLock<bool> = OnceLock::new();
    *SUPPORTED.get_or_init(|| {
        // Early Catalina's udp_output used only the socket TOS, silently
        // ignoring the cmsg. Darwin 19.2 and later read the per-packet TOS.
        let mut name = MaybeUninit::<libc::utsname>::zeroed();
        // SAFETY: uname has room to write the complete structure.
        if unsafe { libc::uname(name.as_mut_ptr()) } != 0 {
            return false;
        }
        // SAFETY: uname wrote the strings; unused array bytes remain zeroed.
        let name = unsafe { name.assume_init() };
        // SAFETY: uname NUL-terminates release.
        let release = unsafe { CStr::from_ptr(name.release.as_ptr()) };
        let mut parts = release.to_str().unwrap_or_default().split('.');
        let mut part = || {
            parts
                .next()
                .and_then(|s| s.parse::<u32>().ok())
                .unwrap_or(0)
        };
        (part(), part()) >= (19, 2)
    })
}

/// Writes the control messages `meta` asks for into `slot` and returns
/// them. A send that asks for none leaves the slot as it was.
pub(in crate::net) fn encode_send_control<'a>(
    socket: &SockRef<'_>,
    meta: UdpSendMeta,
    slot: &'a mut MaybeUninit<SendControl>,
) -> io::Result<&'a [u8]> {
    if meta.segment_size.is_some() {
        return Err(io::ErrorKind::Unsupported.into());
    }
    if meta.src_ip.is_none() && meta.ecn.is_none() {
        return Ok(&[]);
    }
    // Darling forwards the Darwin cmsg type as a Linux type. A successful
    // send need not have applied the requested source or traffic class.
    if is_darling() {
        return Err(io::ErrorKind::Unsupported.into());
    }
    let control = slot.write(SendControl([0; SEND_CONTROL]));
    let ipv4 = meta.destination.ip().to_canonical().is_ipv4();
    let mut len = 0;
    if let Some(src) = meta.src_ip {
        let src = src.to_canonical();
        if src.is_unspecified() || src.is_ipv4() != ipv4 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if ipv4 && meta.destination.is_ipv6() && socket.local_addr()?.is_ipv4() {
            // With an explicit source, IPv4 UDP can interpret the name as
            // a sockaddr_in without first inspecting its address family.
            return Err(io::ErrorKind::InvalidInput.into());
        }
        len = match src {
            IpAddr::V4(ip) => {
                // SAFETY: Darwin's in_pktinfo has no padding.
                unsafe {
                    push_control(
                        &mut control.0,
                        libc::IPPROTO_IP,
                        libc::IP_PKTINFO,
                        libc::in_pktinfo {
                            ipi_ifindex: 0,
                            ipi_spec_dst: libc::in_addr {
                                s_addr: u32::from_ne_bytes(ip.octets()),
                            },
                            ipi_addr: libc::in_addr { s_addr: 0 },
                        },
                    )
                }
            }
            IpAddr::V6(ip) => {
                // SAFETY: Darwin's in6_pktinfo has no padding.
                unsafe {
                    push_control(
                        &mut control.0,
                        libc::IPPROTO_IPV6,
                        libc::IPV6_PKTINFO,
                        libc::in6_pktinfo {
                            ipi6_addr: libc::in6_addr {
                                s6_addr: ip.octets(),
                            },
                            ipi6_ifindex: 0,
                        },
                    )
                }
            }
        };
    }
    if let Some(ecn) = meta.ecn {
        let (level, kind) = if ipv4 {
            if !ipv4_send_ecn() {
                return Err(io::ErrorKind::Unsupported.into());
            }
            (libc::IPPROTO_IP, libc::IP_TOS)
        } else {
            (libc::IPPROTO_IPV6, libc::IPV6_TCLASS)
        };
        // SAFETY: c_int has no padding.
        len += unsafe { push_control(&mut control.0[len..], level, kind, ecn as libc::c_int) };
    }
    Ok(&control.0[..len])
}

/// Whether a receive takes its control messages. Under Darling it does not:
/// Linux control types can collide with Darwin types there, so their room
/// is left out, and `MSG_CTRUNC` still says that there were some.
pub(in crate::net) fn native_controls() -> bool {
    !is_darling()
}

// Instantiate only for the integer-only ABI structures below. In
// particular a Darwin control payload need not be aligned for timeval.
macro_rules! read_control {
    ($bytes:expr, $ty:ty) => {
        $bytes.first_chunk::<{ size_of::<$ty>() }>().map(|bytes| {
            // SAFETY: a whole value fits and every bit pattern is valid.
            unsafe { bytes.as_ptr().cast::<$ty>().read_unaligned() }
        })
    };
}

/// Reads the control messages of a receive into `meta`. A record that was
/// cut short marks the controls incomplete, and hides none before it.
pub(in crate::net) fn decode_controls(mut bytes: &[u8], meta: &mut UdpRecvMeta) {
    while !bytes.is_empty() {
        let Some(header) = read_control!(bytes, libc::cmsghdr) else {
            meta.control_truncated = true;
            break;
        };
        let Some(data) = bytes.get(HEADER..header.cmsg_len as usize) else {
            meta.control_truncated = true;
            break;
        };
        decode_control(header.cmsg_level, header.cmsg_type, data, meta);
        bytes = bytes.get(cmsg_space(data.len())..).unwrap_or_default();
    }
}

fn decode_control(level: libc::c_int, kind: libc::c_int, data: &[u8], meta: &mut UdpRecvMeta) {
    match (level, kind) {
        (libc::IPPROTO_IP, libc::IP_PKTINFO) => {
            if let Some(info) = read_control!(data, libc::in_pktinfo) {
                meta.dst_ip = Some(Ipv4Addr::from(info.ipi_addr.s_addr.to_ne_bytes()).into());
                meta.interface_index = (info.ipi_ifindex != 0).then_some(info.ipi_ifindex);
            }
        }
        (libc::IPPROTO_IP, libc::IP_RECVDSTADDR) => {
            if let Some(addr) = read_control!(data, libc::in_addr) {
                meta.dst_ip = Some(Ipv4Addr::from(addr.s_addr.to_ne_bytes()).into());
            }
        }
        (libc::IPPROTO_IP, libc::IP_RECVIF) => {
            // sockaddr_dl has a variable-length tail. Only need its index.
            let offset = std::mem::offset_of!(libc::sockaddr_dl, sdl_index);
            if let Some(index) = data.get(offset..).and_then(|d| read_control!(d, u16)) {
                meta.interface_index = (index != 0).then_some(u32::from(index));
            }
        }
        (libc::IPPROTO_IPV6, libc::IPV6_PKTINFO | IPV6_2292PKTINFO) => {
            if let Some(info) = read_control!(data, libc::in6_pktinfo) {
                meta.dst_ip =
                    Some(IpAddr::V6(Ipv6Addr::from(info.ipi6_addr.s6_addr)).to_canonical());
                meta.interface_index = (info.ipi6_ifindex != 0).then_some(info.ipi6_ifindex);
            }
        }
        (libc::IPPROTO_IP, libc::IP_RECVTOS) => {
            meta.ecn = data.first().copied().map(EcnCodepoint::from_traffic_class);
        }
        (libc::IPPROTO_IPV6, libc::IPV6_TCLASS) => {
            // Some Darwin releases return a byte instead of an int.
            let class = match data {
                [byte] => Some(*byte),
                _ => read_control!(data, libc::c_int).map(|class| class as u8),
            };
            meta.ecn = class.map(EcnCodepoint::from_traffic_class);
        }
        (libc::SOL_SOCKET, libc::SCM_TIMESTAMP) => {
            if let Some(time) = read_control!(data, libc::timeval)
                && let Ok(secs) = u64::try_from(time.tv_sec)
                && (0..1_000_000).contains(&time.tv_usec)
            {
                meta.timestamp = Some(Duration::new(secs, time.tv_usec as u32 * 1_000));
            }
        }
        _ => {}
    }
}

impl UdpSocket {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncated_control_does_not_hide_earlier_records_or_mark_payload() {
        let mut control = [0; SEND_CONTROL];
        // SAFETY: u8 has no padding.
        let first = unsafe { push_control(&mut control, libc::IPPROTO_IP, libc::IP_RECVTOS, 3_u8) };
        // SAFETY: c_int has no padding.
        let second = unsafe {
            push_control(
                &mut control[first..],
                libc::IPPROTO_IPV6,
                libc::IPV6_TCLASS,
                1 as libc::c_int,
            )
        };
        let mut meta = UdpRecvMeta::new(([127, 0, 0, 1], 1).into());
        decode_controls(&control[..first + second - 1], &mut meta);
        assert_eq!(meta.ecn, Some(EcnCodepoint::Ce));
        assert!(meta.control_truncated);
        assert!(!meta.payload_truncated);
    }
}
