//! How Linux carries a packet's metadata: the socket options that ask for
//! it, and the control messages that bring it with a datagram or go out
//! with one. Both of Linux's engines go through these, so that a socket
//! takes the same options and a packet says the same on either.

use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU16;
use std::os::fd::{AsRawFd, BorrowedFd, RawFd};
use std::ptr;
use std::sync::OnceLock;
use std::time::Duration;

#[cfg(target_os = "linux")]
use libc::SO_NO_CHECK;

use crate::{EcnCodepoint, UdpCapabilities, UdpRecvMeta, UdpRecvOptions, UdpSendMeta};

/// `SO_NO_CHECK`, which turns off the checksums of a socket's sends, as
/// segmentation offload cannot. The libc crate names it on Linux, not on
/// Android, whose architectures all number it as the generic one does.
#[cfg(target_os = "android")]
const SO_NO_CHECK: i32 = 11;

/// The integer option `name` of `level` of the socket `fd`.
fn getsockopt(fd: RawFd, level: i32, name: i32) -> io::Result<i32> {
    let mut value: i32 = 0;
    let mut len = size_of::<i32>() as libc::socklen_t;
    // SAFETY: `value` has room for `len` bytes and `len` for its length,
    // which is all the kernel writes.
    let got = unsafe { libc::getsockopt(fd, level, name, (&raw mut value).cast(), &mut len) };
    if got == 0 {
        Ok(value)
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Sets the integer option `name` of `level` of the socket `fd` to one.
fn enable(fd: RawFd, level: i32, name: i32) -> io::Result<()> {
    let on: i32 = 1;
    let len = size_of::<i32>() as libc::socklen_t;
    // SAFETY: `on` is `len` readable bytes, which is all the kernel reads.
    let set = unsafe { libc::setsockopt(fd, level, name, ptr::from_ref(&on).cast(), len) };
    if set == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// `result`, or `None` from a kernel that does not have the option.
fn optional<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(e) if matches!(e.raw_os_error(), Some(libc::ENOPROTOOPT | libc::EOPNOTSUPP)) => {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// Whether the kernel splits a send on `socket`, a UDP socket, into the
/// segments that a `UDP_SEGMENT` control message asks for, as Linux has
/// since 4.18. An older kernel ignores the message, and sends the buffer as
/// one datagram. The answer is the kernel's, the same for every UDP socket,
/// so it is asked for once.
///
/// # Errors
///
/// What `getsockopt(2)` reports, other than of an option it does not have.
pub fn segments(socket: BorrowedFd<'_>) -> io::Result<bool> {
    static SEGMENTS: OnceLock<bool> = OnceLock::new();
    if let Some(known) = SEGMENTS.get() {
        return Ok(*known);
    }
    let fd = socket.as_raw_fd();
    let found = optional(getsockopt(fd, libc::IPPROTO_UDP, libc::UDP_SEGMENT))?.is_some();
    Ok(*SEGMENTS.get_or_init(|| found))
}

/// Turns on the receive controls that `options` asks for on a UDP socket,
/// and returns the socket's batching and fragmentation limits. A control
/// the kernel lacks stays off, and is absent from what is received; an
/// offload it lacks has a limit of one. Neither the path MTU policy nor an
/// option that was on already is changed.
///
/// # Errors
///
/// What `getsockopt(2)` and `setsockopt(2)` report, other than of an
/// option the kernel does not have.
pub fn configure(socket: BorrowedFd<'_>, options: UdpRecvOptions) -> io::Result<UdpCapabilities> {
    let fd = socket.as_raw_fd();
    let get = |level, name| optional(getsockopt(fd, level, name));
    let enable = |level, name| optional(enable(fd, level, name)).map(drop);
    let v6 = getsockopt(fd, libc::SOL_SOCKET, libc::SO_DOMAIN)? == libc::AF_INET6;
    let v4 = !v6 || get(libc::IPPROTO_IPV6, libc::IPV6_V6ONLY)? != Some(1);

    for (needed, level, name) in [
        (v4 && options.dst_ip, libc::IPPROTO_IP, libc::IP_PKTINFO),
        (v4 && options.ecn, libc::IPPROTO_IP, libc::IP_RECVTOS),
        (
            v6 && options.dst_ip,
            libc::IPPROTO_IPV6,
            libc::IPV6_RECVPKTINFO,
        ),
        (v6 && options.ecn, libc::IPPROTO_IPV6, libc::IPV6_RECVTCLASS),
        (options.timestamp, libc::SOL_SOCKET, libc::SO_TIMESTAMPNS),
        (options.gro, libc::IPPROTO_UDP, libc::UDP_GRO),
    ] {
        if needed {
            enable(level, name)?;
        }
    }

    let mut caps = UdpCapabilities::default();
    // Linux UDP_SEGMENT's portable send limit is 64. Later kernels can
    // loop back a GSO skb of up to 128 segments without re-aggregating it.
    if segments(socket)? && get(libc::SOL_SOCKET, SO_NO_CHECK)? == Some(0) {
        caps.max_transmit_segments = 64;
    }
    if get(libc::IPPROTO_UDP, libc::UDP_GRO)?.is_some_and(|n| n != 0) {
        caps.max_receive_segments = 128;
    }
    // WANT depends on the route. DO and PROBE always set DF; IPv6
    // DONTFRAG also prevents local fragmentation irrespective of the route.
    let df = |mode| matches!(mode, Some(libc::IP_PMTUDISC_DO | libc::IP_PMTUDISC_PROBE));
    caps.may_fragment = (v4 && !df(get(libc::IPPROTO_IP, libc::IP_MTU_DISCOVER)?))
        || (v6
            && !df(get(libc::IPPROTO_IPV6, libc::IPV6_MTU_DISCOVER)?)
            && get(libc::IPPROTO_IPV6, libc::IPV6_DONTFRAG)? != Some(1));
    Ok(caps)
}

// Linux CMSG_LEN(0) and CMSG_SPACE(sizeof(T)). Even a record containing
// only a byte starts the following header on a native word boundary.
const ALIGN: usize = size_of::<usize>();
const HEADER: usize = size_of::<libc::cmsghdr>().next_multiple_of(ALIGN);
const fn space<T>() -> usize {
    HEADER + size_of::<T>().next_multiple_of(ALIGN)
}

const SEND_ROOM: usize = space::<libc::in6_pktinfo>() + space::<libc::c_int>() + space::<u16>();
const _: () = assert!(space::<libc::in_pktinfo>() <= space::<libc::in6_pktinfo>());

/// The control messages of one send, which apply to that send alone: the
/// source address and the ECN marking its metadata asks for, and its
/// segment size.
#[repr(C)]
pub struct SendControl {
    _align: [libc::cmsghdr; 0],
    bytes: [u8; SEND_ROOM],
    used: usize,
}

impl SendControl {
    /// The control messages of a send by `meta`.
    ///
    /// # Errors
    ///
    /// `InvalidInput` if the source address is not of the destination's
    /// family.
    pub fn encode(meta: UdpSendMeta) -> io::Result<Self> {
        let mut control = Self {
            _align: [],
            bytes: [0; SEND_ROOM],
            used: 0,
        };
        let v4 = meta.destination.ip().to_canonical().is_ipv4();
        if let Some(ip) = meta.src_ip {
            match ip.to_canonical() {
                IpAddr::V4(ip) if v4 => control.push(
                    libc::IPPROTO_IP,
                    libc::IP_PKTINFO,
                    libc::in_pktinfo {
                        ipi_ifindex: 0,
                        ipi_spec_dst: libc::in_addr {
                            s_addr: u32::from_ne_bytes(ip.octets()),
                        },
                        ipi_addr: libc::in_addr { s_addr: 0 },
                    },
                ),
                IpAddr::V6(ip) if !v4 => control.push(
                    libc::IPPROTO_IPV6,
                    libc::IPV6_PKTINFO,
                    libc::in6_pktinfo {
                        ipi6_addr: libc::in6_addr {
                            s6_addr: ip.octets(),
                        },
                        ipi6_ifindex: 0,
                    },
                ),
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "UDP source and destination IP families differ",
                    ));
                }
            }
        }
        if let Some(ecn) = meta.ecn {
            let (level, kind) = if v4 {
                (libc::IPPROTO_IP, libc::IP_TOS)
            } else {
                (libc::IPPROTO_IPV6, libc::IPV6_TCLASS)
            };
            control.push(level, kind, ecn as libc::c_int);
        }
        // Zero overrides an adopted socket's nonzero UDP_SEGMENT default.
        // Never retry a failed GSO send without its segmentation record.
        control.push(
            libc::IPPROTO_UDP,
            libc::UDP_SEGMENT,
            meta.segment_size.map_or(0, |n| n.get()),
        );
        Ok(control)
    }

    /// The control messages, as `sendmsg(2)` takes them.
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.used]
    }

    fn push<T: Copy>(&mut self, level: i32, kind: i32, value: T) {
        let record = &mut self.bytes[self.used..][..space::<T>()];
        let p = record.as_mut_ptr();
        // SAFETY: the aligned, zeroed record holds a cmsghdr and its payload.
        let header = unsafe { &mut *p.cast::<libc::cmsghdr>() };
        header.cmsg_level = level;
        header.cmsg_type = kind;
        header.cmsg_len = (HEADER + size_of::<T>()) as _;
        // SAFETY: the slice reserves sizeof(T) bytes after the header.
        unsafe {
            record[HEADER..]
                .as_mut_ptr()
                .cast::<T>()
                .write_unaligned(value)
        };
        self.used += record.len();
    }
}

impl fmt::Debug for SendControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendControl")
            .field("len", &self.used)
            .finish_non_exhaustive()
    }
}

/// The room that the control messages [`configure`] can ask for take with
/// one datagram, on a socket of `family`.
#[inline]
pub fn control_room(family: i32) -> usize {
    // A dual-stack socket can receive both families' controls on one packet.
    let v4 = space::<libc::in_pktinfo>() + space::<u8>();
    let v6 = if family == libc::AF_INET6 {
        space::<libc::in6_pktinfo>() + space::<libc::c_int>()
    } else {
        0
    };
    space::<libc::timespec>() + space::<libc::c_int>() + v4 + v6
}

/// The error of control messages that are not what the kernel writes.
#[inline]
pub fn malformed() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid UDP message metadata")
}

// All instantiations are native ABI records of integers. In particular, do
// not cast a lease to &cmsghdr: the stride between pool slots may be odd.
macro_rules! native {
    ($bytes:expr, $ty:ty) => {{
        let bytes: &[u8; size_of::<$ty>()] = $bytes.try_into().map_err(|_| malformed())?;
        // SAFETY: the array holds a whole record and every bit pattern is valid.
        unsafe { bytes.as_ptr().cast::<$ty>().read_unaligned() }
    }};
}

/// The metadata of a datagram received from `peer`. `controls` are its
/// control messages if they came whole, and `None` if they were cut short,
/// which leaves them unread. Whether the payload was cut short is for the
/// caller to say, as its receive told it.
///
/// # Errors
///
/// [`malformed`] if a record is not what the kernel writes.
pub fn decode(
    peer: SocketAddr,
    payload_truncated: bool,
    controls: Option<&[u8]>,
) -> io::Result<UdpRecvMeta> {
    let mut meta = UdpRecvMeta::new(peer);
    meta.payload_truncated = payload_truncated;
    let Some(mut bytes) = controls else {
        // Even an apparently complete last record might have a shortened
        // cmsg_len. Do not interpret partial values or guess a stride.
        meta.control_truncated = true;
        return Ok(meta);
    };
    while !bytes.is_empty() {
        let head = bytes
            .get(..size_of::<libc::cmsghdr>())
            .ok_or_else(malformed)?;
        let header = native!(head, libc::cmsghdr);
        let len = header.cmsg_len as usize;
        let value = bytes.get(HEADER..len).ok_or_else(malformed)?;
        match (header.cmsg_level, header.cmsg_type) {
            (libc::IPPROTO_IP, libc::IP_PKTINFO) => {
                let info = native!(value, libc::in_pktinfo);
                meta.dst_ip = Some(Ipv4Addr::from(info.ipi_addr.s_addr.to_ne_bytes()).into());
                meta.interface_index = u32::try_from(info.ipi_ifindex).ok().filter(|i| *i != 0);
            }
            (libc::IPPROTO_IPV6, libc::IPV6_PKTINFO) => {
                let info = native!(value, libc::in6_pktinfo);
                meta.dst_ip =
                    Some(IpAddr::V6(Ipv6Addr::from(info.ipi6_addr.s6_addr)).to_canonical());
                // glibc's is an unsigned int, bionic's an int; the kernel's
                // index is positive.
                meta.interface_index = Some(info.ipi6_ifindex as u32).filter(|i| *i != 0);
            }
            (libc::IPPROTO_IP, libc::IP_TOS) => {
                meta.ecn = Some(EcnCodepoint::from_traffic_class(native!(value, u8)));
            }
            (libc::IPPROTO_IPV6, libc::IPV6_TCLASS) => {
                meta.ecn = Some(EcnCodepoint::from_traffic_class(
                    native!(value, libc::c_int) as u8,
                ));
            }
            (libc::IPPROTO_UDP, libc::UDP_GRO) => {
                // Unlike the u16 UDP_SEGMENT send control, UDP_GRO is an int.
                let n = u16::try_from(native!(value, libc::c_int))
                    .ok()
                    .and_then(NonZeroU16::new)
                    .ok_or_else(malformed)?;
                if meta.gro_segment_size.replace(n).is_some() {
                    return Err(malformed());
                }
            }
            (libc::SOL_SOCKET, libc::SCM_TIMESTAMPNS) => {
                let ts = native!(value, libc::timespec);
                if let (Ok(sec), 0..1_000_000_000) = (u64::try_from(ts.tv_sec), ts.tv_nsec) {
                    meta.timestamp = Some(Duration::new(sec, ts.tv_nsec as u32));
                }
            }
            _ => {}
        }
        // The very last record need not include its trailing alignment bytes.
        bytes = bytes.get(len.next_multiple_of(ALIGN)..).unwrap_or_default();
    }
    Ok(meta)
}
