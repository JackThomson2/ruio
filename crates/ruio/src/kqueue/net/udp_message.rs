use std::collections::VecDeque;
use std::ffi::CStr;
use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::os::fd::{AsFd, AsRawFd};
use std::pin::Pin;
use std::ptr;
use std::sync::OnceLock;
use std::task::{Context, Poll};
use std::time::Duration;

use ruio_kqueue::msgx::{self, MsgHdrX};
use ruio_kqueue::{Interest, Registration};
use socket2::{MsgHdr, SockAddr, SockAddrStorage, SockRef};

use super::op::Operation;
use super::udp_batch::decode_inet_storage;
use super::{
    EcnCodepoint, MAX_BYTES, UdpCapabilities, UdpMessage, UdpRecvMeta, UdpRecvOptions, UdpSendMeta,
    inet, initialized, interrupted, writable,
};
use crate::buf::{BufLease, BufResult, IoBuf, IoBufMut};

// The legacy RFC 2292 option can be inherited from an adopted socket.
const IPV6_2292PKTINFO: libc::c_int = 19;

fn is_darling() -> bool {
    static DARLING: OnceLock<bool> = OnceLock::new();
    *DARLING.get_or_init(|| {
        // Darling reports a macOS release via uname. Its libsystem_kernel
        // exports this kqueue hook, which is not part of native Darwin.
        let name = c"__darling_kqueue_register_listen";
        // SAFETY: RTLD_DEFAULT is a valid pseudo-handle and the name is a C string.
        !unsafe { libc::dlsym(libc::RTLD_DEFAULT, name.as_ptr()) }.is_null()
    })
}

pub(super) fn configure(
    socket: &SockRef<'_>,
    options: Option<UdpRecvOptions>,
) -> io::Result<UdpCapabilities> {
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

pub(super) fn unavailable(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(libc::ENOPROTOOPT | libc::EOPNOTSUPP | libc::ENOTSUP)
    )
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

pub(super) fn check_adoption(socket: &SockRef<'_>) -> io::Result<()> {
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

// Darwin aligns both control headers and their padding to four bytes.
#[repr(align(4))]
#[derive(Clone, Copy)]
pub(super) struct Control<const N: usize>(pub(super) [u8; N]);

#[repr(align(4))]
struct UninitControl<const N: usize>([MaybeUninit<u8>; N]);

const fn cmsg_len(len: usize) -> usize {
    // SAFETY: CMSG_LEN only computes a size.
    unsafe { libc::CMSG_LEN(len as _) as usize }
}

const fn cmsg_space(len: usize) -> usize {
    // SAFETY: CMSG_SPACE only computes a size.
    unsafe { libc::CMSG_SPACE(len as _) as usize }
}

const HEADER: usize = cmsg_len(0);
pub(super) const SEND_CONTROL: usize =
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

/// Sends one UDP message, returning the original buffer on success or error.
/// Dropping a pending send releases its write readiness wait.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct SendMsg<'a, B> {
    op: Operation<'a, B>,
    meta: UdpSendMeta,
}

impl<'a, B> SendMsg<'a, B> {
    pub(super) fn new(registration: &'a Registration, buf: B, meta: UdpSendMeta) -> Self {
        Self {
            op: Operation::new(registration, buf),
            meta,
        }
    }
}

impl<B: IoBuf> Future for SendMsg<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self { op, meta } = self.get_mut();
        op.poll_with(cx, Interest::Writable, |socket, buf| {
            send(socket, initialized(buf), *meta)
        })
    }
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

pub(super) fn encode_send_control(
    socket: &SockRef<'_>,
    meta: UdpSendMeta,
    control: &mut Control<SEND_CONTROL>,
) -> io::Result<usize> {
    if meta.segment_size.is_some() {
        return Err(io::ErrorKind::Unsupported.into());
    }
    // Darling forwards the Darwin cmsg type as a Linux type. A successful
    // send need not have applied the requested source or traffic class.
    if (meta.src_ip.is_some() || meta.ecn.is_some()) && is_darling() {
        return Err(io::ErrorKind::Unsupported.into());
    }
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
    Ok(len)
}

pub(super) fn send(socket: &SockRef<'_>, data: &[u8], meta: UdpSendMeta) -> io::Result<usize> {
    let mut control = Control([0; SEND_CONTROL]);
    let len = encode_send_control(socket, meta, &mut control)?;

    let addr = SockAddr::from(meta.destination);
    let iov = [IoSlice::new(data)];
    let mut msg = MsgHdr::new().with_addr(&addr).with_buffers(&iov);
    if len != 0 {
        msg = msg.with_control(&control.0[..len]);
    }
    match socket.sendmsg(&msg, libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL) {
        Err(err) if len != 0 && unavailable(&err) => {
            Err(io::Error::new(io::ErrorKind::Unsupported, err))
        }
        result => result,
    }
}

pub(super) fn recv<B: IoBufMut>(socket: &Registration, buf: &mut B) -> io::Result<UdpRecvMeta> {
    // Leave room for inherited controls as well as the ones we request; the
    // kernel fills up to `msg_controllen` so zeroing beforehand is unnecessary.
    let mut control = UninitControl([MaybeUninit::uninit(); 512]);
    let mut peer = SockAddrStorage::zeroed();
    let dst = writable(buf);
    let mut iov = libc::iovec {
        iov_base: dst.as_mut_ptr().cast(),
        iov_len: dst.len().min(MAX_BYTES),
    };
    let mut msg = libc::msghdr {
        msg_name: ptr::from_mut(&mut peer).cast(),
        msg_namelen: size_of_val(&peer) as _,
        msg_iov: &mut iov,
        msg_iovlen: 1,
        msg_control: ptr::null_mut(),
        msg_controllen: 0,
        msg_flags: 0,
    };
    // Linux control types can collide with Darwin types under Darling.
    // Leave the control buffer absent but still honor MSG_CTRUNC.
    if !is_darling() {
        msg.msg_control = control.0.as_mut_ptr().cast();
        msg.msg_controllen = control.0.len() as _;
    }
    let control_len = msg.msg_controllen as usize;
    // SAFETY: each pointer in msg covers writable storage for the length
    // supplied; this nonblocking call does not retain any of them.
    let n = unsafe { libc::recvmsg(socket.as_fd().as_raw_fd(), &mut msg, libc::MSG_DONTWAIT) };
    let n = usize::try_from(n).map_err(|_| io::Error::last_os_error())?;
    if msg.msg_namelen as usize > size_of_val(&peer) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    // SAFETY: recvmsg wrote a UDP address of this length into zeroed storage.
    let peer = unsafe { SockAddr::new(peer, msg.msg_namelen) };
    let mut meta = UdpRecvMeta::new(inet(peer)?);
    let copied = n.min(iov.iov_len);
    // SAFETY: recvmsg initialized the copied prefix of the sole iovec.
    unsafe { buf.set_init(copied) };
    meta.payload_truncated =
        msg.msg_flags & (libc::MSG_TRUNC | libc::MSG_RCVMORE) != 0 || n > copied;
    let len = msg.msg_controllen as usize;
    meta.control_truncated = msg.msg_flags & libc::MSG_CTRUNC != 0 || len > control_len;
    let written = len.min(control_len);
    // SAFETY: recvmsg initialized the first `written` bytes of `control.0`
    // (and `written == 0` when no control buffer was passed).
    let control_bytes = unsafe { control.0[..written].assume_init_ref() };
    decode_controls(control_bytes, &mut meta);
    Ok(meta)
}

/// Maximum number of UDP messages received in one `recvmsg_x` call by
/// [`RecvMsgStream`](super::RecvMsgStream).
pub(super) const MSG_RECV_BATCH: usize = 16;

/// Receives up to `leases.len()` (capped at [`MSG_RECV_BATCH`]) datagrams and
/// their ancillary data in one `recvmsg_x` call, returning the first item and
/// appending any additional items to `buffered`.
pub(super) fn recv_batch(
    socket: &Registration,
    leases: &mut [Option<BufLease>],
    buffered: &mut VecDeque<io::Result<UdpMessage>>,
) -> io::Result<UdpMessage> {
    let count = leases.len().min(MSG_RECV_BATCH);
    let mut controls =
        [const { UninitControl([MaybeUninit::<u8>::uninit(); 512]) }; MSG_RECV_BATCH];
    let mut peers = [MaybeUninit::<libc::sockaddr_storage>::uninit(); MSG_RECV_BATCH];
    let mut overflow = [MaybeUninit::<u8>::uninit(); MSG_RECV_BATCH];
    let mut caps = [0usize; MSG_RECV_BATCH];
    let mut iovs = [[MaybeUninit::<libc::iovec>::uninit(); 2]; MSG_RECV_BATCH];
    let mut msgs = [MaybeUninit::<MsgHdrX>::uninit(); MSG_RECV_BATCH];

    let addr_cap = size_of::<libc::sockaddr_storage>();
    let control_cap = 512usize;
    for i in 0..count {
        let lease = leases[i].as_mut().expect("caller supplied count leases");
        let dst = writable(lease);
        let cap = dst.len().min(MAX_BYTES);
        caps[i] = cap;
        let iovlen = if cap == 0 {
            iovs[i][0].write(libc::iovec {
                iov_base: overflow[i].as_mut_ptr().cast(),
                iov_len: 1,
            });
            1
        } else {
            iovs[i][0].write(libc::iovec {
                iov_base: dst.as_mut_ptr().cast(),
                iov_len: cap,
            });
            iovs[i][1].write(libc::iovec {
                iov_base: overflow[i].as_mut_ptr().cast(),
                iov_len: 1,
            });
            2
        };
        msgs[i].write(MsgHdrX {
            msg_name: peers[i].as_mut_ptr().cast(),
            msg_namelen: addr_cap as _,
            msg_iov: iovs[i].as_mut_ptr().cast(),
            msg_iovlen: iovlen,
            msg_control: controls[i].0.as_mut_ptr().cast(),
            msg_controllen: control_cap as _,
            msg_flags: 0,
            msg_datalen: 0,
        });
    }

    // SAFETY: `msgs[..count]` was initialized in the loop above.
    let msgs = unsafe { msgs[..count].assume_init_mut() };
    // SAFETY: `socket` is live and every pointer in `msgs` covers
    // distinct writable storage valid for this nonblocking call.
    let received =
        unsafe { msgx::recvmsg_x(socket.as_fd().as_raw_fd(), msgs, libc::MSG_DONTWAIT) }?;
    // Release unused leases back to the pool before returning.
    for slot in &mut leases[received..count] {
        drop(slot.take());
    }
    if received == 0 {
        return Err(io::ErrorKind::WouldBlock.into());
    }

    let mut first = None;
    for i in 0..received {
        let mut data = leases[i].take().expect("lease present for received packet");
        let msg = &msgs[i];
        // SAFETY: `recvmsg_x` wrote `msg.msg_namelen` bytes of peer address into `peers[i]`.
        let item = unsafe { decode_inet_storage(&peers[i], msg.msg_namelen) }.map(|peer| {
            let mut meta = UdpRecvMeta::new(peer);
            let datalen = msg.msg_datalen;
            let copied = datalen.min(caps[i]);
            // SAFETY: `recvmsg_x` initialized `copied` bytes of `data`.
            unsafe { data.set_init(copied) };
            meta.payload_truncated =
                datalen > caps[i] || msg.msg_flags & (libc::MSG_TRUNC | libc::MSG_RCVMORE) != 0;
            let clen = msg.msg_controllen as usize;
            meta.control_truncated = msg.msg_flags & libc::MSG_CTRUNC != 0 || clen > control_cap;
            let written = clen.min(control_cap);
            // SAFETY: `recvmsg_x` initialized the first `written` bytes of
            // `controls[i].0`.
            let control_bytes = unsafe { controls[i].0[..written].assume_init_ref() };
            decode_controls(control_bytes, &mut meta);
            UdpMessage { data, meta }
        });
        if i == 0 {
            first = Some(item);
        } else {
            buffered.push_back(item);
        }
    }
    first.expect("received > 0")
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

fn decode_controls(mut bytes: &[u8], meta: &mut UdpRecvMeta) {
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
