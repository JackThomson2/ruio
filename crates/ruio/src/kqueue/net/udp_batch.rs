//! Batched UDP sends using Darwin `sendmsg_x` and fast raw IP address
//! conversion for batched UDP send/receive paths.

use std::io;
use std::mem::{MaybeUninit, offset_of};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll};
use std::time::Duration;

use ruio_kqueue::msgx::{self, MsgHdrX};
use ruio_kqueue::{Interest, Registration};
use socket2::{SockAddr, SockRef};

use super::op::Operation;
use super::udp_message::{self, Control, SEND_CONTROL};
use super::{UdpSendMeta, initialized};
use crate::buf::{BufResult, IoBuf};

/// Maximum number of connected or addressed datagrams sent in one `sendmsg_x` call.
const SEND_BATCH: usize = msgx::MAX_BATCH;

/// Maximum number of control-carrying datagrams sent in one `sendmsg_x` call.
const MSG_SEND_BATCH: usize = 32;

/// Compact 28-byte Darwin IPv4/IPv6 socket address for stack-allocated send batches.
#[repr(C)]
#[derive(Clone, Copy)]
union RawInetAddr {
    v4: libc::sockaddr_in,
    v6: libc::sockaddr_in6,
}

impl RawInetAddr {
    #[inline]
    fn encode(addr: SocketAddr) -> (Self, libc::socklen_t) {
        match addr {
            SocketAddr::V4(v4) => (
                Self {
                    v4: libc::sockaddr_in {
                        sin_len: size_of::<libc::sockaddr_in>() as u8,
                        sin_family: libc::AF_INET as libc::sa_family_t,
                        sin_port: v4.port().to_be(),
                        sin_addr: libc::in_addr {
                            s_addr: u32::from_ne_bytes(v4.ip().octets()),
                        },
                        sin_zero: [0; 8],
                    },
                },
                size_of::<libc::sockaddr_in>() as libc::socklen_t,
            ),
            SocketAddr::V6(v6) => (
                Self {
                    v6: libc::sockaddr_in6 {
                        sin6_len: size_of::<libc::sockaddr_in6>() as u8,
                        sin6_family: libc::AF_INET6 as libc::sa_family_t,
                        sin6_port: v6.port().to_be(),
                        sin6_flowinfo: v6.flowinfo(),
                        sin6_addr: libc::in6_addr {
                            s6_addr: v6.ip().octets(),
                        },
                        sin6_scope_id: v6.scope_id(),
                    },
                },
                size_of::<libc::sockaddr_in6>() as libc::socklen_t,
            ),
        }
    }
}

/// Decodes a Darwin IPv4 or IPv6 socket address written by the kernel into
/// `storage` without zero-initializing or copying a full `sockaddr_storage`.
///
/// # Safety
///
/// The kernel must have initialized the first `len` bytes of `storage`.
#[inline]
pub(super) unsafe fn decode_inet_storage(
    storage: &MaybeUninit<libc::sockaddr_storage>,
    len: libc::socklen_t,
) -> io::Result<SocketAddr> {
    let len = len as usize;
    let family_end = offset_of!(libc::sockaddr_storage, ss_family) + size_of::<libc::sa_family_t>();
    if len < family_end || len > size_of::<libc::sockaddr_storage>() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not an IP socket address",
        ));
    }
    let base = storage.as_ptr().cast::<u8>();
    let family_ptr = base
        .wrapping_add(offset_of!(libc::sockaddr_storage, ss_family))
        .cast::<libc::sa_family_t>();
    // SAFETY: `len >= family_end`, so `ss_family` is in bounds and initialized.
    let family = unsafe { family_ptr.read_unaligned() };
    match libc::c_int::from(family) {
        libc::AF_INET if len >= size_of::<libc::sockaddr_in>() => {
            // SAFETY: `len >= size_of::<libc::sockaddr_in>()` was initialized.
            let v4 = unsafe {
                storage
                    .as_ptr()
                    .cast::<libc::sockaddr_in>()
                    .read_unaligned()
            };
            Ok(SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::from(v4.sin_addr.s_addr.to_ne_bytes()),
                u16::from_be(v4.sin_port),
            )))
        }
        libc::AF_INET6 if len >= size_of::<libc::sockaddr_in6>() => {
            // SAFETY: `len >= size_of::<libc::sockaddr_in6>()` was initialized.
            let v6 = unsafe {
                storage
                    .as_ptr()
                    .cast::<libc::sockaddr_in6>()
                    .read_unaligned()
            };
            Ok(SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::from(v6.sin6_addr.s6_addr),
                u16::from_be(v6.sin6_port),
                v6.sin6_flowinfo,
                v6.sin6_scope_id,
            )))
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not an IP socket address",
        )),
    }
}

/// Sends a batch of datagrams on a connected UDP socket, returning the number
/// of datagrams transmitted from the front of `bufs` and the original `Vec`.
///
/// Uses Darwin `sendmsg_x` to transmit up to 64 datagrams per syscall and
/// falls back to a single `send` when `sendmsg_x` is unavailable.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct SendBatch<'a, B> {
    op: Operation<'a, Vec<B>>,
}

impl<'a, B: IoBuf> SendBatch<'a, B> {
    pub(super) fn new(registration: &'a Registration, bufs: Vec<B>) -> Self {
        Self {
            op: Operation::new(registration, bufs),
        }
    }

    /// Bounds the batch send from its first poll, returning `TimedOut` and the
    /// buffers. Has no effect once the send has started.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.timeout(duration);
        self
    }
}

impl<B: IoBuf> Future for SendBatch<'_, B> {
    type Output = BufResult<usize, Vec<B>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.op.poll_with(cx, Interest::Writable, |socket, bufs| {
            send_connected_batch(socket, bufs)
        })
    }
}

fn send_connected_batch<B: IoBuf>(socket: &SockRef<'_>, bufs: &[B]) -> io::Result<usize> {
    if bufs.is_empty() {
        return Ok(0);
    }
    if bufs.len() == 1 || !msgx::send_available() {
        socket.send_with_flags(initialized(&bufs[0]), libc::MSG_NOSIGNAL)?;
        return Ok(1);
    }
    let count = bufs.len().min(SEND_BATCH);
    let mut iovs = [MaybeUninit::<libc::iovec>::uninit(); SEND_BATCH];
    let mut msgs = [MaybeUninit::<MsgHdrX>::uninit(); SEND_BATCH];
    for i in 0..count {
        let data = initialized(&bufs[i]);
        let iov_ptr = iovs[i].write(libc::iovec {
            iov_base: data.as_ptr().cast_mut().cast(),
            iov_len: data.len(),
        });
        msgs[i].write(MsgHdrX {
            msg_iov: ptr::from_mut(iov_ptr),
            msg_iovlen: 1,
            ..MsgHdrX::EMPTY
        });
    }
    // SAFETY: `msgs[..count]` was initialized in the loop above.
    let msgs = unsafe { msgs[..count].assume_init_ref() };
    // SAFETY: `socket` is live and each entry in `msgs` points to
    // initialized slice storage in `bufs` valid for this call. XNU rejects
    // `MSG_NOSIGNAL` on connected `sendmsg_x`, and UDP does not raise SIGPIPE.
    match unsafe { msgx::sendmsg_x(socket.as_raw_fd(), msgs, libc::MSG_DONTWAIT) } {
        Err(err)
            if matches!(
                err.raw_os_error(),
                Some(libc::ENOSYS | libc::EOPNOTSUPP | libc::ENOTSUP)
            ) =>
        {
            socket.send_with_flags(initialized(&bufs[0]), libc::MSG_NOSIGNAL)?;
            Ok(1)
        }
        result => result,
    }
}

/// Sends a batch of addressed datagrams on a UDP socket, returning the number
/// of datagrams transmitted from the front of `packets` and the original `Vec`.
///
/// Uses Darwin `sendmsg_x` to transmit up to 64 datagrams per syscall and
/// falls back to a single `send_to` when `sendmsg_x` is unavailable.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct SendToBatch<'a, B> {
    op: Operation<'a, Vec<(B, SocketAddr)>>,
}

impl<'a, B: IoBuf> SendToBatch<'a, B> {
    pub(super) fn new(registration: &'a Registration, packets: Vec<(B, SocketAddr)>) -> Self {
        Self {
            op: Operation::new(registration, packets),
        }
    }

    /// Bounds the batch send from its first poll, returning `TimedOut` and the
    /// packets. Has no effect once the send has started.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.timeout(duration);
        self
    }
}

impl<B: IoBuf> Future for SendToBatch<'_, B> {
    type Output = BufResult<usize, Vec<(B, SocketAddr)>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.op
            .poll_with(cx, Interest::Writable, |socket, packets| {
                send_addressed_batch(socket, packets)
            })
    }
}

fn send_addressed_batch<B: IoBuf>(
    socket: &SockRef<'_>,
    packets: &[(B, SocketAddr)],
) -> io::Result<usize> {
    if packets.is_empty() {
        return Ok(0);
    }
    if packets.len() == 1 || !msgx::send_available() {
        let to = SockAddr::from(packets[0].1);
        socket.send_to_with_flags(initialized(&packets[0].0), &to, libc::MSG_NOSIGNAL)?;
        return Ok(1);
    }
    let count = packets.len().min(SEND_BATCH);
    let mut addrs = [MaybeUninit::<RawInetAddr>::uninit(); SEND_BATCH];
    let mut iovs = [MaybeUninit::<libc::iovec>::uninit(); SEND_BATCH];
    let mut msgs = [MaybeUninit::<MsgHdrX>::uninit(); SEND_BATCH];
    for i in 0..count {
        let (buf, addr) = &packets[i];
        let (raw_addr, addr_len) = RawInetAddr::encode(*addr);
        let addr_ptr = addrs[i].write(raw_addr);
        let data = initialized(buf);
        let iov_ptr = iovs[i].write(libc::iovec {
            iov_base: data.as_ptr().cast_mut().cast(),
            iov_len: data.len(),
        });
        msgs[i].write(MsgHdrX {
            msg_name: ptr::from_mut(addr_ptr).cast(),
            msg_namelen: addr_len,
            msg_iov: ptr::from_mut(iov_ptr),
            msg_iovlen: 1,
            ..MsgHdrX::EMPTY
        });
    }
    // SAFETY: `msgs[..count]` was initialized in the loop above.
    let msgs = unsafe { msgs[..count].assume_init_ref() };
    // SAFETY: `socket` is live and each entry in `msgs` points to
    // initialized address and payload storage valid for this call.
    match unsafe { msgx::sendmsg_x(socket.as_raw_fd(), msgs, libc::MSG_DONTWAIT) } {
        Err(err)
            if matches!(
                err.raw_os_error(),
                Some(libc::ENOSYS | libc::EOPNOTSUPP | libc::ENOTSUP)
            ) =>
        {
            let to = SockAddr::from(packets[0].1);
            socket.send_to_with_flags(initialized(&packets[0].0), &to, libc::MSG_NOSIGNAL)?;
            Ok(1)
        }
        result => result,
    }
}

/// Sends a batch of UDP messages with per-packet controls, returning the
/// number of messages transmitted from the front of `packets` and the original
/// `Vec`.
///
/// Uses Darwin `sendmsg_x` to transmit up to 32 messages per syscall and falls
/// back to a single `sendmsg` when `sendmsg_x` is unavailable.
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct SendMsgBatch<'a, B> {
    op: Operation<'a, Vec<(B, UdpSendMeta)>>,
}

impl<'a, B: IoBuf> SendMsgBatch<'a, B> {
    pub(super) fn new(registration: &'a Registration, packets: Vec<(B, UdpSendMeta)>) -> Self {
        Self {
            op: Operation::new(registration, packets),
        }
    }

    /// Bounds the batch send from its first poll, returning `TimedOut` and the
    /// messages. Has no effect once the send has started.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.timeout(duration);
        self
    }
}

impl<B: IoBuf> Future for SendMsgBatch<'_, B> {
    type Output = BufResult<usize, Vec<(B, UdpSendMeta)>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.op
            .poll_with(cx, Interest::Writable, |socket, packets| {
                send_message_batch(socket, packets)
            })
    }
}

fn send_message_batch<B: IoBuf>(
    socket: &SockRef<'_>,
    packets: &[(B, UdpSendMeta)],
) -> io::Result<usize> {
    if packets.is_empty() {
        return Ok(0);
    }
    if packets.len() == 1 || !msgx::send_available() {
        udp_message::send(socket, initialized(&packets[0].0), packets[0].1)?;
        return Ok(1);
    }
    let max_count = packets.len().min(MSG_SEND_BATCH);
    let mut addrs = [MaybeUninit::<RawInetAddr>::uninit(); MSG_SEND_BATCH];
    let mut controls = [MaybeUninit::<Control<SEND_CONTROL>>::uninit(); MSG_SEND_BATCH];
    let mut iovs = [MaybeUninit::<libc::iovec>::uninit(); MSG_SEND_BATCH];
    let mut msgs = [MaybeUninit::<MsgHdrX>::uninit(); MSG_SEND_BATCH];

    let mut count = 0;
    let mut any_control = false;
    for (i, (buf, meta)) in packets[..max_count].iter().enumerate() {
        let (msg_control, msg_controllen) =
            if meta.src_ip.is_none() && meta.ecn.is_none() && meta.segment_size.is_none() {
                (ptr::null_mut(), 0)
            } else {
                let control = controls[i].write(Control([0u8; SEND_CONTROL]));
                let control_len = match udp_message::encode_send_control(socket, *meta, control) {
                    Ok(len) => len,
                    Err(err) if count == 0 => return Err(err),
                    // Transmit the valid prefix so the caller observes exact progress
                    // and encounters this error at index 0 on the next call.
                    Err(_) => break,
                };
                if control_len != 0 {
                    any_control = true;
                    (control.0.as_mut_ptr().cast(), control_len as _)
                } else {
                    (ptr::null_mut(), 0)
                }
            };
        let (raw_addr, addr_len) = RawInetAddr::encode(meta.destination);
        let addr_ptr = addrs[i].write(raw_addr);
        let data = initialized(buf);
        let iov_ptr = iovs[i].write(libc::iovec {
            iov_base: data.as_ptr().cast_mut().cast(),
            iov_len: data.len(),
        });
        msgs[i].write(MsgHdrX {
            msg_name: ptr::from_mut(addr_ptr).cast(),
            msg_namelen: addr_len,
            msg_iov: ptr::from_mut(iov_ptr),
            msg_iovlen: 1,
            msg_control,
            msg_controllen,
            msg_flags: 0,
            msg_datalen: 0,
        });
        count += 1;
    }

    // SAFETY: `msgs[..count]` was initialized in the loop above.
    let msgs = unsafe { msgs[..count].assume_init_ref() };
    // SAFETY: `socket` is live and each entry in `msgs` points to
    // initialized address, payload, and control storage valid for this call.
    match unsafe { msgx::sendmsg_x(socket.as_raw_fd(), msgs, libc::MSG_DONTWAIT) } {
        Err(err) if err.raw_os_error() == Some(libc::ENOSYS) => {
            udp_message::send(socket, initialized(&packets[0].0), packets[0].1)?;
            Ok(1)
        }
        Err(err) if any_control && udp_message::unavailable(&err) => {
            Err(io::Error::new(io::ErrorKind::Unsupported, err))
        }
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_inet_addr_round_trips_ipv4_and_ipv6_with_flowinfo_and_scope() {
        let cases = [
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 8080)),
            SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::new(0xfe80, 0, 0, 0, 1, 2, 3, 4),
                9090,
                0x12345,
                7,
            )),
        ];
        for expected in cases {
            let (raw, len) = RawInetAddr::encode(expected);
            let mut storage = MaybeUninit::<libc::sockaddr_storage>::uninit();
            // SAFETY: `RawInetAddr` is at most `size_of::<sockaddr_storage>()`
            // and `len` matches the encoded variant's size.
            unsafe {
                ptr::copy_nonoverlapping(
                    ptr::from_ref(&raw).cast::<u8>(),
                    storage.as_mut_ptr().cast::<u8>(),
                    len as usize,
                );
            }
            // SAFETY: the first `len` bytes of `storage` were just initialized.
            let decoded = unsafe { decode_inet_storage(&storage, len) }.unwrap();
            assert_eq!(decoded, expected);

            // Verify byte-for-byte agreement with `socket2::SockAddr`.
            let std_sa = SockAddr::from(expected);
            assert_eq!(len, std_sa.len());
            // SAFETY: `std_sa` holds `len` readable bytes.
            let std_bytes =
                unsafe { std::slice::from_raw_parts(std_sa.as_ptr().cast::<u8>(), len as usize) };
            // SAFETY: `raw` holds `len` readable initialized bytes.
            let raw_bytes = unsafe {
                std::slice::from_raw_parts(ptr::from_ref(&raw).cast::<u8>(), len as usize)
            };
            assert_eq!(raw_bytes, std_bytes);
        }
    }
}
