//! Darwin batched datagram syscalls (`recvmsg_x` and `sendmsg_x`).
//!
//! Both symbols are resolved dynamically from `libsystem_kernel` via `dlsym`
//! rather than linked directly, and disabled on Darling or if a kernel ever
//! reports `ENOSYS`. Callers fall back cleanly to ordinary `recvmsg`/`sendmsg`.

use std::io;
use std::mem::{self, offset_of};
use std::os::fd::RawFd;
use std::ptr;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

/// Maximum number of datagrams passed in one batched call.
pub const MAX_BATCH: usize = 64;

/// Extended message header matching Darwin XNU's `struct msghdr_x`.
///
/// Matches `libc::msghdr` followed by `msg_datalen: usize`.
///
/// Note that XNU's `soreceive_list` (used by `recvmsg_x`) reports `MSG_CTRUNC`
/// in `msg_flags` but does not always propagate `MSG_TRUNC`. Callers that need
/// exact payload truncation detection should append a trailing 1-byte overflow
/// `iovec` and check `msg_datalen > payload_capacity`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct MsgHdrX {
    /// Optional peer address buffer.
    pub msg_name: *mut libc::c_void,
    /// Size of `msg_name` on input, written address length on output.
    pub msg_namelen: libc::socklen_t,
    /// Scatter/gather array of payload buffers.
    pub msg_iov: *mut libc::iovec,
    /// Number of elements in `msg_iov`.
    pub msg_iovlen: libc::c_int,
    /// Optional ancillary control buffer.
    pub msg_control: *mut libc::c_void,
    /// Size of `msg_control` on input, written control length on output.
    pub msg_controllen: libc::socklen_t,
    /// Per-message output flags (such as `MSG_CTRUNC`).
    pub msg_flags: libc::c_int,
    /// Received byte count for this message on `recvmsg_x`; ignored on `sendmsg_x`.
    pub msg_datalen: usize,
}

const _: () = {
    assert!(size_of::<MsgHdrX>() == size_of::<libc::msghdr>() + size_of::<usize>());
    assert!(offset_of!(MsgHdrX, msg_datalen) == size_of::<libc::msghdr>());
};

impl MsgHdrX {
    /// An empty message header with null pointers and zero lengths.
    pub const EMPTY: Self = Self {
        msg_name: ptr::null_mut(),
        msg_namelen: 0,
        msg_iov: ptr::null_mut(),
        msg_iovlen: 0,
        msg_control: ptr::null_mut(),
        msg_controllen: 0,
        msg_flags: 0,
        msg_datalen: 0,
    };
}

type RecvMsgXFn =
    unsafe extern "C" fn(libc::c_int, *mut MsgHdrX, libc::c_uint, libc::c_int) -> libc::ssize_t;
type SendMsgXFn =
    unsafe extern "C" fn(libc::c_int, *const MsgHdrX, libc::c_uint, libc::c_int) -> libc::ssize_t;

static RECV_FN: OnceLock<Option<RecvMsgXFn>> = OnceLock::new();
static SEND_FN: OnceLock<Option<SendMsgXFn>> = OnceLock::new();
static RECV_DISABLED: AtomicBool = AtomicBool::new(false);
static SEND_DISABLED: AtomicBool = AtomicBool::new(false);

/// Whether the process runs under Darling, whose kernel is Linux. Darling
/// reports a macOS release via `uname`, but its `libsystem_kernel` exports
/// this kqueue hook, which is not part of native Darwin.
pub fn is_darling() -> bool {
    static DARLING: OnceLock<bool> = OnceLock::new();
    *DARLING.get_or_init(|| {
        let name = c"__darling_kqueue_register_listen";
        // SAFETY: `RTLD_DEFAULT` is a valid pseudo-handle and `name` is NUL-terminated.
        !unsafe { libc::dlsym(libc::RTLD_DEFAULT, name.as_ptr()) }.is_null()
    })
}

#[inline]
fn resolve_recv() -> Option<RecvMsgXFn> {
    if RECV_DISABLED.load(Ordering::Relaxed) {
        return None;
    }
    *RECV_FN.get_or_init(|| {
        if is_darling() {
            return None;
        }
        let name = c"recvmsg_x";
        // SAFETY: `RTLD_DEFAULT` is a valid pseudo-handle and `name` is NUL-terminated.
        let sym = unsafe { libc::dlsym(libc::RTLD_DEFAULT, name.as_ptr()) };
        if sym.is_null() {
            return None;
        }
        // SAFETY: Darwin's `recvmsg_x` symbol has C ABI matching `RecvMsgXFn`.
        Some(unsafe { mem::transmute::<*mut libc::c_void, RecvMsgXFn>(sym) })
    })
}

#[inline]
fn resolve_send() -> Option<SendMsgXFn> {
    if SEND_DISABLED.load(Ordering::Relaxed) {
        return None;
    }
    *SEND_FN.get_or_init(|| {
        if is_darling() {
            return None;
        }
        let name = c"sendmsg_x";
        // SAFETY: `RTLD_DEFAULT` is a valid pseudo-handle and `name` is NUL-terminated.
        let sym = unsafe { libc::dlsym(libc::RTLD_DEFAULT, name.as_ptr()) };
        if sym.is_null() {
            return None;
        }
        // SAFETY: Darwin's `sendmsg_x` symbol has C ABI matching `SendMsgXFn`.
        Some(unsafe { mem::transmute::<*mut libc::c_void, SendMsgXFn>(sym) })
    })
}

/// Whether Darwin's `recvmsg_x` syscall is resolved and enabled.
#[inline]
pub fn recv_available() -> bool {
    resolve_recv().is_some()
}

/// Whether Darwin's `sendmsg_x` syscall is resolved and enabled.
#[inline]
pub fn send_available() -> bool {
    resolve_send().is_some()
}

/// Receives up to `msgs.len()` datagrams from `fd` in a single `recvmsg_x` call.
///
/// Returns the number of populated entries at the start of `msgs`.
///
/// # Safety
///
/// `fd` must refer to a live socket descriptor. Every non-null `msg_name`,
/// `msg_iov`, `msg_control`, and referenced `iov_base` pointer in `msgs` must
/// point to valid, non-overlapping writable memory for its indicated length for
/// the duration of the syscall.
#[inline]
pub unsafe fn recvmsg_x(fd: RawFd, msgs: &mut [MsgHdrX], flags: libc::c_int) -> io::Result<usize> {
    let Some(func) = resolve_recv() else {
        return Err(io::Error::from_raw_os_error(libc::ENOSYS));
    };
    let count = libc::c_uint::try_from(msgs.len()).unwrap_or(libc::c_uint::MAX);
    // SAFETY: caller guarantees `fd` and all pointers in `msgs` are valid.
    let n = unsafe { func(fd, msgs.as_mut_ptr(), count, flags) };
    if n < 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ENOSYS) {
            RECV_DISABLED.store(true, Ordering::Relaxed);
        }
        return Err(err);
    }
    Ok(n as usize)
}

/// Sends up to `msgs.len()` datagrams on `fd` in a single `sendmsg_x` call.
///
/// Returns the number of datagrams transmitted from the start of `msgs`.
///
/// # Safety
///
/// `fd` must refer to a live socket descriptor. Every non-null `msg_name`,
/// `msg_iov`, `msg_control`, and referenced `iov_base` pointer in `msgs` must
/// point to valid readable memory for its indicated length for the duration of
/// the syscall.
#[inline]
pub unsafe fn sendmsg_x(fd: RawFd, msgs: &[MsgHdrX], flags: libc::c_int) -> io::Result<usize> {
    let Some(func) = resolve_send() else {
        return Err(io::Error::from_raw_os_error(libc::ENOSYS));
    };
    let count = libc::c_uint::try_from(msgs.len()).unwrap_or(libc::c_uint::MAX);
    // SAFETY: caller guarantees `fd` and all pointers in `msgs` are valid.
    let n = unsafe { func(fd, msgs.as_ptr(), count, flags) };
    if n < 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ENOSYS) {
            SEND_DISABLED.store(true, Ordering::Relaxed);
        }
        return Err(err);
    }
    Ok(n as usize)
}

#[cfg(test)]
mod tests {
    use std::mem::MaybeUninit;
    use std::net::UdpSocket;
    use std::os::fd::AsRawFd;
    use std::thread;
    use std::time::Duration;

    use socket2::{SockAddr, SockAddrStorage};

    use super::*;

    #[test]
    fn sendmsg_x_and_recvmsg_x_round_trip_with_overflow_truncation_detection() {
        if !recv_available() || !send_available() {
            return;
        }
        let rx = UdpSocket::bind("127.0.0.1:0").unwrap();
        let tx = UdpSocket::bind("127.0.0.1:0").unwrap();
        rx.set_nonblocking(true).unwrap();
        tx.set_nonblocking(true).unwrap();
        let to = SockAddr::from(rx.local_addr().unwrap());

        let payloads: [&[u8]; 4] = [b"hello", b"", b"0123456789abcdef", b"12345678"];
        let mut siovs: [libc::iovec; 4] = std::array::from_fn(|i| libc::iovec {
            iov_base: payloads[i].as_ptr().cast_mut().cast(),
            iov_len: payloads[i].len(),
        });
        let smsgs: [MsgHdrX; 4] = std::array::from_fn(|i| MsgHdrX {
            msg_name: to.as_ptr().cast_mut().cast(),
            msg_namelen: to.len(),
            msg_iov: ptr::from_mut(&mut siovs[i]),
            msg_iovlen: 1,
            ..MsgHdrX::EMPTY
        });

        // SAFETY: `tx` is live and all pointers in `smsgs` remain valid.
        let sent = unsafe { sendmsg_x(tx.as_raw_fd(), &smsgs, libc::MSG_DONTWAIT) }.unwrap();
        assert_eq!(sent, 4);

        let mut bufs = [[MaybeUninit::<u8>::uninit(); 8]; 4];
        let mut overflow = [MaybeUninit::<u8>::uninit(); 4];
        let mut froms: [SockAddrStorage; 4] = std::array::from_fn(|_| SockAddrStorage::zeroed());
        let mut received = 0;
        let mut results: Vec<(Vec<u8>, bool)> = Vec::new();
        for _ in 0..50 {
            if received == 4 {
                break;
            }
            let remaining = 4 - received;
            let mut riovs = [[libc::iovec {
                iov_base: ptr::null_mut(),
                iov_len: 0,
            }; 2]; 4];
            let mut rmsgs = [const { MsgHdrX::EMPTY }; 4];
            for i in 0..remaining {
                riovs[i][0] = libc::iovec {
                    iov_base: bufs[i].as_mut_ptr().cast(),
                    iov_len: bufs[i].len(),
                };
                riovs[i][1] = libc::iovec {
                    iov_base: overflow[i].as_mut_ptr().cast(),
                    iov_len: 1,
                };
                rmsgs[i] = MsgHdrX {
                    msg_name: ptr::from_mut(&mut froms[i]).cast(),
                    msg_namelen: size_of::<SockAddrStorage>() as _,
                    msg_iov: riovs[i].as_mut_ptr(),
                    msg_iovlen: 2,
                    ..MsgHdrX::EMPTY
                };
            }
            // SAFETY: `rx` is live and each entry points into distinct buffers.
            match unsafe { recvmsg_x(rx.as_raw_fd(), &mut rmsgs[..remaining], libc::MSG_DONTWAIT) }
            {
                Ok(n) => {
                    for i in 0..n {
                        let datalen = rmsgs[i].msg_datalen;
                        let truncated = datalen > 8;
                        let copied = datalen.min(8);
                        // SAFETY: `recvmsg_x` initialized `copied` bytes in `bufs[i]`.
                        let bytes = unsafe { bufs[i][..copied].assume_init_ref() }.to_vec();
                        results.push((bytes, truncated));
                    }
                    received += n;
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(1));
                }
                Err(err) => panic!("unexpected recvmsg_x error: {err}"),
            }
        }
        assert_eq!(received, 4);
        assert_eq!(results[0], (b"hello".to_vec(), false));
        assert_eq!(results[1], (b"".to_vec(), false));
        assert_eq!(results[2], (b"01234567".to_vec(), true));
        assert_eq!(results[3], (b"12345678".to_vec(), false));

        // Drained socket returns WouldBlock with MSG_DONTWAIT.
        let mut iov = libc::iovec {
            iov_base: bufs[0].as_mut_ptr().cast(),
            iov_len: 8,
        };
        let mut msg = [MsgHdrX {
            msg_iov: ptr::from_mut(&mut iov),
            msg_iovlen: 1,
            ..MsgHdrX::EMPTY
        }];
        // SAFETY: `rx` is live and `msg` points to valid stack storage.
        let err = unsafe { recvmsg_x(rx.as_raw_fd(), &mut msg, libc::MSG_DONTWAIT) }.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
    }
}
