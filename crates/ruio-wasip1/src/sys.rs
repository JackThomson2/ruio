//! Direct `wasi_snapshot_preview1` ABI declarations with zero third-party
//! dependencies.

use std::io;
use std::mem::{align_of, offset_of, size_of};

pub(crate) const CLOCKID_MONOTONIC: u32 = 1;
pub(crate) const SUBCLOCKFLAGS_SUBSCRIPTION_CLOCK_ABSTIME: u16 = 1;

pub(crate) const EVENTTYPE_CLOCK: u8 = 0;
pub(crate) const EVENTTYPE_FD_READ: u8 = 1;
pub(crate) const EVENTTYPE_FD_WRITE: u8 = 2;

pub(crate) const FDFLAGS_NONBLOCK: u16 = 1 << 2;
pub(crate) const SDFLAGS_RD: u8 = 1;
pub(crate) const SDFLAGS_WR: u8 = 2;

pub(crate) const ERRNO_SUCCESS: u16 = 0;

/// Read-only I/O vector (`__wasi_ciovec_t`).
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct Ciovec {
    pub(crate) buf: *const u8,
    pub(crate) buf_len: usize,
}

/// Mutable I/O vector (`__wasi_iovec_t`).
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct Iovec {
    pub(crate) buf: *mut u8,
    pub(crate) buf_len: usize,
}

/// File descriptor status (`__wasi_fdstat_t`).
#[repr(C)]
#[derive(Clone, Copy, Default)]
pub(crate) struct Fdstat {
    pub(crate) fs_filetype: u8,
    pub(crate) fs_flags: u16,
    pub(crate) fs_rights_base: u64,
    pub(crate) fs_rights_inheriting: u64,
}

/// Clock subscription payload (`__wasi_subscription_clock_t`).
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct SubscriptionClock {
    pub(crate) id: u32,
    pub(crate) timeout: u64,
    pub(crate) precision: u64,
    pub(crate) flags: u16,
}

/// Descriptor readiness payload (`__wasi_subscription_fd_readwrite_t`).
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct SubscriptionFdReadwrite {
    pub(crate) file_descriptor: u32,
}

/// Tagged union payload of [`Subscription`].
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) union SubscriptionUInner {
    pub(crate) clock: SubscriptionClock,
    pub(crate) fd_readwrite: SubscriptionFdReadwrite,
}

/// Tagged subscription union (`__wasi_subscription_u_t`).
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct SubscriptionU {
    pub(crate) tag: u8,
    pub(crate) u: SubscriptionUInner,
}

/// One `poll_oneoff` input subscription (`__wasi_subscription_t`).
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct Subscription {
    pub(crate) userdata: u64,
    pub(crate) u: SubscriptionU,
}

/// Readiness event details (`__wasi_event_fd_readwrite_t`).
#[repr(C)]
#[derive(Clone, Copy, Default)]
pub(crate) struct EventFdReadwrite {
    pub(crate) nbytes: u64,
    pub(crate) flags: u16,
}

/// One `poll_oneoff` output event (`__wasi_event_t`).
#[repr(C)]
#[derive(Clone, Copy, Default)]
pub(crate) struct Event {
    pub(crate) userdata: u64,
    pub(crate) error: u16,
    pub(crate) type_: u8,
    pub(crate) fd_readwrite: EventFdReadwrite,
}

const _: () = {
    assert!(size_of::<Fdstat>() == 24);
    assert!(align_of::<Fdstat>() == 8);
    assert!(offset_of!(Fdstat, fs_flags) == 2);
    assert!(size_of::<SubscriptionClock>() == 32);
    assert!(offset_of!(SubscriptionClock, timeout) == 8);
    assert!(offset_of!(SubscriptionClock, flags) == 24);
    assert!(size_of::<Subscription>() == 48);
    assert!(align_of::<Subscription>() == 8);
    assert!(offset_of!(Subscription, u) == 8);
    assert!(size_of::<Event>() == 32);
    assert!(align_of::<Event>() == 8);
    assert!(offset_of!(Event, error) == 8);
    assert!(offset_of!(Event, type_) == 10);
    assert!(offset_of!(Event, fd_readwrite) == 16);
};

#[link(wasm_import_module = "wasi_snapshot_preview1")]
unsafe extern "C" {
    fn clock_time_get(id: u32, precision: u64, time: *mut u64) -> u16;
    fn poll_oneoff(
        r#in: *const Subscription,
        out: *mut Event,
        nsubscriptions: usize,
        nevents: *mut usize,
    ) -> u16;
    fn fd_fdstat_get(fd: u32, buf: *mut Fdstat) -> u16;
    fn fd_fdstat_set_flags(fd: u32, flags: u16) -> u16;
    fn fd_read(fd: u32, iovs: *const Iovec, iovs_len: usize, nread: *mut usize) -> u16;
    fn fd_write(fd: u32, iovs: *const Ciovec, iovs_len: usize, nwritten: *mut usize) -> u16;
    fn fd_pread(
        fd: u32,
        iovs: *const Iovec,
        iovs_len: usize,
        offset: u64,
        nread: *mut usize,
    ) -> u16;
    fn fd_pwrite(
        fd: u32,
        iovs: *const Ciovec,
        iovs_len: usize,
        offset: u64,
        nwritten: *mut usize,
    ) -> u16;
    fn sock_accept(fd: u32, flags: u16, ro_fd: *mut u32) -> u16;
    fn sock_recv(
        fd: u32,
        ri_data: *const Iovec,
        ri_data_len: usize,
        ri_flags: u16,
        ro_datalen: *mut usize,
        ro_flags: *mut u16,
    ) -> u16;
    fn sock_send(
        fd: u32,
        si_data: *const Ciovec,
        si_data_len: usize,
        si_flags: u16,
        ro_datalen: *mut usize,
    ) -> u16;
    fn sock_shutdown(fd: u32, how: u8) -> u16;
}

#[inline]
pub(crate) fn check(errno: u16) -> io::Result<()> {
    if errno == ERRNO_SUCCESS {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(i32::from(errno)))
    }
}

/// Reads the WASI monotonic clock in nanoseconds.
#[inline]
pub(crate) fn monotonic_nanos() -> u64 {
    let mut now = 0u64;
    // SAFETY: `now` is a valid writable `u64` for the duration of the host call.
    let err = unsafe { clock_time_get(CLOCKID_MONOTONIC, 1, &raw mut now) };
    debug_assert_eq!(
        err, ERRNO_SUCCESS,
        "clock_time_get(MONOTONIC) failed: {err}"
    );
    now
}

/// Submits `subs` to `poll_oneoff` and returns the number of written events in
/// `out`. `out.len()` must be at least `subs.len()`.
pub(crate) fn poll(subs: &[Subscription], out: &mut [Event]) -> io::Result<usize> {
    debug_assert!(!subs.is_empty());
    debug_assert!(out.len() >= subs.len());
    let mut nevents = 0usize;
    // SAFETY: `subs` has `subs.len()` valid initialized entries, `out` has
    // room for at least `subs.len()` events, and `nevents` is writable.
    let err = unsafe {
        poll_oneoff(
            subs.as_ptr(),
            out.as_mut_ptr(),
            subs.len(),
            &raw mut nevents,
        )
    };
    check(err)?;
    Ok(nevents)
}

/// Queries the flags of file descriptor `fd`.
pub fn fd_flags(fd: u32) -> io::Result<u16> {
    let mut stat = Fdstat::default();
    // SAFETY: `stat` is writable for the duration of the host call.
    let err = unsafe { fd_fdstat_get(fd, &raw mut stat) };
    check(err)?;
    Ok(stat.fs_flags)
}

/// Sets or clears `FDFLAGS_NONBLOCK` on file descriptor `fd`.
pub fn set_nonblocking(fd: u32, nonblocking: bool) -> io::Result<()> {
    let mut flags = fd_flags(fd)?;
    if nonblocking {
        flags |= FDFLAGS_NONBLOCK;
    } else {
        flags &= !FDFLAGS_NONBLOCK;
    }
    // SAFETY: `fd_fdstat_set_flags` updates only the descriptor's flags.
    let err = unsafe { fd_fdstat_set_flags(fd, flags) };
    check(err)
}

/// Reads up to `buf.len()` bytes from `fd` into raw pointer `buf`.
///
/// # Safety
///
/// `buf` must point to at least `len` writable bytes for the duration of the
/// call.
pub unsafe fn raw_fd_read(fd: u32, buf: *mut u8, len: usize) -> io::Result<usize> {
    let iov = Iovec { buf, buf_len: len };
    let mut nread = 0usize;
    // SAFETY: caller guarantees `buf` is valid for `len` writable bytes; `iov`
    // and `nread` remain live during the host call.
    let err = unsafe { fd_read(fd, &raw const iov, 1, &raw mut nread) };
    check(err)?;
    Ok(nread)
}

/// Writes up to `buf.len()` bytes to `fd`.
pub fn raw_fd_write(fd: u32, buf: &[u8]) -> io::Result<usize> {
    let iov = Ciovec {
        buf: buf.as_ptr(),
        buf_len: buf.len(),
    };
    let mut nwritten = 0usize;
    // SAFETY: `buf` is initialized for `buf.len()` bytes; `iov` and `nwritten`
    // remain live during the host call.
    let err = unsafe { fd_write(fd, &raw const iov, 1, &raw mut nwritten) };
    check(err)?;
    Ok(nwritten)
}

/// Reads at `offset` from `fd` without moving the file position.
///
/// # Safety
///
/// `buf` must point to at least `len` writable bytes for the duration of the
/// call.
pub unsafe fn raw_fd_pread(fd: u32, buf: *mut u8, len: usize, offset: u64) -> io::Result<usize> {
    let iov = Iovec { buf, buf_len: len };
    let mut nread = 0usize;
    // SAFETY: caller guarantees `buf` is valid for `len` writable bytes; `iov`
    // and `nread` remain live during the host call.
    let err = unsafe { fd_pread(fd, &raw const iov, 1, offset, &raw mut nread) };
    check(err)?;
    Ok(nread)
}

/// Writes at `offset` to `fd` without moving the file position.
pub fn raw_fd_pwrite(fd: u32, buf: &[u8], offset: u64) -> io::Result<usize> {
    let iov = Ciovec {
        buf: buf.as_ptr(),
        buf_len: buf.len(),
    };
    let mut nwritten = 0usize;
    // SAFETY: `buf` is initialized for `buf.len()` bytes; `iov` and `nwritten`
    // remain live during the host call.
    let err = unsafe { fd_pwrite(fd, &raw const iov, 1, offset, &raw mut nwritten) };
    check(err)?;
    Ok(nwritten)
}

/// Accepts one connection from a preopened WASI listening socket with
/// `FDFLAGS_NONBLOCK`.
pub fn raw_sock_accept(fd: u32) -> io::Result<u32> {
    let mut accepted = 0u32;
    // SAFETY: `accepted` is a valid writable `u32` for the host call.
    let err = unsafe { sock_accept(fd, FDFLAGS_NONBLOCK, &raw mut accepted) };
    check(err)?;
    Ok(accepted)
}

/// Receives bytes from a connected WASI socket into raw pointer `buf`.
///
/// # Safety
///
/// `buf` must point to at least `len` writable bytes for the duration of the
/// call.
pub unsafe fn raw_sock_recv(fd: u32, buf: *mut u8, len: usize) -> io::Result<usize> {
    let iov = Iovec { buf, buf_len: len };
    let mut datalen = 0usize;
    let mut flags = 0u16;
    // SAFETY: caller guarantees `buf` is valid for `len` writable bytes; `iov`,
    // `datalen`, and `flags` remain live during the host call.
    let err = unsafe { sock_recv(fd, &raw const iov, 1, 0, &raw mut datalen, &raw mut flags) };
    check(err)?;
    Ok(datalen)
}

/// Sends bytes on a connected WASI socket.
pub fn raw_sock_send(fd: u32, buf: &[u8]) -> io::Result<usize> {
    let iov = Ciovec {
        buf: buf.as_ptr(),
        buf_len: buf.len(),
    };
    let mut datalen = 0usize;
    // SAFETY: `buf` is initialized for `buf.len()` bytes; `iov` and `datalen`
    // remain live during the host call.
    let err = unsafe { sock_send(fd, &raw const iov, 1, 0, &raw mut datalen) };
    check(err)?;
    Ok(datalen)
}

/// Shuts down the reading, writing, or both halves of a WASI socket.
pub fn raw_sock_shutdown(fd: u32, read: bool, write: bool) -> io::Result<()> {
    let mut how = 0u8;
    if read {
        how |= SDFLAGS_RD;
    }
    if write {
        how |= SDFLAGS_WR;
    }
    // SAFETY: `sock_shutdown` takes plain integer arguments.
    let err = unsafe { sock_shutdown(fd, how) };
    check(err)
}

/// Constructs an absolute monotonic clock subscription for `deadline_ns`.
#[inline]
pub(crate) fn clock_sub(userdata: u64, deadline_ns: u64) -> Subscription {
    Subscription {
        userdata,
        u: SubscriptionU {
            tag: EVENTTYPE_CLOCK,
            u: SubscriptionUInner {
                clock: SubscriptionClock {
                    id: CLOCKID_MONOTONIC,
                    timeout: deadline_ns,
                    precision: 0,
                    flags: SUBCLOCKFLAGS_SUBSCRIPTION_CLOCK_ABSTIME,
                },
            },
        },
    }
}

/// Constructs a relative zero-timeout clock subscription for nonblocking probes.
#[inline]
pub(crate) fn immediate_clock_sub(userdata: u64) -> Subscription {
    Subscription {
        userdata,
        u: SubscriptionU {
            tag: EVENTTYPE_CLOCK,
            u: SubscriptionUInner {
                clock: SubscriptionClock {
                    id: CLOCKID_MONOTONIC,
                    timeout: 0,
                    precision: 0,
                    flags: 0,
                },
            },
        },
    }
}

/// Constructs an `FD_READ` or `FD_WRITE` subscription.
#[inline]
pub(crate) fn fd_sub(userdata: u64, fd: u32, writable: bool) -> Subscription {
    Subscription {
        userdata,
        u: SubscriptionU {
            tag: if writable {
                EVENTTYPE_FD_WRITE
            } else {
                EVENTTYPE_FD_READ
            },
            u: SubscriptionUInner {
                fd_readwrite: SubscriptionFdReadwrite {
                    file_descriptor: fd,
                },
            },
        },
    }
}
