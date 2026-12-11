//! The engine's system calls: an epoll instance, the waits on it, and the
//! clock their timeouts run on.

use std::ffi::{c_int, c_long};
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::ptr;
use std::time::Duration;

/// What an instance reports of one of its descriptors.
pub(crate) type Event = libc::epoll_event;

/// An event that reports nothing, for a wait to write over.
pub(crate) const NO_EVENT: Event = Event { events: 0, u64: 0 };

/// The kernel's `struct __kernel_timespec`, whose seconds are 64 bits wide
/// on every architecture, where libc's `timespec` has them as wide as a
/// `long`.
#[repr(C)]
struct Timespec {
    tv_sec: i64,
    tv_nsec: i64,
}

/// The unit in which a wait's timeout reaches the kernel, and so the call
/// that takes it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Resolution {
    /// Nanoseconds: `epoll_pwait2`, which Linux has from 5.11.
    Nanos,
    /// Milliseconds: `epoll_wait`.
    Millis,
}

impl Resolution {
    /// The finest the running kernel has, which a wait on `instance` that
    /// does not wait finds out. The instance must have nothing to report,
    /// as that wait would take it.
    pub(crate) fn probe(instance: &OwnedFd) -> io::Result<Self> {
        match wait(instance, &mut [NO_EVENT], Some(Duration::ZERO), Self::Nanos) {
            Ok(_) => Ok(Self::Nanos),
            // A kernel older than the call does not know its number. Nor
            // does a sandbox's filter written before it, which may refuse
            // the call instead: `EPERM` is no error of the call's own.
            Err(e) if matches!(e.raw_os_error(), Some(libc::ENOSYS | libc::EPERM)) => {
                Ok(Self::Millis)
            }
            Err(e) => Err(e),
        }
    }
}

/// Takes ownership of the descriptor a system call made, or reports the
/// error it left instead.
///
/// # Safety
///
/// `fd` must be what a system call that makes a descriptor returned, to a
/// caller that has not used it since.
unsafe fn owned(fd: c_int) -> io::Result<OwnedFd> {
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the caller's contract: the descriptor is new, and nothing
    // else owns it.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// A new epoll instance, closed across `exec`.
pub(crate) fn instance() -> io::Result<OwnedFd> {
    // SAFETY: epoll_create1 makes a descriptor and touches no memory.
    let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    // SAFETY: `fd` is what epoll_create1 returned just now.
    unsafe { owned(fd) }
}

/// A new eventfd with nothing to read, closed across `exec`, whose writes
/// do not block.
pub(crate) fn eventfd() -> io::Result<File> {
    // SAFETY: eventfd makes a descriptor and touches no memory.
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    // SAFETY: `fd` is what eventfd returned just now.
    unsafe { owned(fd) }.map(File::from)
}

/// Has `instance` report when `fd` has something to read, edge-triggered:
/// once as it arrives, not for as long as it is left unread.
pub(crate) fn add_readable(instance: &OwnedFd, fd: BorrowedFd<'_>) -> io::Result<()> {
    let mut event = Event {
        events: (libc::EPOLLIN | libc::EPOLLET) as u32,
        u64: 0,
    };
    // SAFETY: both descriptors are open, and the kernel copies `event`
    // during the call.
    let added = unsafe {
        libc::epoll_ctl(
            instance.as_raw_fd(),
            libc::EPOLL_CTL_ADD,
            fd.as_raw_fd(),
            &mut event,
        )
    };
    if added < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// The time on `CLOCK_MONOTONIC`, from its zero: the clock the kernel
/// counts a wait's timeout on, and `Instant` counts on on Linux.
pub(crate) fn now() -> Duration {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes the one timespec it is given.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) };
    Duration::new(
        u64::try_from(now.tv_sec).unwrap_or(0),
        u32::try_from(now.tv_nsec).unwrap_or(0),
    )
}

/// `timeout` in milliseconds, rounded up, so that a wait for it does not
/// end before it, and as many as the call takes at the most: a longer wait
/// ends short, and its caller waits again for the rest.
fn millis(timeout: Duration) -> c_int {
    c_int::try_from(timeout.as_nanos().div_ceil(1_000_000)).unwrap_or(c_int::MAX)
}

/// Waits until `instance` has events to report, for `timeout` at the most
/// or, with none, for as long as that takes, and returns how many it wrote
/// to `events`, which has room for one at least: none if the timeout
/// passed first.
///
/// # Errors
///
/// With [`io::ErrorKind::Interrupted`] if a signal's handler ran instead,
/// and at [`Resolution::Nanos`] with `ENOSYS` on a kernel without the call.
pub(crate) fn wait(
    instance: &OwnedFd,
    events: &mut [Event],
    timeout: Option<Duration>,
    resolution: Resolution,
) -> io::Result<usize> {
    let room = c_int::try_from(events.len()).unwrap_or(c_int::MAX);
    let reported = match resolution {
        Resolution::Nanos => {
            let timeout = timeout.map(|timeout| Timespec {
                // A wait of more seconds than the kernel counts lasts as many
                // as it does count.
                tv_sec: i64::try_from(timeout.as_secs()).unwrap_or(i64::MAX),
                tv_nsec: i64::from(timeout.subsec_nanos()),
            });
            // SAFETY: the kernel writes at most `room` events to `events`,
            // and reads the timeout, if there is one, during the call. It
            // is given no signal mask, and so reads no size of one.
            unsafe {
                libc::syscall(
                    libc::SYS_epoll_pwait2,
                    instance.as_raw_fd(),
                    events.as_mut_ptr(),
                    room,
                    timeout.as_ref().map_or(ptr::null(), ptr::from_ref),
                    ptr::null::<libc::sigset_t>(),
                    0usize,
                )
            }
        }
        Resolution::Millis => {
            let timeout = timeout.map_or(-1, millis);
            // SAFETY: the kernel writes at most `room` events to `events`.
            let reported = unsafe {
                libc::epoll_wait(instance.as_raw_fd(), events.as_mut_ptr(), room, timeout)
            };
            c_long::from(reported)
        }
    };
    usize::try_from(reported).map_err(|_| io::Error::last_os_error())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rounded down, a wait for less than a millisecond would not wait, and
    /// its caller would turn in a loop until the time had passed.
    #[test]
    fn a_timeout_in_milliseconds_is_rounded_up() {
        assert_eq!(millis(Duration::ZERO), 0);
        assert_eq!(millis(Duration::from_nanos(1)), 1);
        assert_eq!(millis(Duration::from_millis(1)), 1);
        assert_eq!(millis(Duration::from_micros(1_001)), 2);
        assert_eq!(millis(Duration::MAX), c_int::MAX);
    }
}
