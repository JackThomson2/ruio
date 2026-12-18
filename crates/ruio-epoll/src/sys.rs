//! The engine's system calls: an epoll instance, what it watches, the waits
//! on it, and the clock their timeouts run on.

use std::ffi::{c_int, c_long};
use std::fs::File;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::ptr;
use std::time::Duration;

use crate::Interest;

/// What an instance reports of one of its descriptors.
pub(crate) type Event = libc::epoll_event;

/// The events that say a read is worth making: data, or the peer's end of
/// the stream.
pub(crate) const READABLE: u32 = (libc::EPOLLIN | libc::EPOLLRDHUP) as u32;

/// The events that say a read has nothing more to wait for: the peer has
/// ended the stream, or hung up.
pub(crate) const END: u32 = (libc::EPOLLRDHUP | libc::EPOLLHUP) as u32;

/// The event that says a write is worth making.
pub(crate) const WRITABLE: u32 = libc::EPOLLOUT as u32;

/// The events an instance reports whatever it was asked for, an error and
/// a hang-up, which a call in either direction finds.
pub(crate) const BROKEN: u32 = (libc::EPOLLERR | libc::EPOLLHUP) as u32;

/// What an instance is asked of a descriptor it watches in the directions
/// given, reads first: each edge-triggered, so that it is reported once as
/// it becomes ready, and not for as long as it stays so.
fn asked([read, write]: [bool; 2]) -> u32 {
    let mut events = libc::EPOLLET as u32;
    if read {
        events |= READABLE;
    }
    if write {
        events |= WRITABLE;
    }
    events
}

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
        // An Android app's seccomp filter kills the process for a call that
        // bionic does not list, rather than failing it, and bionic lists
        // this one from Android 15, API level 35, on.
        #[cfg(target_os = "android")]
        if api_level() < 35 {
            return Ok(Self::Millis);
        }
        let mut events = [MaybeUninit::uninit()];
        match wait(instance, &mut events, Some(Duration::ZERO), Self::Nanos) {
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

/// The API level of the Android the process runs on, or 0, the oldest's,
/// if the system's properties do not say: a level taken for newer than it
/// is would let the engine make a call that kills the process.
#[cfg(target_os = "android")]
fn api_level() -> u32 {
    let mut level = [0u8; libc::PROP_VALUE_MAX as usize];
    // SAFETY: the name is a C string, and the call writes at most
    // PROP_VALUE_MAX bytes to `level`, the terminating NUL among them,
    // and returns how many of them come before it.
    let len = unsafe {
        libc::__system_property_get(c"ro.build.version.sdk".as_ptr(), level.as_mut_ptr().cast())
    };
    str::from_utf8(&level[..len as usize])
        .ok()
        .and_then(|level| level.parse().ok())
        .unwrap_or(0)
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

/// A new descriptor for the process `pid`, closed across `exec`, which is
/// readable from the process's exit on.
///
/// # Errors
///
/// With `ENOSYS` on a kernel older than Linux 5.3, which has no
/// `pidfd_open`, and with `ESRCH` if there is no such process.
pub(crate) fn pidfd(pid: u32) -> io::Result<OwnedFd> {
    // SAFETY: pidfd_open takes a process ID and flags, makes a descriptor
    // and touches no memory.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid.cast_signed(), 0u32) };
    // SAFETY: `fd` is what pidfd_open returned just now, and a descriptor
    // or -1 is no wider than an int.
    unsafe { owned(fd as c_int) }
}

#[cfg(test)]
thread_local! {
    /// How many changes the calling thread has made to what instances watch.
    pub(crate) static CONTROLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Changes what `instance` watches of `fd` as `op` says, an
/// `EPOLL_CTL_*`, to `events`, reported with `key`.
fn control(instance: &OwnedFd, op: c_int, fd: RawFd, events: u32, key: u64) -> io::Result<()> {
    #[cfg(test)]
    CONTROLS.set(CONTROLS.get() + 1);
    let mut event = Event { events, u64: key };
    // SAFETY: the kernel copies `event` during the call, and takes the
    // descriptors as numbers: one that names no open file fails the call.
    let changed = unsafe { libc::epoll_ctl(instance.as_raw_fd(), op, fd, &mut event) };
    if changed < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Has `instance` report, with `key`, each time `fd` has something to
/// read, as an unparker's eventfd does once it is written to.
pub(crate) fn watch_readable(instance: &OwnedFd, fd: BorrowedFd<'_>, key: u64) -> io::Result<()> {
    let events = (libc::EPOLLIN | libc::EPOLLET) as u32;
    control(instance, libc::EPOLL_CTL_ADD, fd.as_raw_fd(), events, key)
}

/// Has `instance` report, with `key`, each time a call on `fd`, a
/// descriptor the caller keeps open, becomes worth making in one of
/// `directions`, reads first, and first what is worth making now: all it
/// is to report of the descriptor from now on, which it watches already or
/// does not, as `watched` says. Asked again what it was asked before, it
/// reports anew what holds now.
///
/// # Errors
///
/// With `EPERM` for a file that is always ready, as one on a disk is.
pub(crate) fn watch(
    instance: &OwnedFd,
    fd: RawFd,
    key: u64,
    directions: [bool; 2],
    watched: bool,
) -> io::Result<()> {
    let op = if watched {
        libc::EPOLL_CTL_MOD
    } else {
        libc::EPOLL_CTL_ADD
    };
    control(instance, op, fd, asked(directions), key)
}

/// Has `instance`, which does not watch `fd`, report once, with `key`,
/// that a call on it is worth making in `interest`, as soon as one is. It
/// holds the descriptor past that report, reporting no more of it, until
/// [`unwatch`] takes it out.
///
/// # Errors
///
/// With `EPERM` for a file that is always ready, as one on a disk is.
pub(crate) fn watch_once(
    instance: &OwnedFd,
    fd: BorrowedFd<'_>,
    key: u64,
    interest: Interest,
) -> io::Result<()> {
    let ready = match interest {
        Interest::Readable => READABLE,
        Interest::Writable => WRITABLE,
    };
    let events = ready | libc::EPOLLONESHOT as u32;
    control(instance, libc::EPOLL_CTL_ADD, fd.as_raw_fd(), events, key)
}

/// Has `instance` report no more of `fd`, which it watches. Closing the
/// descriptor would not: an instance watches the open file, and goes on
/// reporting it while another descriptor, a duplicate's, keeps it open.
///
/// `fd` is a number, for a registration to give as it is dropped, ahead of
/// the descriptor it owns.
pub(crate) fn unwatch(instance: &OwnedFd, fd: RawFd) {
    // Fails only if the instance does not watch the descriptor, which
    // leaves nothing to undo.
    let _ = control(instance, libc::EPOLL_CTL_DEL, fd, 0, 0);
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
/// or, with none, for as long as that takes, and returns those it wrote to
/// `events`, which has room for one at least: none if the timeout passed
/// first.
///
/// # Errors
///
/// With [`io::ErrorKind::Interrupted`] if a signal's handler ran instead,
/// and at [`Resolution::Nanos`] with `ENOSYS` on a kernel without the call.
pub(crate) fn wait<'a>(
    instance: &OwnedFd,
    events: &'a mut [MaybeUninit<Event>],
    timeout: Option<Duration>,
    resolution: Resolution,
) -> io::Result<&'a [Event]> {
    let room = c_int::try_from(events.len()).unwrap_or(c_int::MAX);
    let written = events.as_mut_ptr().cast::<Event>();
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
                    written,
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
            let reported =
                unsafe { libc::epoll_wait(instance.as_raw_fd(), written, room, timeout) };
            c_long::from(reported)
        }
    };
    let reported = usize::try_from(reported).map_err(|_| io::Error::last_os_error())?;
    // SAFETY: the kernel wrote the first `reported` events.
    Ok(unsafe { events[..reported].assume_init_ref() })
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
