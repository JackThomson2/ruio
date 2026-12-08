use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

pub(crate) fn queue() -> io::Result<OwnedFd> {
    // SAFETY: kqueue takes no arguments.
    let raw = unsafe { libc::kqueue() };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: kqueue returned a new descriptor owned by this caller.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    // SAFETY: F_SETFD takes descriptor flags as an int.
    if unsafe { libc::fcntl(raw, libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(fd)
}

pub(crate) fn kevent(
    fd: &OwnedFd,
    changes: &[libc::kevent],
    events: &mut [libc::kevent],
) -> io::Result<usize> {
    let now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: both arrays are live for their indicated counts; the zero
    // timeout makes taking an event nonblocking even on an ordinary kqueue.
    let n = unsafe {
        libc::kevent(
            fd.as_raw_fd(),
            changes.as_ptr(),
            changes.len().try_into().unwrap(),
            events.as_mut_ptr(),
            events.len().try_into().unwrap(),
            &now,
        )
    };
    usize::try_from(n).map_err(|_| io::Error::last_os_error())
}
