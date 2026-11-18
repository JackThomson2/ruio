//! The kqueue syscalls. Changes never dequeue events; only the engine's
//! thread takes them. `udata` is an integer ticket, never a pointer.

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::ptr;
use std::time::Duration;

pub(crate) type Event = libc::kevent64_s;

pub(crate) const EMPTY: Event = Event {
    ident: 0,
    filter: 0,
    flags: 0,
    fflags: 0,
    data: 0,
    udata: 0,
    ext: [0; 2],
};

pub(crate) const USER: Event = Event {
    filter: libc::EVFILT_USER,
    ..EMPTY
};

pub(crate) fn trigger(queue: &OwnedFd) -> io::Result<()> {
    change(
        queue,
        Event {
            fflags: libc::NOTE_TRIGGER,
            ..USER
        },
    )
}

pub(crate) fn open() -> io::Result<OwnedFd> {
    // SAFETY: kqueue takes no arguments.
    let fd = unsafe { libc::kqueue() };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: kqueue returned a new fd owned by this caller.
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    // SAFETY: fd is open; F_SETFD takes the descriptor flags as an int.
    if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
        return Err(io::Error::last_os_error());
    }
    change(
        &fd,
        Event {
            flags: libc::EV_ADD | libc::EV_CLEAR,
            ..USER
        },
    )?;
    Ok(fd)
}

pub(crate) fn change(queue: &OwnedFd, event: Event) -> io::Result<()> {
    loop {
        // SAFETY: the queue is open and the single input event is valid
        // throughout the call. Zero output slots means apply without waiting.
        let n = unsafe {
            libc::kevent64(
                queue.as_raw_fd(),
                &event,
                1,
                ptr::null_mut(),
                0,
                0,
                ptr::null(),
            )
        };
        if n >= 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

pub(crate) fn wait(
    queue: &OwnedFd,
    events: &mut [Event],
    timeout: Option<Duration>,
) -> io::Result<usize> {
    let flags = if timeout == Some(Duration::ZERO) {
        libc::KEVENT_FLAG_IMMEDIATE
    } else {
        0
    };
    let timeout = timeout.map(|d| libc::timespec {
        // Bound the kernel's conversion to nanoseconds. The caller recomputes
        // the time remaining if such a long wait ends short of its deadline.
        tv_sec: d.as_secs().min(i32::MAX as u64) as libc::time_t,
        tv_nsec: d.subsec_nanos().into(),
    });
    // SAFETY: the queue is open, the output slice has the indicated length,
    // and a non-null timeout points at an initialized timespec for the call.
    let n = unsafe {
        libc::kevent64(
            queue.as_raw_fd(),
            ptr::null(),
            0,
            events.as_mut_ptr(),
            events.len() as i32,
            flags,
            timeout.as_ref().map_or(ptr::null(), ptr::from_ref),
        )
    };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}
