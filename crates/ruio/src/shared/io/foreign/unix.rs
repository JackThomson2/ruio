use std::io;
use std::os::fd::AsRawFd;

#[cfg(ruio_uring)]
pub(crate) fn interest(events: u32) -> super::Interest {
    if events & libc::POLLOUT as u32 != 0 {
        super::Interest::WRITABLE
    } else {
        super::Interest::READABLE
    }
}

/// The level now, including error and hangup. A stale readiness hint must
/// yield WouldBlock so the reactor clears it and waits for the next edge.
pub(crate) fn level(fd: &impl AsRawFd, events: u32) -> io::Result<usize> {
    let mut poll = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: events as libc::c_short,
        revents: 0,
    };
    loop {
        // SAFETY: poll(2) reads and writes the one pollfd provided.
        if unsafe { libc::poll(&raw mut poll, 1, 0) } >= 0 {
            break;
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
    match poll.revents.cast_unsigned() {
        0 => Err(io::ErrorKind::WouldBlock.into()),
        events => Ok(events.into()),
    }
}
