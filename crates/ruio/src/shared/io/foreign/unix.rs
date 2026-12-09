use std::io;
use std::os::fd::AsRawFd;

use crate::io::portable::poll_level_once;

/// The level now, including error and hangup. A stale readiness hint must
/// yield WouldBlock so the reactor clears it and waits for the next edge.
pub(crate) fn level(fd: &impl AsRawFd, events: u32) -> io::Result<usize> {
    let fd = fd.as_raw_fd();
    loop {
        match poll_level_once(fd, events) {
            Ok(0) => return Err(io::ErrorKind::WouldBlock.into()),
            Ok(events) => return Ok(events as usize),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
}
