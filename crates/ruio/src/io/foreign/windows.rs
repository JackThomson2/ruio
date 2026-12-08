use std::io;

use ruio_iocp::portable::{Socket, events};

use super::Interest;

pub(crate) fn interest(events: u32) -> Interest {
    if events & events::SEND != 0 {
        Interest::WRITABLE
    } else {
        Interest::READABLE
    }
}

pub(crate) fn level(socket: &Socket, events: u32) -> io::Result<usize> {
    match socket.ready_now(events)? {
        0 => Err(io::ErrorKind::WouldBlock.into()),
        found => Ok(found as usize),
    }
}
