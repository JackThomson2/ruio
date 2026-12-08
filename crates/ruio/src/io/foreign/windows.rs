use std::io;
use std::os::windows::io::AsSocket;

use ruio_iocp::portable::{events, ready_now};

use super::Interest;

pub(crate) fn interest(events: u32) -> Interest {
    if events & events::SEND != 0 {
        Interest::WRITABLE
    } else {
        Interest::READABLE
    }
}

pub(crate) fn level(socket: &impl AsSocket, events: u32) -> io::Result<usize> {
    match ready_now(socket.as_socket(), events)? {
        0 => Err(io::ErrorKind::WouldBlock.into()),
        found => Ok(found as usize),
    }
}
