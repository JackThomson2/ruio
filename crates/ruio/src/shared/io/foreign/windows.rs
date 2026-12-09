use std::io;
use std::os::windows::io::AsSocket;

use ruio_iocp::portable::ready_now;

pub(crate) fn level(socket: &impl AsSocket, events: u32) -> io::Result<usize> {
    match ready_now(socket.as_socket(), events)? {
        0 => Err(io::ErrorKind::WouldBlock.into()),
        found => Ok(found as usize),
    }
}
