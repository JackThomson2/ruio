//! Darwin sockets need a separate call to enable nonblocking mode.

use std::io;

use socket2::{Domain, SockAddr, Socket, Type};

pub(super) fn socket(domain: Domain, ty: Type) -> io::Result<Socket> {
    nonblocking(Socket::new(domain, ty, None)?)
}

pub(super) fn pair(ty: Type) -> io::Result<(Socket, Socket)> {
    let (a, b) = Socket::pair(Domain::UNIX, ty, None)?;
    Ok((nonblocking(a)?, nonblocking(b)?))
}

pub(super) fn accept(listener: &Socket) -> io::Result<(Socket, SockAddr)> {
    let (socket, peer) = listener.accept()?;
    Ok((nonblocking(socket)?, peer))
}

fn nonblocking(socket: Socket) -> io::Result<Socket> {
    socket.set_nonblocking(true)?;
    Ok(socket)
}
