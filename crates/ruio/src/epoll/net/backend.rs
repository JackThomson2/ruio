//! Linux can set both descriptor flags in the syscall creating the socket.

use std::io;
use std::net;
use std::os::fd::{AsRawFd, FromRawFd};

use socket2::{Domain, SockAddr, Socket, Type};

use super::{TcpListener, bind_socket, current, first_bound};

pub(super) fn socket(domain: Domain, ty: Type) -> io::Result<Socket> {
    Socket::new(domain, ty.nonblocking(), None)
}

pub(super) fn pair(ty: Type) -> io::Result<(Socket, Socket)> {
    Socket::pair(Domain::UNIX, ty.nonblocking(), None)
}

pub(super) fn accept(listener: &Socket) -> io::Result<(Socket, SockAddr)> {
    let accept = |addr: *mut socket2::SockAddrStorage, len| {
        // SAFETY: try_init supplies sockaddr_storage and its capacity.
        let fd = unsafe {
            libc::accept4(
                listener.as_raw_fd(),
                addr.cast(),
                len,
                libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            )
        };
        if fd == -1 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: accept4 returned a new descriptor owned by the caller.
        Ok(unsafe { Socket::from_raw_fd(fd) })
    };
    // SAFETY: on success accept4 initializes the address and length of
    // an IP or Unix peer, both of which fit in sockaddr_storage.
    unsafe { SockAddr::try_init(accept) }
}

pub(super) fn reuseport(addr: impl net::ToSocketAddrs) -> io::Result<Socket> {
    first_bound(addr, |addr| {
        let addr = SockAddr::from(addr);
        let socket = socket(addr.domain(), Type::STREAM)?;
        socket.set_reuse_port(true)?;
        bind_socket(socket, &addr)
    })
}

impl TcpListener {
    /// Binds with `SO_REUSEPORT`. Linux distributes new connections among
    /// the listening sockets, each with its own accept queue. Keep every
    /// listener accepting. For port zero, pass the first listener's
    /// [`local_addr`](Self::local_addr) to the others.
    pub fn bind_reuseport(addr: impl net::ToSocketAddrs) -> io::Result<Self> {
        let registration = current()?.register_owned(reuseport(addr)?.into())?;
        Ok(Self { registration })
    }
}
