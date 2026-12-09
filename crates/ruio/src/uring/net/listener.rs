use std::io;
use std::net::{self, SocketAddr};

use ruio_sys as sys;
use ruio_uring::ops::{Bind, Listen, Socket};
use ruio_uring::{Descriptor, Probe};

use super::TcpListener;

impl TcpListener {
    /// Creates, binds, and starts a TCP listener on the current runtime's
    /// ring. The listener has a plain descriptor and its socket options
    /// are left at their defaults.
    ///
    /// Takes a concrete address; use [`lookup_host`](super::lookup_host) to
    /// resolve a host name beforehand.
    ///
    /// # Errors
    ///
    /// Returns [`Unsupported`](io::ErrorKind::Unsupported) if the kernel
    /// lacks ring bind or listen (introduced in Linux 6.11). Use
    /// [`TcpListener::bind`] to bind on older kernels. Otherwise returns
    /// any error from creating, binding, or listening on the socket.
    pub async fn bind_ring(addr: SocketAddr, backlog: i32) -> io::Result<Self> {
        let probe = Probe::current()?;
        if !probe.supports_opcode(sys::IORING_OP_BIND)
            || !probe.supports_opcode(sys::IORING_OP_LISTEN)
        {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let driver = crate::driver();
        let domain = if addr.is_ipv4() {
            libc::AF_INET
        } else {
            libc::AF_INET6
        };
        let socket = driver.op(Socket::new(domain, libc::SOCK_STREAM, 0)).await?;
        let socket = driver.op(Bind::new(socket, addr)).await?;
        let socket = driver.op(Listen::new(socket, backlog)).await?;
        let Descriptor::Plain(socket) = socket else {
            return Err(io::Error::other("expected a plain listener descriptor"));
        };
        Ok(Self::from_std(net::TcpListener::from(socket)))
    }
}
