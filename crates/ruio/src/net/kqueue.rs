//! Thread-local TCP sockets on macOS. Bind and connect take numeric IP socket
//! addresses; there is no DNS resolution. Operations use nonblocking system
//! calls and wait on the socket's original runtime. One read-side and one
//! write-side wait may be pending per socket; competing waits in the same
//! direction fail with `AlreadyExists`. No direct descriptors, multishot
//! operations, or buffer pools are offered.

use std::io;
use std::net::{Shutdown, SocketAddr};
use std::slice;

use ruio_kqueue::{Readiness, Registration};
use socket2::{Domain, SockAddr, SockRef, Socket, Type};

use crate::buf::{BufResult, IoBuf, IoBufMut};
use crate::io::current;

fn socket(addr: SocketAddr) -> io::Result<Socket> {
    // Socket::new sets SO_NOSIGPIPE on Darwin. Accepted sockets inherit it.
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, None)?;
    socket.set_nonblocking(true)?;
    Ok(socket)
}

fn inet(addr: SockAddr) -> io::Result<SocketAddr> {
    addr.as_socket()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "not an IP socket address"))
}

async fn retry<T>(
    registration: &Registration,
    ready: fn(&Registration) -> Readiness,
    mut op: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    loop {
        let budget = std::future::poll_fn(crate::coop::poll_proceed).await;
        match op() {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => ready(registration).await?,
            result => {
                budget.made_progress();
                return result;
            }
        }
    }
}

/// A nonblocking TCP listener bound to the local kqueue.
#[derive(Debug)]
pub struct TcpListener(Registration);

impl TcpListener {
    /// Binds and listens on `addr` in the current runtime.
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        let handle = current()?;
        let socket = socket(addr)?;
        socket.set_reuse_address(true)?;
        socket.bind(&addr.into())?;
        socket.listen(128)?;
        Ok(Self(handle.register_owned(socket.into())?))
    }

    /// Returns the bound IP address and port.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        inet(SockRef::from(&self.0).local_addr()?)
    }

    /// Accepts one connection and returns its peer address.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let listener = SockRef::from(&self.0);
        let (socket, peer) = retry(&self.0, Registration::readable, || listener.accept()).await?;
        socket.set_nonblocking(true)?;
        Ok((
            TcpStream(current()?.register_owned(socket.into())?),
            inet(peer)?,
        ))
    }
}

/// A nonblocking TCP stream bound to the local kqueue.
#[derive(Debug)]
pub struct TcpStream(Registration);

impl TcpStream {
    /// Connects without blocking the runtime thread.
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        let handle = current()?;
        let socket = socket(addr)?;
        let registration = handle.register_owned(socket.into())?;
        let socket = SockRef::from(&registration);
        match socket.connect(&addr.into()) {
            Ok(()) => {}
            // An interrupted connect continues asynchronously: don't start
            // another connect on the same descriptor.
            Err(e)
                if matches!(e.raw_os_error(), Some(libc::EINPROGRESS | libc::EINTR))
                    || e.kind() == io::ErrorKind::WouldBlock =>
            {
                registration.writable().await?;
                if let Some(error) = socket.take_error()? {
                    return Err(error);
                }
            }
            Err(e) => return Err(e),
        }
        Ok(Self(registration))
    }

    /// Reads into `buf` from its start up to its capacity. Returns the
    /// number read (zero at EOF) and the original buffer, including on error.
    pub async fn read<B: IoBufMut>(&self, mut buf: B) -> BufResult<usize, B> {
        let socket = SockRef::from(&self.0);
        let result = retry(&self.0, Registration::readable, || {
            let len = buf.bytes_total();
            if len == 0 {
                return Ok(0);
            }
            // SAFETY: IoBufMut provides len writable bytes. recv takes a
            // MaybeUninit slice and retains no reference after the syscall.
            let dst = unsafe { slice::from_raw_parts_mut(buf.stable_mut_ptr().cast(), len) };
            socket.recv(dst)
        })
        .await;
        if let Ok(n) = result {
            // SAFETY: recv initialized the first n bytes (or n is zero).
            unsafe { buf.set_init(n) };
        }
        (result, buf)
    }

    async fn write_from<B: IoBuf>(&self, buf: &B, offset: usize) -> io::Result<usize> {
        let socket = SockRef::from(&self.0);
        retry(&self.0, Registration::writable, || {
            let len = buf.bytes_init();
            if len == 0 {
                return Ok(0);
            }
            // SAFETY: IoBuf guarantees the first len bytes are initialized.
            let src = unsafe { slice::from_raw_parts(buf.stable_ptr(), len) };
            socket.send(&src[offset..])
        })
        .await
    }

    /// Writes as much of the initialized data as the socket accepts.
    pub async fn write<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
        (self.write_from(&buf, 0).await, buf)
    }

    /// Writes every initialized byte. Cancellation or error does not undo
    /// earlier partial writes.
    pub async fn write_all<B: IoBuf>(&self, buf: B) -> BufResult<(), B> {
        let mut offset = 0;
        while offset < buf.bytes_init() {
            match self.write_from(&buf, offset).await {
                Ok(0) => return (Err(io::ErrorKind::WriteZero.into()), buf),
                Ok(n) => offset += n,
                Err(e) => return (Err(e), buf),
            }
        }
        (Ok(()), buf)
    }

    /// Shuts down one or both halves of the connection.
    pub async fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        SockRef::from(&self.0).shutdown(how)
    }
}
