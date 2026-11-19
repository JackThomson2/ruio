//! Thread-local TCP and UDP sockets on macOS. TCP takes numeric IP socket
//! addresses; UDP bind and connect accept standard socket addresses. Operations use
//! nonblocking system calls and wait on the socket's original runtime.
//! One read-side and one write-side wait may be pending per socket;
//! competing waits in the same direction fail with `AlreadyExists`.
//! No direct descriptors, multishot operations, or buffer pools are offered.

use std::io;
use std::mem::MaybeUninit;
use std::net::{Shutdown, SocketAddr};
use std::pin::Pin;
use std::slice;
use std::task::{Context, Poll, ready};

use ruio_kqueue::{Readiness, Registration};
use socket2::{Domain, SockAddr, SockRef, Socket, Type};

use crate::buf::{BufResult, IoBuf, IoBufMut};
use crate::io::current;

#[path = "kqueue/udp.rs"]
mod udp;
pub use udp::{Read, RecvFrom, SendTo, UdpSocket, Write};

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

fn poll_retry<T>(
    cx: &mut Context<'_>,
    wait: &mut Option<Readiness>,
    registration: &Registration,
    ready: fn(&Registration) -> Readiness,
    mut op: impl FnMut() -> io::Result<T>,
) -> Poll<io::Result<T>> {
    loop {
        if let Some(pending) = wait {
            let result = ready!(Pin::new(pending).poll(cx));
            *wait = None;
            result?;
        }
        let budget = ready!(crate::coop::poll_proceed(cx));
        match op() {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => *wait = Some(ready(registration)),
            result => {
                budget.made_progress();
                return Poll::Ready(result);
            }
        }
    }
}

async fn retry<T>(
    registration: &Registration,
    ready: fn(&Registration) -> Readiness,
    mut op: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let mut wait = None;
    std::future::poll_fn(|cx| poll_retry(cx, &mut wait, registration, ready, &mut op)).await
}

fn initialized<B: IoBuf>(buf: &B) -> &[u8] {
    match buf.bytes_init() {
        0 => &[],
        // SAFETY: IoBuf provides len initialized bytes for the borrow.
        len => unsafe { slice::from_raw_parts(buf.stable_ptr(), len) },
    }
}

fn writable<B: IoBufMut>(buf: &mut B) -> &mut [MaybeUninit<u8>] {
    match buf.bytes_total() {
        0 => &mut [],
        // SAFETY: IoBufMut provides len writable bytes for the exclusive borrow.
        len => unsafe { slice::from_raw_parts_mut(buf.stable_mut_ptr().cast(), len) },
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
            let dst = writable(&mut buf);
            if dst.is_empty() {
                return Ok(0);
            }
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
            let src = initialized(buf);
            if src.is_empty() {
                return Ok(0);
            }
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
