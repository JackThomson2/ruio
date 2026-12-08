//! Thread-local TCP, UDP and Unix sockets on macOS. TCP takes numeric IP
//! socket addresses; Unix sockets use pathnames or connected pairs.
//! Operations use nonblocking system calls and wait on the socket's runtime.
//! One read-side and one write-side wait may be pending per socket;
//! competing waits in the same direction fail with `AlreadyExists`.
//! Receive streams can share a buffer pool without reserving buffers for
//! idle sockets.

use std::ffi::{CStr, OsStr};
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::mem::{MaybeUninit, offset_of};
use std::net::{Shutdown, SocketAddr};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{SocketAddr as UnixAddr, UnixStream as StdUnixStream};
use std::path::Path;
use std::pin::Pin;
use std::slice;
use std::task::{Context, Poll, ready};

use ruio_kqueue::{Readiness, Registration};
use socket2::{Domain, SockAddr, SockRef, Socket, Type};

use crate::buf::{BufPool, BufResult, IoBuf, IoBufMut};
use crate::io::current;

#[path = "addr.rs"]
mod addr;
pub use addr::{ToSocketAddrs, lookup_host};
#[path = "kqueue/datagram.rs"]
mod datagram;
pub use datagram::{Read, RecvFrom, SendTo, Write};
#[path = "kqueue/poll.rs"]
mod poll;
pub use poll::{PollStream, StreamSocket};
#[path = "kqueue/portable.rs"]
pub mod portable;
#[path = "kqueue/recv.rs"]
mod recv;
pub use recv::{Datagram, RecvFromStream, RecvStream};
#[path = "kqueue/udp.rs"]
mod udp;
pub use udp::UdpSocket;
#[path = "kqueue/unix_datagram.rs"]
mod unix_datagram;
pub use unix_datagram::UnixDatagram;
#[path = "kqueue/vectored.rs"]
mod vectored;

fn socket(domain: Domain) -> io::Result<Socket> {
    let socket = Socket::new(domain, Type::STREAM, None)?;
    socket.set_nonblocking(true)?;
    Ok(socket)
}

fn inet(addr: SockAddr) -> io::Result<SocketAddr> {
    addr.as_socket()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "not an IP socket address"))
}

fn pathname(path: &Path) -> io::Result<SockAddr> {
    let bytes = path.as_os_str().as_bytes();
    if bytes.is_empty() || bytes.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid Unix socket pathname",
        ));
    }
    SockAddr::unix(path)
}

fn unix_addr(addr: SockAddr) -> io::Result<UnixAddr> {
    let len = addr.len() as usize;
    if len == 0 {
        return UnixAddr::from_pathname("");
    }
    let offset = offset_of!(libc::sockaddr_un, sun_path);
    if !addr.is_unix() || !(offset..=size_of::<libc::sockaddr_un>()).contains(&len) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not a Unix socket address",
        ));
    }
    // SAFETY: the AF_UNIX address occupies len initialized bytes in the
    // storage; sun_path starts at offset and is made of single-byte chars.
    let bytes = unsafe { slice::from_raw_parts(addr.as_ptr().cast::<u8>(), len) };
    // Darwin's unnamed address has a zeroed path, while a caller using
    // SUN_LEN can bind without including the trailing NUL.
    let bytes = &bytes[offset..];
    let path = CStr::from_bytes_until_nul(bytes).map_or(bytes, CStr::to_bytes);
    UnixAddr::from_pathname(OsStr::from_bytes(path))
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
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

/// One sendmsg batch. Skip leading empty slices before applying IOV_MAX
/// so a nonempty write never reports zero solely because of that limit.
fn iov_batch<'a, 'b>(bufs: &'a [IoSlice<'b>]) -> &'a [IoSlice<'b>] {
    let first = bufs
        .iter()
        .position(|buf| !buf.is_empty())
        .unwrap_or(bufs.len());
    &bufs[first..][..(bufs.len() - first).min(libc::IOV_MAX as usize)]
}

fn listening_socket(addr: &SockAddr) -> io::Result<Socket> {
    let socket = socket(addr.domain())?;
    if !addr.is_unix() {
        socket.set_reuse_address(true)?;
    }
    socket.bind(addr)?;
    socket.listen(128)?;
    Ok(socket)
}

fn listen(addr: SockAddr) -> io::Result<Registration> {
    current()?.register_owned(listening_socket(&addr)?.into())
}

fn poll_accept(
    listener: &Registration,
    wait: &mut Option<Readiness>,
    cx: &mut Context<'_>,
) -> Poll<io::Result<(Registration, SockAddr)>> {
    let accepted = poll_retry(cx, wait, listener, Registration::readable, || {
        SockRef::from(listener).accept()
    });
    let (socket, peer) = ready!(accepted)?;
    socket.set_nonblocking(true)?;
    Poll::Ready(Ok((current()?.register_owned(socket.into())?, peer)))
}

async fn accept(listener: &Registration) -> io::Result<(Registration, SockAddr)> {
    let mut wait = None;
    poll_fn(|cx| poll_accept(listener, &mut wait, cx)).await
}

/// A nonblocking TCP listener bound to the local kqueue.
#[derive(Debug)]
pub struct TcpListener(Registration);

impl TcpListener {
    /// Binds and listens on `addr` in the current runtime.
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        listen(addr.into()).map(Self)
    }

    /// Returns the bound IP address and port.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        inet(SockRef::from(&self.0).local_addr()?)
    }

    /// Accepts one connection and returns its peer address.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (stream, peer) = accept(&self.0).await?;
        Ok((TcpStream(stream), inet(peer)?))
    }

    /// Accepts incoming connections without their peer addresses.
    pub fn incoming(&self) -> Incoming<'_, TcpStream> {
        Incoming::new(&self.0, TcpStream)
    }
}

/// A pathname Unix listener bound to the local kqueue.
#[derive(Debug)]
pub struct UnixListener(Registration);

impl UnixListener {
    /// Binds a new socket at `path`. An existing entry is not replaced, and
    /// the caller is responsible for removing the pathname after use.
    pub fn bind(path: impl AsRef<Path>) -> io::Result<Self> {
        listen(pathname(path.as_ref())?).map(Self)
    }

    /// Returns the address this listener is bound to.
    pub fn local_addr(&self) -> io::Result<UnixAddr> {
        unix_addr(SockRef::from(&self.0).local_addr()?)
    }

    /// Accepts one connection and its peer address, usually unnamed.
    pub async fn accept(&self) -> io::Result<(UnixStream, UnixAddr)> {
        let (stream, peer) = accept(&self.0).await?;
        Ok((UnixStream(stream), unix_addr(peer)?))
    }

    /// Accepts incoming connections without their peer addresses.
    pub fn incoming(&self) -> Incoming<'_, UnixStream> {
        Incoming::new(&self.0, UnixStream)
    }
}

/// The connections arriving on a [`TcpListener`] or [`UnixListener`],
/// without their peer addresses. An accept error is yielded as an item
/// and does not end the stream.
#[derive(Debug)]
pub struct Incoming<'a, S> {
    listener: &'a Registration,
    wait: Option<Readiness>,
    make: fn(Registration) -> S,
}

impl<'a, S> Incoming<'a, S> {
    fn new(listener: &'a Registration, make: fn(Registration) -> S) -> Self {
        Self {
            listener,
            wait: None,
            make,
        }
    }

    /// The next connection, or an error the system reported instead.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<S>>> {
        let accepted = ready!(poll_accept(self.listener, &mut self.wait, cx));
        Poll::Ready(Some(accepted.map(|(stream, _)| (self.make)(stream))))
    }

    /// The next connection; see [`poll_next`](Self::poll_next).
    /// Cancelling this future releases its readiness wait.
    pub async fn next(&mut self) -> Option<io::Result<S>> {
        // The future owns the wait, so cancellation releases it.
        let mut incoming = Self {
            wait: self.wait.take(),
            ..*self
        };
        poll_fn(|cx| incoming.poll_next(cx)).await
    }
}

async fn finish_connect(
    socket: &Socket,
    addr: &SockAddr,
    pending: impl Fn(&io::Error) -> bool,
    writable: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    match socket.connect(addr) {
        Ok(()) => {}
        Err(e) if pending(&e) => {
            writable.await?;
            if let Some(error) = socket.take_error()? {
                return Err(error);
            }
        }
        Err(e) => return Err(e),
    }
    Ok(())
}

fn tcp_pending(e: &io::Error) -> bool {
    // An interrupted TCP connect continues asynchronously.
    matches!(e.raw_os_error(), Some(libc::EINPROGRESS | libc::EINTR))
        || e.kind() == io::ErrorKind::WouldBlock
}

fn unix_pending(e: &io::Error) -> bool {
    // A pathname lookup can be interrupted before a connection starts.
    e.raw_os_error() == Some(libc::EINPROGRESS)
}

async fn connect(addr: SockAddr, pending: impl Fn(&io::Error) -> bool) -> io::Result<Registration> {
    let handle = current()?;
    let reg = handle.register_owned(socket(addr.domain())?.into())?;
    finish_connect(&SockRef::from(&reg), &addr, pending, reg.writable()).await?;
    Ok(reg)
}

/// A nonblocking TCP stream bound to the local kqueue.
#[derive(Debug)]
pub struct TcpStream(Registration);

impl TcpStream {
    /// Connects without blocking the runtime thread.
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        connect(addr.into(), tcp_pending).await.map(Self)
    }
}

/// A nonblocking Unix stream bound to the local kqueue.
#[derive(Debug)]
pub struct UnixStream(Registration);

impl UnixStream {
    /// Connects to the listener at `path`.
    pub async fn connect(path: impl AsRef<Path>) -> io::Result<Self> {
        connect(pathname(path.as_ref())?, unix_pending)
            .await
            .map(Self)
    }

    /// Makes two connected, unnamed streams on the current runtime.
    pub fn pair() -> io::Result<(Self, Self)> {
        let handle = current()?;
        let (a, b) = StdUnixStream::pair()?;
        a.set_nonblocking(true)?;
        b.set_nonblocking(true)?;
        Ok((
            Self(handle.register_owned(a.into())?),
            Self(handle.register_owned(b.into())?),
        ))
    }
}

async fn send(reg: &Registration, src: &[u8]) -> io::Result<usize> {
    if src.is_empty() {
        return Ok(0);
    }
    retry(reg, Registration::writable, || {
        SockRef::from(reg).send_with_flags(src, libc::MSG_NOSIGNAL)
    })
    .await
}

/// The address family affects setup, not byte-stream I/O.
macro_rules! stream_io {
    ($stream:ty) => {
        impl $stream {
            /// Reads into `buf` up to its capacity. Returns the byte count
            /// (zero at EOF) and the original buffer, including on error.
            pub async fn read<B: IoBufMut>(&self, mut buf: B) -> BufResult<usize, B> {
                let mut wait = None;
                let result = std::future::poll_fn(|cx| {
                    poll::recv(&self.0, &mut wait, cx, writable(&mut buf))
                })
                .await;
                if let Ok(n) = result {
                    // SAFETY: recv initialized the first n bytes.
                    unsafe { buf.set_init(n) };
                }
                (result, buf)
            }

            /// Receives incoming data into buffers of `pool`; see [`RecvStream`].
            pub fn recv_stream(&self, pool: &BufPool) -> RecvStream<'_> {
                RecvStream::bytes(&self.0, pool)
            }

            /// Writes as much of the initialized data as the socket accepts.
            pub async fn write<B: IoBuf>(&self, buf: B) -> BufResult<usize, B> {
                (send(&self.0, initialized(&buf)).await, buf)
            }

            /// Writes every initialized byte. Cancellation or error does not
            /// undo earlier partial writes.
            pub async fn write_all<B: IoBuf>(&self, buf: B) -> BufResult<(), B> {
                let mut rest = initialized(&buf);
                while !rest.is_empty() {
                    match send(&self.0, rest).await {
                        Ok(0) => return (Err(io::ErrorKind::WriteZero.into()), buf),
                        Ok(n) => rest = &rest[n..],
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
    };
}

stream_io!(TcpStream);
stream_io!(UnixStream);
