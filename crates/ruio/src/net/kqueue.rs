//! Thread-local TCP, UDP and Unix sockets on macOS. TCP takes IP addresses
//! or host names; Unix sockets use pathnames or connected pairs.
//! Operations use nonblocking system calls and wait on the socket's runtime.
//! One read-side and one write-side wait may be pending per socket;
//! competing waits in the same direction fail with `AlreadyExists`.
//! Receive streams can share a buffer pool without reserving buffers for
//! idle sockets.

use std::ffi::{CStr, OsStr};
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::mem::{MaybeUninit, offset_of};
use std::net::{self, SocketAddr};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{SocketAddr as UnixAddr, UnixStream as StdUnixStream};
use std::path::Path;
use std::pin::Pin;
use std::slice;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ruio_kqueue::{Readiness, Registration};
use socket2::{Domain, SockAddr, SockRef, Socket, Type};

use crate::buf::{IoBuf, IoBufMut};
use crate::io::current;

#[path = "addr.rs"]
mod addr;
pub use addr::{ToSocketAddrs, lookup_host};
#[path = "kqueue/behind.rs"]
mod behind;
pub use behind::{Flush, WriteBehind};
#[path = "kqueue/datagram.rs"]
mod datagram;
pub use datagram::{RecvFrom, SendTo};
#[path = "kqueue/op.rs"]
mod op;
#[path = "kqueue/poll.rs"]
mod poll;
pub use poll::{PollStream, StreamSocket};
#[path = "kqueue/portable.rs"]
pub mod portable;
#[path = "kqueue/recv.rs"]
mod recv;
pub use recv::{Datagram, RecvFromStream, RecvStream};
#[path = "kqueue/shared.rs"]
mod shared;
#[path = "kqueue/stream.rs"]
mod stream;
pub use stream::*;
#[path = "kqueue/udp.rs"]
mod udp;
pub use udp::UdpSocket;
#[path = "kqueue/unix_datagram.rs"]
mod unix_datagram;
pub use unix_datagram::UnixDatagram;
#[path = "kqueue/vectored.rs"]
mod vectored;

/// Darwin rejects socket syscall lengths of INT_MAX or greater.
const MAX_BYTES: usize = libc::c_int::MAX as usize - 1;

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

fn bind_tcp<T>(
    addr: impl net::ToSocketAddrs,
    mut bind: impl FnMut(SocketAddr) -> io::Result<T>,
) -> io::Result<T> {
    let mut last = None;
    for addr in addr.to_socket_addrs()? {
        match bind(addr) {
            Ok(listener) => return Ok(listener),
            Err(e) => last = Some(e),
        }
    }
    Err(last.unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no local address")))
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

/// Accepts one connection and its peer address. Dropping the future or
/// reaching its deadline releases the listener's readiness wait.
#[must_use = "an accept does nothing until polled"]
#[derive(Debug)]
pub struct Accept<'a, S, A = SocketAddr> {
    listener: &'a Registration,
    wait: Option<Readiness>,
    deadline: op::Deadline,
    make: fn(Registration) -> S,
    address: fn(SockAddr) -> io::Result<A>,
}

impl<'a, S, A> Accept<'a, S, A> {
    fn new(
        listener: &'a Registration,
        make: fn(Registration) -> S,
        address: fn(SockAddr) -> io::Result<A>,
    ) -> Self {
        Self {
            listener,
            wait: None,
            deadline: Default::default(),
            make,
            address,
        }
    }

    /// Bounds the wait from the first poll. A connection that can already
    /// be accepted wins over the timeout.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.deadline.set(duration);
        self
    }
}

impl<S, A> Future for Accept<'_, S, A> {
    type Output = io::Result<(S, A)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let result = ready!(this.deadline.poll(cx, |cx| poll_accept(
            this.listener,
            &mut this.wait,
            cx
        )));
        this.wait = None;
        let (reg, peer) = result?;
        Poll::Ready(Ok(((this.make)(reg), (this.address)(peer)?)))
    }
}

/// A nonblocking TCP listener bound to the local kqueue.
#[derive(Debug)]
pub struct TcpListener {
    // Close the registered descriptor before releasing the share, which
    // may close the last descriptor and remove the registry entry.
    registration: Registration,
    _share: Option<shared::Share>,
}

impl TcpListener {
    /// Binds the first address that works in the current runtime. As with
    /// [`std::net::TcpListener::bind`], host names resolve on the calling
    /// thread. To resolve without blocking it, use [`lookup_host`] first.
    ///
    /// Returns the last bind error, or `InvalidInput` for an empty list.
    pub fn bind(addr: impl net::ToSocketAddrs) -> io::Result<Self> {
        bind_tcp(addr, |addr| {
            Ok(Self {
                registration: listen(addr.into())?,
                _share: None,
            })
        })
    }

    /// Binds as [`bind`](Self::bind) does, but lets local listeners on
    /// several runtimes share one address and one accept queue. Each
    /// listener waits on its own kqueue and can take the next connection;
    /// an idle listener does not hold up the others. There is no guarantee
    /// of fairness and no sharing across processes.
    ///
    /// Binding port zero always creates a fresh socket. Pass its
    /// [`local_addr`](Self::local_addr) to the other listeners. The socket
    /// closes when the last listener is dropped. An ordinary bind and
    /// a shared bind to the same address conflict with `AddrInUse`.
    pub fn bind_reuseport(addr: impl net::ToSocketAddrs) -> io::Result<Self> {
        bind_tcp(addr, |addr| {
            let (registration, share) = shared::bind(addr)?;
            Ok(Self {
                registration,
                _share: Some(share),
            })
        })
    }

    /// Returns the bound IP address and port.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        inet(SockRef::from(&self.registration).local_addr()?)
    }

    /// Accepts one connection and returns its peer address.
    pub fn accept(&self) -> Accept<'_, TcpStream> {
        Accept::new(&self.registration, TcpStream::new, inet)
    }

    /// Accepts incoming connections without their peer addresses.
    pub fn incoming(&self) -> Incoming<'_, TcpStream> {
        Incoming::new(&self.registration, TcpStream::new)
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
    pub fn accept(&self) -> Accept<'_, UnixStream, UnixAddr> {
        Accept::new(&self.0, UnixStream::new, unix_addr)
    }

    /// Accepts incoming connections without their peer addresses.
    pub fn incoming(&self) -> Incoming<'_, UnixStream> {
        Incoming::new(&self.0, UnixStream::new)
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

fn interrupted<T>(mut syscall: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match syscall() {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            result => return result,
        }
    }
}

async fn finish_connect(
    socket: &Socket,
    addr: &SockAddr,
    pending: impl Fn(&io::Error) -> bool,
    writable: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    loop {
        match socket.connect(addr) {
            Ok(()) => return Ok(()),
            Err(e) if pending(&e) => break,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    writable.await?;
    interrupted(|| socket.take_error())?.map_or(Ok(()), Err)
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

async fn connect_tcp<T, F: Future<Output = io::Result<T>>>(
    addr: impl ToSocketAddrs,
    mut connect: impl FnMut(SocketAddr) -> F,
) -> io::Result<T> {
    let mut last = None;
    for addr in addr::resolve(&addr).await? {
        match connect(addr).await {
            Ok(stream) => return Ok(stream),
            Err(e) => last = Some(e),
        }
    }
    Err(last.unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no peer address")))
}

/// A nonblocking TCP stream bound to the local kqueue.
#[derive(Debug)]
pub struct TcpStream {
    registration: Registration,
    behind: behind::Behind,
}

impl TcpStream {
    /// Tries resolved addresses in order. Host names resolve on the blocking
    /// pool; numeric addresses resolve immediately.
    ///
    /// Returns the resolution error, the last connect error, or
    /// `InvalidInput` for an empty list.
    pub async fn connect(addr: impl ToSocketAddrs) -> io::Result<Self> {
        connect_tcp(addr, |addr| connect(addr.into(), tcp_pending))
            .await
            .map(Self::new)
    }

    /// Sets `TCP_NODELAY`.
    pub async fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        SockRef::from(&self.registration).set_tcp_nodelay(nodelay)
    }

    /// Returns `TCP_NODELAY`.
    pub async fn nodelay(&self) -> io::Result<bool> {
        SockRef::from(&self.registration).tcp_nodelay()
    }

    /// Sets the IP time to live.
    pub async fn set_ttl(&self, ttl: u32) -> io::Result<()> {
        SockRef::from(&self.registration).set_ttl_v4(ttl)
    }

    /// Returns the IP time to live.
    pub async fn ttl(&self) -> io::Result<u32> {
        SockRef::from(&self.registration).ttl_v4()
    }

    /// Sets `SO_LINGER`.
    pub async fn set_linger(&self, duration: Option<Duration>) -> io::Result<()> {
        SockRef::from(&self.registration).set_linger(duration)
    }

    /// Returns `SO_LINGER`.
    pub async fn linger(&self) -> io::Result<Option<Duration>> {
        SockRef::from(&self.registration).linger()
    }
}

/// A nonblocking Unix stream bound to the local kqueue.
#[derive(Debug)]
pub struct UnixStream {
    registration: Registration,
    behind: behind::Behind,
}

impl UnixStream {
    /// Connects to the listener at `path`.
    pub async fn connect(path: impl AsRef<Path>) -> io::Result<Self> {
        connect(pathname(path.as_ref())?, unix_pending)
            .await
            .map(Self::new)
    }

    /// Makes two connected, unnamed streams on the current runtime.
    pub fn pair() -> io::Result<(Self, Self)> {
        let handle = current()?;
        let (a, b) = StdUnixStream::pair()?;
        a.set_nonblocking(true)?;
        b.set_nonblocking(true)?;
        Ok((
            Self::new(handle.register_owned(a.into())?),
            Self::new(handle.register_owned(b.into())?),
        ))
    }
}

macro_rules! stream_endpoint {
    ($stream:ty, $addr:ty, $decode:ident) => {
        impl $stream {
            /// Returns the local address of the connection.
            pub async fn local_addr(&self) -> io::Result<$addr> {
                $decode(SockRef::from(&self.registration).local_addr()?)
            }

            /// Returns the peer's address.
            pub async fn peer_addr(&self) -> io::Result<$addr> {
                $decode(SockRef::from(&self.registration).peer_addr()?)
            }

            /// Returns and clears the pending socket error.
            pub async fn take_error(&self) -> io::Result<Option<io::Error>> {
                SockRef::from(&self.registration).take_error()
            }
        }
    };
}

stream_endpoint!(TcpStream, SocketAddr, inet);
stream_endpoint!(UnixStream, UnixAddr, unix_addr);
