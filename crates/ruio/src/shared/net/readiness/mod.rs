//! Nonblocking TCP, UDP and Unix sockets on the readiness engines. TCP takes
//! IP addresses or host names; Unix sockets use pathnames or connected pairs.
//! Operations use nonblocking system calls and wait on the socket's runtime.
//! One read-side and one write-side wait may be pending per socket;
//! competing waits in the same direction fail with `AlreadyExists`.
//! Receive streams can share a buffer pool without reserving buffers for
//! idle sockets.
#![cfg_attr(
    ruio_kqueue,
    doc = "
On a watch, watchOS keeps BSD sockets off the network, which its simulator
does not; see
[TN3135](https://developer.apple.com/documentation/technotes/tn3135-low-level-networking-on-watchos)."
)]

use std::ffi::{CStr, OsStr};
use std::future::poll_fn;
use std::io;
use std::mem::offset_of;
use std::net::{self, SocketAddr};
#[cfg(all(ruio_epoll, target_os = "android"))]
use std::os::android::net::SocketAddrExt;
use std::os::fd::{AsFd, AsRawFd, OwnedFd, RawFd};
#[cfg(all(ruio_epoll, target_os = "linux"))]
use std::os::linux::net::SocketAddrExt;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::SocketAddr as UnixAddr;
use std::path::Path;
use std::pin::Pin;
use std::slice;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use engine::{Interest, Readiness, Registration};
#[cfg(ruio_epoll)]
use ruio_epoll as engine;
#[cfg(ruio_kqueue)]
use ruio_kqueue as engine;
use socket2::{Domain, SockAddr, SockRef, Socket, Type};

use crate::io::current;
use crate::io::readiness_op::{MAX_BYTES, poll_retry};
use crate::io::readiness_portable::{initialized, interrupted, iov_batch, writable};

#[path = "../addr.rs"]
mod addr;
pub use addr::{ToSocketAddrs, lookup_host};
#[cfg_attr(ruio_epoll, path = "../../../epoll/net/backend.rs")]
#[cfg_attr(ruio_kqueue, path = "../../../kqueue/net/backend.rs")]
mod backend;
#[path = "../backlog.rs"]
mod backlog;
mod behind;
pub use behind::{Flush, WriteBehind};
mod datagram;
pub use datagram::{RecvFrom, SendTo};
#[cfg(ruio_kqueue)]
#[path = "../../../kqueue/net/dns.rs"]
mod dns;
#[path = "../eyeballs.rs"]
mod eyeballs;
use eyeballs::connect_tcp;
#[path = "../message.rs"]
mod message;
pub use message::*;
mod op;
mod poll;
pub use poll::{PollStream, StreamSocket};
pub mod portable;
mod recv;
pub use recv::{Datagram, RecvFromStream, RecvMsgStream, RecvStream};
#[cfg(ruio_kqueue)]
#[path = "../../../kqueue/net/shared.rs"]
mod shared;
mod stream;
pub use stream::*;
mod udp;
pub use udp::UdpSocket;
mod udp_batch;
pub use udp_batch::{SendBatch, SendMsgBatch, SendToBatch};
mod udp_message;
pub use udp_message::SendMsg;
mod unix_datagram;
pub use unix_datagram::UnixDatagram;
mod vectored;

fn socket(domain: Domain) -> io::Result<Socket> {
    backend::socket(domain, Type::STREAM)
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

fn unix_destination(addr: &UnixAddr) -> io::Result<SockAddr> {
    #[cfg(ruio_epoll)]
    {
        if let Some(name) = addr.as_abstract_name() {
            // Abstract names include a leading NUL on the wire and may
            // contain further NULs. The standard address already fits.
            let mut bytes = [0; size_of::<libc::sockaddr_un>()];
            bytes[1..=name.len()].copy_from_slice(name);
            return SockAddr::unix(Path::new(OsStr::from_bytes(&bytes[..=name.len()])));
        }
    }
    let path = addr.as_pathname().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "unnamed Unix socket address")
    })?;
    pathname(path)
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
    #[cfg(ruio_epoll)]
    if let Some(name) = bytes.strip_prefix(&[0]) {
        return UnixAddr::from_abstract_name(name);
    }
    let path = CStr::from_bytes_until_nul(bytes).map_or(bytes, CStr::to_bytes);
    UnixAddr::from_pathname(OsStr::from_bytes(path))
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn listening_socket(addr: &SockAddr) -> io::Result<Socket> {
    bind_socket(socket(addr.domain())?, addr)
}

fn bind_socket(socket: Socket, addr: &SockAddr) -> io::Result<Socket> {
    if !addr.is_unix() {
        socket.set_reuse_address(true)?;
    }
    socket.bind(addr)?;
    socket.listen(backlog::BACKLOG)?;
    Ok(socket)
}

fn listen(addr: SockAddr) -> io::Result<Registration> {
    current()?.register_owned(listening_socket(&addr)?.into())
}

fn first_bound<T>(
    addr: impl net::ToSocketAddrs,
    mut bind: impl FnMut(SocketAddr) -> io::Result<T>,
) -> io::Result<T> {
    let mut last = None;
    for addr in addr.to_socket_addrs()? {
        match bind(addr) {
            Ok(bound) => return Ok(bound),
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
    let accepted = poll_retry(cx, wait, listener, Interest::Readable, || {
        backend::accept(&SockRef::from(listener))
    });
    let (socket, peer) = ready!(accepted)?;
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

/// A nonblocking TCP listener bound to the current runtime.
#[derive(Debug)]
pub struct TcpListener {
    // Close the registered descriptor before releasing the share, which
    // may close the last descriptor and remove the registry entry.
    registration: Registration,
    #[cfg(ruio_kqueue)]
    _share: Option<shared::Share>,
}

impl TcpListener {
    /// Binds the first address that works in the current runtime. As with
    /// [`std::net::TcpListener::bind`], host names resolve on the calling
    /// thread. To resolve without blocking it, use [`lookup_host`] first.
    /// The listener asks for a backlog of 1024 connections, which the
    /// system may cap.
    ///
    /// Returns the last bind error, or `InvalidInput` for an empty list.
    pub fn bind(addr: impl net::ToSocketAddrs) -> io::Result<Self> {
        first_bound(addr, |addr| {
            Ok(Self {
                registration: listen(addr.into())?,
                #[cfg(ruio_kqueue)]
                _share: None,
            })
        })
    }

    #[cfg(ruio_kqueue)]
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
        first_bound(addr, |addr| {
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

impl AsRawFd for TcpListener {
    fn as_raw_fd(&self) -> RawFd {
        self.registration.as_fd().as_raw_fd()
    }
}

/// A pathname Unix listener bound to the current runtime.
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

impl AsRawFd for UnixListener {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_fd().as_raw_fd()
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
/// A nonblocking TCP stream bound to the current runtime.
#[derive(Debug)]
pub struct TcpStream {
    registration: Registration,
    behind: behind::Behind,
}

impl TcpStream {
    /// Connects to the first of `addr`'s addresses to accept, trying them
    /// as Happy Eyeballs does (RFC 8305): IPv6 and IPv4 take turns, and the
    /// next address is tried beside the others once the latest attempt has
    /// gone unanswered for 250 ms, or at once when it fails. Host names
    /// resolve as [`ToSocketAddrs`] describes, with no thread inside a
    /// runtime; numeric addresses resolve immediately.
    ///
    /// Returns the resolution error, the error of the last attempt to fail,
    /// or `InvalidInput` for an empty list.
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

    /// Takes the stream off its runtime for a task on `core` to
    /// [`receive`](SentTcpStream::receive). An admitted `write_behind` must
    /// finish first, so writes after the handoff cannot overtake it. The
    /// returned token owns the original socket; it does not schedule a task.
    ///
    /// Cancelling a pending handoff drops the stream, not its admitted write.
    ///
    /// # Errors
    ///
    /// Returns the original stream with the write-behind error, or an error
    /// if a pending write would need a different source runtime to drive it.
    /// A readiness wait that still owns the registration (for example, one
    /// that was forgotten) prevents the move with `ResourceBusy`.
    ///
    /// # Panics
    ///
    /// Outside [`Cores::run`](crate::Cores::run), or if the run has no core `core`.
    pub async fn send_to(self, core: usize) -> Result<SentTcpStream, (io::Error, Self)> {
        // A plain fd has no destination slot, but the requested core must exist.
        let _ = crate::handle_of(core);
        let flushed = match self.try_flush() {
            Some(result) => result,
            None if self.registration.is_current() => self.flush().await,
            None => Err(io::Error::other(
                "handoff must flush on the stream's runtime",
            )),
        };
        if let Err(err) = flushed {
            return Err((err, self));
        }

        match self.registration.try_into_owned_fd() {
            Ok(fd) => Ok(SentTcpStream(fd)),
            Err(registration) => Err((
                io::ErrorKind::ResourceBusy.into(),
                Self {
                    registration,
                    ..self
                },
            )),
        }
    }
}

/// A local TCP stream in transit between runtimes. This token is `Send`:
/// it owns the socket, not an engine handle or a pending operation. Dropping
/// it instead of receiving it closes the connection.
#[derive(Debug)]
#[must_use = "dropping the token closes the connection"]
pub struct SentTcpStream(OwnedFd);

impl SentTcpStream {
    /// Makes the socket a local stream of the current runtime. The
    /// socket is a plain descriptor, so this need not be the named core.
    /// Its addresses, options and unread data are unchanged.
    ///
    /// # Panics
    ///
    /// If there is no current runtime.
    #[track_caller]
    pub fn receive(self) -> TcpStream {
        let registration = current()
            .and_then(|handle| handle.register_owned(self.0))
            .expect("receiving a TCP stream requires a current runtime");
        TcpStream::new(registration)
    }
}

/// A nonblocking Unix stream bound to the current runtime.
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
        let (a, b) = backend::pair(Type::STREAM)?;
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
