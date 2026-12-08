//! TCP and Unix stream sockets that can move between threads. A transfer tries
//! its syscall on the polling thread; on `WouldBlock` it waits on that thread's
//! kqueue or, outside ruio, on the configured [foreign reactor](crate::io::Reactor).
//! Native waits follow the polling ruio runtime. A foreign registration stays
//! with the reactor that accepted the socket. No buffer is left with the kernel.
//! With neither reactor, immediate I/O works, but waiting returns
//! [`io::ErrorKind::Unsupported`].

use std::future::poll_fn;
use std::io::{self, IoSlice, Read as _};
use std::mem::MaybeUninit;
use std::net::{self, Shutdown, SocketAddr};
use std::ops::Deref;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::os::unix::net as unix;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker, ready};
use std::time::Duration;

use ruio_kqueue::{Handle, Interest, PortableReadiness};
use socket2::{SockAddr, Socket};

use super::{
    ToSocketAddrs, connect_tcp, finish_connect, inet, initialized, interrupted, listening_socket,
    pathname, socket, tcp_pending, unix_addr, unix_pending, vectored::Cursor, writable,
};
use crate::buf::{BufResult, IoBuf, IoBufMut, IoBufs};
use crate::io::foreign::{Foreign, level};
use crate::io::portable::Interest as ForeignInterest;
use crate::io::{AsyncRead, AsyncWrite};

fn foreign_interest(interest: Interest) -> (ForeignInterest, u32) {
    match interest {
        Interest::Readable => (ForeignInterest::READABLE, libc::POLLIN as u32),
        Interest::Writable => (ForeignInterest::WRITABLE, libc::POLLOUT as u32),
    }
}

#[derive(Debug, Default)]
struct Wait {
    native: PortableReadiness,
    foreign: Option<Arc<Waker>>,
}

impl Wait {
    fn resume_native(
        &mut self,
        cx: &mut Context<'_>,
        fd: BorrowedFd<'_>,
        interest: Interest,
    ) -> Poll<io::Result<()>> {
        if self.native.is_waiting() {
            if Handle::current().is_some() {
                return self.native.poll_ready(cx, fd, interest);
            }
            // Disarm the old kqueue even if its runtime is not turning.
            self.native = PortableReadiness::new();
        }
        Poll::Ready(Ok(()))
    }

    // One independent subscription per pending operation, even when two
    // are polled by the same task. Only the operation keeps the task alive.
    fn subscribe(&mut self, waker: &Waker) -> Weak<Waker> {
        let owner = match &mut self.foreign {
            Some(old) if old.will_wake(waker) => old,
            slot => slot.insert(Arc::new(waker.clone())),
        };
        Arc::downgrade(owner)
    }
}

#[derive(Debug)]
struct PortableSocket {
    // Deregister while the descriptor is still open and nonblocking.
    foreign: Foreign,
    socket: Socket,
}

impl PortableSocket {
    fn new(socket: Socket) -> Self {
        Self {
            foreign: Foreign::new(),
            socket,
        }
    }

    fn into_socket(self) -> Socket {
        let Self { foreign, socket } = self;
        drop(foreign);
        socket
    }

    fn poll_call<T>(
        &self,
        cx: &mut Context<'_>,
        wait: &mut Wait,
        interest: Interest,
        len: impl Fn() -> usize,
        mut syscall: impl FnMut() -> io::Result<T>,
        moved: impl Fn(&T) -> usize,
    ) -> Poll<io::Result<T>> {
        let fd = self.as_fd();
        ready!(wait.resume_native(cx, fd, interest))?;
        if wait.foreign.is_some() && Handle::current().is_some() {
            wait.foreign = None;
        }
        let budget = ready!(crate::coop::poll_proceed(cx));
        let mut retry = wait.foreign.is_some();
        loop {
            if !retry {
                match interrupted(&mut syscall) {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    result => {
                        budget.made_progress();
                        return Poll::Ready(result);
                    }
                }
            }
            if let Some(registered) = self.foreign.here(fd)
                && let Some(result) = registered.poll_call(
                    || wait.subscribe(cx.waker()),
                    foreign_interest(interest).0,
                    len(),
                    || interrupted(&mut syscall),
                    &moved,
                )
            {
                if result.is_ready() {
                    wait.foreign = None;
                    budget.made_progress();
                }
                return result;
            }
            if retry {
                // The foreign wait cannot follow this poll. Try the syscall
                // before arming a native wait or returning Unsupported.
                wait.foreign = None;
                retry = false;
                continue;
            }
            ready!(wait.native.poll_ready(cx, fd, interest))?;
        }
    }

    fn poll_transfer(
        &self,
        cx: &mut Context<'_>,
        wait: &mut Wait,
        interest: Interest,
        len: impl Fn() -> usize,
        syscall: impl FnMut() -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        self.poll_call(cx, wait, interest, len, syscall, |n| *n)
    }

    async fn readiness(&self, interest: Interest) -> io::Result<()> {
        let mut wait = Wait::default();
        poll_fn(|cx| {
            let fd = self.as_fd();
            if Handle::current().is_some() {
                wait.foreign = None;
                return wait.native.poll_ready(cx, fd, interest);
            }
            wait.native = PortableReadiness::new();
            let (interest, events) = foreign_interest(interest);
            if let Some(registered) = self.foreign.here(fd)
                && let Some(result) = registered.poll_call(
                    || wait.subscribe(cx.waker()),
                    interest,
                    0,
                    || level(&fd, events),
                    |_| 0,
                )
            {
                return result.map_ok(|_| ());
            }
            Poll::Ready(Err(io::ErrorKind::Unsupported.into()))
        })
        .await
    }
}

impl Deref for PortableSocket {
    type Target = Socket;

    fn deref(&self) -> &Socket {
        &self.socket
    }
}

fn poll_recv(
    stream: &PortableSocket,
    cx: &mut Context<'_>,
    wait: &mut Wait,
    buf: &mut [MaybeUninit<u8>],
) -> Poll<io::Result<usize>> {
    if buf.is_empty() {
        *wait = Wait::default();
        return Poll::Ready(Ok(0));
    }
    let len = buf.len();
    stream.poll_transfer(cx, wait, Interest::Readable, || len, || stream.recv(buf))
}

fn send(stream: &Socket, buf: &[u8]) -> io::Result<usize> {
    stream.send_with_flags(buf, libc::MSG_NOSIGNAL)
}

fn poll_send(
    stream: &PortableSocket,
    cx: &mut Context<'_>,
    wait: &mut Wait,
    buf: &[u8],
) -> Poll<io::Result<usize>> {
    if buf.is_empty() {
        *wait = Wait::default();
        return Poll::Ready(Ok(0));
    }
    stream.poll_transfer(
        cx,
        wait,
        Interest::Writable,
        || buf.len(),
        || send(stream, buf),
    )
}

fn send_vectored(stream: &Socket, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
    if bufs.is_empty() {
        return Ok(0);
    }
    stream.send_vectored_with_flags(bufs, libc::MSG_NOSIGNAL)
}

impl TcpStream {
    /// Tries resolved addresses in order. Host names resolve on the blocking pool.
    pub async fn connect(addr: impl ToSocketAddrs) -> io::Result<Self> {
        connect_tcp(addr, |addr| connect_socket(addr.into(), tcp_pending))
            .await
            .map(Self::new)
    }

    /// Sets `TCP_NODELAY`.
    pub fn set_nodelay(&self, on: bool) -> io::Result<()> {
        self.socket.set_tcp_nodelay(on)
    }
    /// Returns `TCP_NODELAY`.
    pub fn nodelay(&self) -> io::Result<bool> {
        self.socket.tcp_nodelay()
    }
    /// Sets the IP time to live.
    pub fn set_ttl(&self, ttl: u32) -> io::Result<()> {
        self.socket.set_ttl_v4(ttl)
    }
    /// Returns the IP time to live.
    pub fn ttl(&self) -> io::Result<u32> {
        self.socket.ttl_v4()
    }
    /// Sets `SO_LINGER`.
    pub fn set_linger(&self, duration: Option<Duration>) -> io::Result<()> {
        self.socket.set_linger(duration)
    }
    /// Returns `SO_LINGER`.
    pub fn linger(&self) -> io::Result<Option<Duration>> {
        self.socket.linger()
    }
}

async fn connect_socket(
    addr: SockAddr,
    pending: impl Fn(&io::Error) -> bool,
) -> io::Result<PortableSocket> {
    let stream = PortableSocket::new(socket(addr.domain())?);
    finish_connect(
        &stream,
        &addr,
        pending,
        stream.readiness(Interest::Writable),
    )
    .await?;
    Ok(stream)
}

fn named(addr: &unix::SocketAddr) -> io::Result<&Path> {
    addr.as_pathname()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "unnamed Unix socket address"))
}

impl UnixStream {
    /// Connects a nonblocking stream to the socket bound at `path`.
    pub async fn connect(path: impl AsRef<Path>) -> io::Result<Self> {
        connect_socket(pathname(path.as_ref())?, unix_pending)
            .await
            .map(Self::new)
    }

    /// Connects to a pathname address. An unnamed address is not a destination.
    pub async fn connect_addr(addr: &unix::SocketAddr) -> io::Result<Self> {
        Self::connect(named(addr)?).await
    }

    /// Creates two connected, unnamed streams without entering a runtime.
    pub fn pair() -> io::Result<(Self, Self)> {
        let (a, b) = unix::UnixStream::pair()?;
        Ok((Self::from_std(a)?, Self::from_std(b)?))
    }
}

// The two address families have distinct public types but identical byte I/O.
macro_rules! stream {
    ($doc:literal, $ty:ident, $std:ty, $addr:ty, $decode:ident) => {
        #[doc = $doc]
        #[derive(Debug)]
        pub struct $ty {
            read: Wait,
            write: Wait,
            // Drop retained waits before closing the socket.
            socket: PortableSocket,
        }

        impl $ty {
            fn new(socket: PortableSocket) -> Self {
                Self {
                    socket,
                    read: Wait::default(),
                    write: Wait::default(),
                }
            }

            /// Returns the peer's address.
            pub fn peer_addr(&self) -> io::Result<$addr> {
                $decode(self.socket.peer_addr()?)
            }

            /// Shuts down the selected half or halves of the connection.
            pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
                self.socket.shutdown(how)
            }
            /// Takes the pending socket error.
            pub fn take_error(&self) -> io::Result<Option<io::Error>> {
                self.socket.take_error()
            }

            /// Reads once without waiting.
            pub fn try_read(&self, dst: &mut [u8]) -> io::Result<usize> {
                interrupted(|| (&*self.socket).read(dst))
            }
            /// Writes once without waiting.
            pub fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
                interrupted(|| send(&self.socket, buf))
            }
            /// Writes from several slices without waiting.
            pub fn try_write_vectored(&self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
                let bufs = super::iov_batch(bufs);
                interrupted(|| send_vectored(&self.socket, bufs))
            }
            /// Waits until a read is worth retrying, including at EOF.
            pub async fn readable(&self) -> io::Result<()> {
                self.socket.readiness(Interest::Readable).await
            }
            /// Waits until a write is worth retrying.
            pub async fn writable(&self) -> io::Result<()> {
                self.socket.readiness(Interest::Writable).await
            }

            /// Reads directly into `dst`, initializing the returned prefix.
            pub fn poll_read(
                &mut self,
                cx: &mut Context<'_>,
                dst: &mut [MaybeUninit<u8>],
            ) -> Poll<io::Result<usize>> {
                poll_recv(&self.socket, cx, &mut self.read, dst)
            }
            /// Sends directly from `buf`; `Pending` retains none of its bytes.
            pub fn poll_write(
                &mut self,
                cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                poll_send(&self.socket, cx, &mut self.write, buf)
            }
            /// Sends as many bytes from `bufs`, in order, as the socket accepts.
            pub fn poll_write_vectored(
                &mut self,
                cx: &mut Context<'_>,
                bufs: &[IoSlice<'_>],
            ) -> Poll<io::Result<usize>> {
                let bufs = super::iov_batch(bufs);
                if bufs.is_empty() {
                    self.write = Wait::default();
                    return Poll::Ready(Ok(0));
                }
                self.socket.poll_transfer(
                    cx,
                    &mut self.write,
                    Interest::Writable,
                    || {
                        bufs.iter()
                            .fold(0usize, |len, buf| len.saturating_add(buf.len()))
                    },
                    || send_vectored(&self.socket, bufs),
                )
            }

            /// Reads into the owned buffer and returns it, even on error.
            pub fn read<B: IoBufMut>(&self, buf: B) -> PortableRead<'_, B> {
                PortableRead(Operation::new(&self.socket, buf))
            }
            /// Reads from the start of `buf` until full, or returns `UnexpectedEof`.
            pub fn read_exact<B: IoBufMut>(&self, buf: B) -> PortableReadExact<'_, B> {
                PortableReadExact {
                    op: Operation::new(&self.socket, buf),
                    done: 0,
                }
            }
            /// Sends the initialized prefix of `buf`, possibly with a short write.
            pub fn write<B: IoBuf>(&self, buf: B) -> PortableWrite<'_, B> {
                PortableWrite(Operation::new(&self.socket, buf))
            }
            /// Writes the whole initialized buffer, returning it on success or error.
            pub fn write_all<B: IoBuf>(&self, buf: B) -> PortableWriteAll<'_, B> {
                PortableWriteAll {
                    op: Operation::new(&self.socket, buf),
                    done: 0,
                }
            }

            /// Sends all initialized bytes of a sequence of buffers, in order.
            pub fn write_all_vectored<V: IoBufs>(
                &self,
                bufs: V,
            ) -> PortableWriteAllVectored<'_, V> {
                PortableWriteAllVectored {
                    op: Operation::new(&self.socket, bufs),
                    cursor: Cursor::default(),
                }
            }
        }

        impl AsyncRead for $ty {
            type Read<'a, B: IoBufMut> = PortableRead<'a, B>;
            fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
                self.read(buf)
            }
        }

        impl AsyncWrite for $ty {
            type Write<'a, B: IoBuf> = PortableWrite<'a, B>;
            fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
                self.write(buf)
            }
        }
        socket_impls!($ty, $std, $addr, $decode, read, write);
    };
}

impl TcpListener {
    /// Binds a standard TCP address. Host names resolve on the calling thread.
    pub fn bind(addr: impl net::ToSocketAddrs) -> io::Result<Self> {
        Self::from_std(net::TcpListener::bind(addr)?)
    }
}

impl UnixListener {
    /// Binds a new socket at `path`. Does not replace an existing entry or
    /// unlink the pathname when dropped.
    pub fn bind(path: impl AsRef<Path>) -> io::Result<Self> {
        let socket = listening_socket(&pathname(path.as_ref())?)?;
        Ok(Self::new(PortableSocket::new(socket)))
    }

    /// Binds a pathname address. Unnamed addresses cannot be bound.
    pub fn bind_addr(addr: &unix::SocketAddr) -> io::Result<Self> {
        Self::bind(named(addr)?)
    }
}

macro_rules! listener {
    ($doc:literal, $ty:ident, $std:ty, $stream:ident, $addr:ty, $decode:ident) => {
        #[doc = $doc]
        #[derive(Debug)]
        pub struct $ty {
            wait: Wait,
            socket: PortableSocket,
        }
        impl $ty {
            fn new(socket: PortableSocket) -> Self {
                Self {
                    socket,
                    wait: Wait::default(),
                }
            }

            /// Accepts one connection and the peer address.
            pub async fn accept(&self) -> io::Result<($stream, $addr)> {
                let mut wait = Wait::default();
                poll_fn(|cx| Self::poll_one(&self.socket, cx, &mut wait)).await
            }
            /// Accepts one connection, keeping the pending wait in the listener.
            pub fn poll_accept(
                &mut self,
                cx: &mut Context<'_>,
            ) -> Poll<io::Result<($stream, $addr)>> {
                Self::poll_one(&self.socket, cx, &mut self.wait)
            }

            fn poll_one(
                socket: &PortableSocket,
                cx: &mut Context<'_>,
                wait: &mut Wait,
            ) -> Poll<io::Result<($stream, $addr)>> {
                let (socket, peer) = ready!(poll_accept(socket, cx, wait))?;
                Poll::Ready(Ok((
                    $stream::new(PortableSocket::new(socket)),
                    $decode(peer)?,
                )))
            }
        }
        socket_impls!($ty, $std, $addr, $decode, wait);
    };
}

fn poll_accept(
    listener: &PortableSocket,
    cx: &mut Context<'_>,
    wait: &mut Wait,
) -> Poll<io::Result<(Socket, SockAddr)>> {
    let (stream, peer) = ready!(listener.poll_call(
        cx,
        wait,
        Interest::Readable,
        || 0,
        || loop {
            match listener.accept() {
                Err(e) if e.kind() == io::ErrorKind::ConnectionAborted => continue,
                result => return result,
            }
        },
        |_| 0,
    ))?;
    stream.set_nonblocking(true)?;
    Poll::Ready(Ok((stream, peer)))
}

macro_rules! socket_impls {
    ($ty:ident, $std:ty, $addr:ty, $decode:ident, $($wait:ident),+) => {
        impl $ty {
            /// Imports the standard socket without duplicating it, setting it nonblocking.
            pub fn from_std(socket: $std) -> io::Result<Self> {
                socket.set_nonblocking(true)?;
                Ok(Self::new(PortableSocket::new(OwnedFd::from(socket).into())))
            }

            /// Returns the standard socket, restoring blocking mode.
            pub fn into_std(self) -> $std {
                let Self { socket, $($wait),+ } = self;
                drop(($($wait,)+));
                let socket = socket.into_socket();
                let _ = socket.set_nonblocking(false);
                OwnedFd::from(socket).into()
            }

            /// Returns the address the socket is bound to.
            pub fn local_addr(&self) -> io::Result<$addr> {
                $decode(self.socket.local_addr()?)
            }
        }

        impl AsFd for $ty {
            fn as_fd(&self) -> BorrowedFd<'_> {
                self.socket.as_fd()
            }
        }
        impl AsRawFd for $ty {
            fn as_raw_fd(&self) -> RawFd {
                self.socket.as_raw_fd()
            }
        }
        impl TryFrom<$std> for $ty {
            type Error = io::Error;
            fn try_from(socket: $std) -> io::Result<Self> {
                Self::from_std(socket)
            }
        }
    };
}
stream!(
    "A nonblocking TCP connection not tied to the runtime that created it.",
    TcpStream,
    net::TcpStream,
    SocketAddr,
    inet
);
stream!(
    "A nonblocking Unix stream that can be polled on any ruio runtime.",
    UnixStream,
    unix::UnixStream,
    unix::SocketAddr,
    unix_addr
);
listener!(
    "A TCP listener that can accept on any ruio runtime.",
    TcpListener,
    net::TcpListener,
    TcpStream,
    SocketAddr,
    inet
);
listener!(
    "A pathname Unix listener that can accept on any ruio runtime.",
    UnixListener,
    unix::UnixListener,
    UnixStream,
    unix::SocketAddr,
    unix_addr
);

#[derive(Debug)]
struct Operation<'a, B> {
    socket: &'a PortableSocket,
    wait: Wait,
    buf: Option<B>,
}

impl<'a, B> Operation<'a, B> {
    fn new(socket: &'a PortableSocket, buf: B) -> Self {
        Self {
            socket,
            wait: Wait::default(),
            buf: Some(buf),
        }
    }

    fn finish<T>(&mut self, result: io::Result<T>) -> Poll<BufResult<T, B>> {
        Poll::Ready((result, self.buf.take().expect("polled after completion")))
    }
}

impl<B: IoBufMut> Operation<'_, B> {
    fn read_at(&mut self, cx: &mut Context<'_>, offset: usize) -> Poll<io::Result<usize>> {
        let buf = self.buf.as_mut().expect("polled after completion");
        let n = ready!(poll_recv(
            self.socket,
            cx,
            &mut self.wait,
            &mut writable(buf)[offset..]
        ))?;
        // SAFETY: the earlier reads initialized [0, offset), and this read
        // initialized the following n bytes.
        unsafe { buf.set_init(offset + n) };
        Poll::Ready(Ok(n))
    }
}

impl<B: IoBuf> Operation<'_, B> {
    fn write_from(&mut self, cx: &mut Context<'_>, offset: usize) -> Poll<io::Result<usize>> {
        let buf = self.buf.as_ref().expect("polled after completion");
        poll_send(self.socket, cx, &mut self.wait, &initialized(buf)[offset..])
    }
}

// Neither the syscall nor the readiness wait pins the buffer.
impl<B> Unpin for Operation<'_, B> {}

/// A single owned-buffer read on a portable stream.
#[derive(Debug)]
#[must_use = "a read does nothing until polled"]
pub struct PortableRead<'a, B>(Operation<'a, B>);

impl<B: IoBufMut> Future for PortableRead<'_, B> {
    type Output = BufResult<usize, B>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let op = &mut self.get_mut().0;
        let result = ready!(op.read_at(cx, 0));
        op.finish(result)
    }
}

/// A single owned-buffer write on a portable stream.
#[derive(Debug)]
#[must_use = "a write does nothing until polled"]
pub struct PortableWrite<'a, B>(Operation<'a, B>);

impl<B: IoBuf> Future for PortableWrite<'_, B> {
    type Output = BufResult<usize, B>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let op = &mut self.get_mut().0;
        let result = ready!(op.write_from(cx, 0));
        op.finish(result)
    }
}

/// A read that fills a portable stream's caller-owned buffer.
#[derive(Debug)]
#[must_use = "a read does nothing until polled"]
pub struct PortableReadExact<'a, B> {
    op: Operation<'a, B>,
    done: usize,
}

impl<B: IoBufMut> Future for PortableReadExact<'_, B> {
    type Output = BufResult<(), B>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let len = this
            .op
            .buf
            .as_ref()
            .expect("polled after completion")
            .bytes_total();
        while this.done < len {
            match ready!(this.op.read_at(cx, this.done)) {
                Ok(0) => return this.op.finish(Err(io::ErrorKind::UnexpectedEof.into())),
                Ok(n) => this.done += n,
                Err(e) => return this.op.finish(Err(e)),
            }
        }
        this.op.finish(Ok(()))
    }
}

/// A write of every initialized byte of the caller's buffer.
#[derive(Debug)]
#[must_use = "a write does nothing until polled"]
pub struct PortableWriteAll<'a, B> {
    op: Operation<'a, B>,
    done: usize,
}

impl<B: IoBuf> Future for PortableWriteAll<'_, B> {
    type Output = BufResult<(), B>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let len = this
            .op
            .buf
            .as_ref()
            .expect("polled after completion")
            .bytes_init();
        while this.done < len {
            match ready!(this.op.write_from(cx, this.done)) {
                Ok(0) => return this.op.finish(Err(io::ErrorKind::WriteZero.into())),
                Ok(n) => this.done += n,
                Err(e) => return this.op.finish(Err(e)),
            }
        }
        this.op.finish(Ok(()))
    }
}

/// A write of all the caller's buffers. Only the fragment index and offset
/// survive a short write; each `sendmsg` borrows a batch on the poll stack.
#[derive(Debug)]
#[must_use = "a write does nothing until polled"]
pub struct PortableWriteAllVectored<'a, V> {
    op: Operation<'a, V>,
    cursor: Cursor,
}

impl<V: IoBufs> Future for PortableWriteAllVectored<'_, V> {
    type Output = BufResult<(), V>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let bufs = this.op.buf.as_ref().expect("polled after completion");
        let socket = this.op.socket;
        // A spurious poll of an armed kqueue wait needs no iovecs.
        if let Err(e) = ready!(
            this.op
                .wait
                .resume_native(cx, socket.as_fd(), Interest::Writable)
        ) {
            return this.op.finish(Err(e));
        }
        loop {
            let batch = this.cursor.batch(bufs);
            let sent = ready!(socket.poll_transfer(
                cx,
                &mut this.op.wait,
                Interest::Writable,
                || batch.offered,
                || batch.send(socket),
            ));
            match sent.and_then(|n| this.cursor.advance(bufs, &batch, n)) {
                Ok(true) => return this.op.finish(Ok(())),
                Ok(false) => continue,
                Err(e) => return this.op.finish(Err(e)),
            }
        }
    }
}
