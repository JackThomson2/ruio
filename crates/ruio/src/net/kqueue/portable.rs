//! TCP sockets that can move between threads. A transfer tries its syscall
//! on the polling thread; on `WouldBlock` it waits on that thread's kqueue.
//! Repolling a pending operation on another runtime transfers its wait. No
//! buffer is left with the kernel and no foreign reactor is installed: on a
//! thread without a ruio runtime immediate I/O works, but waiting returns
//! [`io::ErrorKind::Unsupported`].

use std::future::poll_fn;
use std::io::{self, IoSlice, Read as _};
use std::mem::MaybeUninit;
use std::net::{self, Shutdown, SocketAddr};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ruio_kqueue::{Interest, PortableReadiness};
use socket2::{Domain, SockRef};

use super::{
    ToSocketAddrs, addr::resolve, finish_connect, initialized, socket, tcp_pending, writable,
};
use crate::buf::{BufResult, IoBuf, IoBufMut, IoBufs};
use crate::io::{AsyncRead, AsyncWrite};

fn interrupted<T>(mut syscall: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match syscall() {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            other => return other,
        }
    }
}

fn poll_io<T>(
    cx: &mut Context<'_>,
    wait: &mut PortableReadiness,
    fd: BorrowedFd<'_>,
    interest: Interest,
    mut syscall: impl FnMut() -> io::Result<T>,
) -> Poll<io::Result<T>> {
    if wait.is_waiting() {
        ready!(wait.poll_ready(cx, fd, interest))?;
    }
    loop {
        let budget = ready!(crate::coop::poll_proceed(cx));
        match interrupted(&mut syscall) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                ready!(wait.poll_ready(cx, fd, interest))?;
            }
            result => {
                budget.made_progress();
                return Poll::Ready(result);
            }
        }
    }
}

async fn readiness(fd: BorrowedFd<'_>, interest: Interest) -> io::Result<()> {
    let mut wait = PortableReadiness::new();
    poll_fn(|cx| wait.poll_ready(cx, fd, interest)).await
}

fn poll_recv(
    stream: &net::TcpStream,
    cx: &mut Context<'_>,
    wait: &mut PortableReadiness,
    buf: &mut [MaybeUninit<u8>],
) -> Poll<io::Result<usize>> {
    if buf.is_empty() {
        return Poll::Ready(Ok(0));
    }
    poll_io(cx, wait, stream.as_fd(), Interest::Readable, || {
        SockRef::from(stream).recv(buf)
    })
}

fn send(stream: &net::TcpStream, buf: &[u8]) -> io::Result<usize> {
    SockRef::from(stream).send_with_flags(buf, libc::MSG_NOSIGNAL)
}

fn poll_send(
    stream: &net::TcpStream,
    cx: &mut Context<'_>,
    wait: &mut PortableReadiness,
    buf: &[u8],
) -> Poll<io::Result<usize>> {
    if buf.is_empty() {
        return Poll::Ready(Ok(0));
    }
    poll_io(cx, wait, stream.as_fd(), Interest::Writable, || {
        send(stream, buf)
    })
}

fn send_vectored(stream: &net::TcpStream, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
    if bufs.is_empty() {
        return Ok(0);
    }
    SockRef::from(stream).send_vectored_with_flags(bufs, libc::MSG_NOSIGNAL)
}

/// A nonblocking TCP connection not tied to the runtime that created it.
#[derive(Debug)]
pub struct TcpStream {
    socket: net::TcpStream,
    read: PortableReadiness,
    write: PortableReadiness,
}

impl TcpStream {
    fn new(socket: net::TcpStream) -> Self {
        Self {
            socket,
            read: PortableReadiness::new(),
            write: PortableReadiness::new(),
        }
    }

    /// Tries resolved addresses in order. Host names resolve on the blocking pool.
    pub async fn connect(addr: impl ToSocketAddrs) -> io::Result<Self> {
        let mut last = None;
        for addr in resolve(&addr).await? {
            match Self::connect_to(addr).await {
                Ok(stream) => return Ok(stream),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no peer address")))
    }

    async fn connect_to(addr: SocketAddr) -> io::Result<Self> {
        let socket = socket(Domain::for_address(addr))?;
        finish_connect(
            &socket,
            &addr.into(),
            tcp_pending,
            readiness(socket.as_fd(), Interest::Writable),
        )
        .await?;
        Ok(Self::new(socket.into()))
    }

    /// Takes ownership of a standard stream, making it nonblocking.
    pub fn from_std(socket: net::TcpStream) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        Ok(Self::new(socket))
    }

    /// Returns the standard stream, restoring blocking mode.
    pub fn into_std(self) -> net::TcpStream {
        let _ = self.socket.set_nonblocking(false);
        self.socket
    }

    /// Returns the stream's local address.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }
    /// Returns the peer's address.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.socket.peer_addr()
    }
    /// Sets `TCP_NODELAY`.
    pub fn set_nodelay(&self, on: bool) -> io::Result<()> {
        self.socket.set_nodelay(on)
    }
    /// Returns `TCP_NODELAY`.
    pub fn nodelay(&self) -> io::Result<bool> {
        self.socket.nodelay()
    }
    /// Sets the IP time to live.
    pub fn set_ttl(&self, ttl: u32) -> io::Result<()> {
        self.socket.set_ttl(ttl)
    }
    /// Returns the IP time to live.
    pub fn ttl(&self) -> io::Result<u32> {
        self.socket.ttl()
    }
    /// Sets `SO_LINGER`.
    pub fn set_linger(&self, duration: Option<Duration>) -> io::Result<()> {
        SockRef::from(&self.socket).set_linger(duration)
    }
    /// Returns `SO_LINGER`.
    pub fn linger(&self) -> io::Result<Option<Duration>> {
        SockRef::from(&self.socket).linger()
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
        interrupted(|| (&self.socket).read(dst))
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
        readiness(self.as_fd(), Interest::Readable).await
    }
    /// Waits until a write is worth retrying.
    pub async fn writable(&self) -> io::Result<()> {
        readiness(self.as_fd(), Interest::Writable).await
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
    pub fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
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
            return Poll::Ready(Ok(0));
        }
        poll_io(
            cx,
            &mut self.write,
            self.socket.as_fd(),
            Interest::Writable,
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
    pub fn write_all_vectored<V: IoBufs>(&self, bufs: V) -> PortableWriteAllVectored<'_, V> {
        PortableWriteAllVectored {
            op: Operation::new(&self.socket, bufs),
            index: 0,
            offset: 0,
        }
    }
}

/// A listener that can accept on any ruio runtime.
#[derive(Debug)]
pub struct TcpListener {
    socket: net::TcpListener,
    wait: PortableReadiness,
}

impl TcpListener {
    /// Binds a standard TCP address. Host names resolve on the calling thread.
    pub fn bind(addr: impl net::ToSocketAddrs) -> io::Result<Self> {
        Self::from_std(net::TcpListener::bind(addr)?)
    }
    /// Takes ownership of a standard listener, making it nonblocking.
    pub fn from_std(socket: net::TcpListener) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket,
            wait: PortableReadiness::new(),
        })
    }
    /// Returns the standard listener, restoring blocking mode.
    pub fn into_std(self) -> net::TcpListener {
        let _ = self.socket.set_nonblocking(false);
        self.socket
    }
    /// Returns the address the listener is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }
    /// Accepts one connection and the peer address.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let mut wait = PortableReadiness::new();
        poll_fn(|cx| poll_accept(&self.socket, cx, &mut wait)).await
    }
    /// Accepts one connection, keeping the pending wait in the listener.
    pub fn poll_accept(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<(TcpStream, SocketAddr)>> {
        poll_accept(&self.socket, cx, &mut self.wait)
    }
}

fn poll_accept(
    listener: &net::TcpListener,
    cx: &mut Context<'_>,
    wait: &mut PortableReadiness,
) -> Poll<io::Result<(TcpStream, SocketAddr)>> {
    let (stream, peer) = ready!(poll_io(
        cx,
        wait,
        listener.as_fd(),
        Interest::Readable,
        || loop {
            match listener.accept() {
                Err(e) if e.kind() == io::ErrorKind::ConnectionAborted => continue,
                result => return result,
            }
        }
    ))?;
    Poll::Ready(Ok((TcpStream::from_std(stream)?, peer)))
}

macro_rules! socket_impls {
    ($ty:ident) => {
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
        impl TryFrom<net::$ty> for $ty {
            type Error = io::Error;
            fn try_from(socket: net::$ty) -> io::Result<Self> {
                Self::from_std(socket)
            }
        }
    };
}
socket_impls!(TcpStream);
socket_impls!(TcpListener);

#[derive(Debug)]
struct Operation<'a, B> {
    socket: &'a net::TcpStream,
    wait: PortableReadiness,
    buf: Option<B>,
}

impl<'a, B> Operation<'a, B> {
    fn new(socket: &'a net::TcpStream, buf: B) -> Self {
        Self {
            socket,
            wait: PortableReadiness::new(),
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

impl AsyncRead for TcpStream {
    type Read<'a, B: IoBufMut> = PortableRead<'a, B>;
    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        self.read(buf)
    }
}

impl AsyncWrite for TcpStream {
    type Write<'a, B: IoBuf> = PortableWrite<'a, B>;
    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        self.write(buf)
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
    index: usize,
    offset: usize,
}

impl<V: IoBufs> Future for PortableWriteAllVectored<'_, V> {
    type Output = BufResult<(), V>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let bufs = this.op.buf.as_ref().expect("polled after completion");
        while this.index < bufs.buf_count() {
            let mut slices = [IoSlice::new(&[]); 64];
            let mut count = 0;
            let mut end = this.index;
            let mut offered = 0usize;
            while end < bufs.buf_count() && count < slices.len() {
                let (ptr, len) = bufs.buf(end);
                let skip = if end == this.index { this.offset } else { 0 };
                if skip < len {
                    // SAFETY: IoBufs guarantees len initialized, stable bytes.
                    let bytes = unsafe { std::slice::from_raw_parts(ptr, len) };
                    slices[count] = IoSlice::new(&bytes[skip..]);
                    count += 1;
                    offered = offered.saturating_add(len - skip);
                }
                end += 1;
            }
            if count == 0 {
                break;
            }
            let socket = this.op.socket;
            let n = match ready!(poll_io(
                cx,
                &mut this.op.wait,
                socket.as_fd(),
                Interest::Writable,
                || send_vectored(socket, &slices[..count])
            )) {
                Ok(0) => return this.op.finish(Err(io::ErrorKind::WriteZero.into())),
                Ok(n) => n,
                Err(e) => return this.op.finish(Err(e)),
            };
            if n == offered {
                this.index = end;
                this.offset = 0;
            } else {
                let mut left = n;
                while left != 0 {
                    let rest = bufs.buf(this.index).1 - this.offset;
                    if left < rest {
                        this.offset += left;
                        break;
                    }
                    left -= rest;
                    this.index += 1;
                    this.offset = 0;
                }
            }
        }
        this.op.finish(Ok(()))
    }
}
