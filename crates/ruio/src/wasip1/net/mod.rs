//! Preopened TCP sockets on WASI Preview 1.
//!
//! Standard WASI Preview 1 has no `socket()`, `bind()`, `connect()`, or DNS
//! lookup syscalls: listeners and connected sockets are passed into the module
//! as preopened descriptors (for example via `wasmtime -S tcplisten=...`) and
//! adopted with [`TcpListener::from_raw_fd`] or [`TcpStream::from_raw_fd`].

use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::net::Shutdown;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use ruio_buf::pool::Claim;
use ruio_wasip1::{Handle, Interest, Readiness, sys};

use crate::buf::{BufBundle, BufPool, BufResult, IoBuf, IoBufMut};
use crate::io::{AsyncRead, AsyncWrite, current};

/// A preopened WASI Preview 1 listening TCP socket.
#[derive(Debug)]
pub struct TcpListener {
    fd: OwnedFd,
    handle: Handle,
}

impl TcpListener {
    /// Adopts a preopened WASI listening socket descriptor and enables
    /// nonblocking mode on the current runtime.
    ///
    /// # Safety
    ///
    /// `fd` must be a valid, open WASI listening socket descriptor owned solely
    /// by the caller.
    pub unsafe fn from_raw_fd(fd: RawFd) -> io::Result<Self> {
        // SAFETY: caller guarantees exclusive ownership of a valid descriptor.
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        Self::from_owned_fd(owned)
    }

    /// Adopts an owned WASI listening socket descriptor on the current runtime.
    pub fn from_owned_fd(fd: OwnedFd) -> io::Result<Self> {
        let handle = current()?;
        sys::set_nonblocking(fd.as_raw_fd() as u32, true)?;
        Ok(Self { fd, handle })
    }

    /// Accepts one incoming TCP connection.
    pub fn accept(&self) -> Accept<'_> {
        Accept {
            listener: self,
            wait: None,
        }
    }

    /// Yields accepted connections as an async stream.
    pub fn incoming(&self) -> Incoming<'_> {
        Incoming {
            listener: self,
            wait: None,
        }
    }
}

impl AsFd for TcpListener {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl AsRawFd for TcpListener {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

fn poll_accept(
    listener: &TcpListener,
    wait: &mut Option<Readiness>,
    cx: &mut Context<'_>,
) -> Poll<io::Result<TcpStream>> {
    let raw = listener.fd.as_raw_fd() as u32;
    loop {
        if let Some(w) = wait {
            ready!(Pin::new(w).poll(cx))?;
            *wait = None;
        }
        match sys::raw_sock_accept(raw) {
            Ok(conn_fd) => {
                // SAFETY: `sock_accept` returned a newly opened owned descriptor.
                let owned = unsafe { OwnedFd::from_raw_fd(conn_fd as RawFd) };
                return Poll::Ready(Ok(TcpStream {
                    fd: owned,
                    handle: listener.handle.clone(),
                }));
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                *wait = Some(listener.handle.ready(raw, Interest::Readable));
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Poll::Ready(Err(err)),
        }
    }
}

/// Future accepting one connection from a [`TcpListener`].
#[must_use = "an accept does nothing until polled"]
#[derive(Debug)]
pub struct Accept<'a> {
    listener: &'a TcpListener,
    wait: Option<Readiness>,
}

impl Future for Accept<'_> {
    type Output = io::Result<TcpStream>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        poll_accept(this.listener, &mut this.wait, cx)
    }
}

/// Stream of incoming connections on a [`TcpListener`].
#[derive(Debug)]
pub struct Incoming<'a> {
    listener: &'a TcpListener,
    wait: Option<Readiness>,
}

impl<'a> Incoming<'a> {
    /// Polls for the next accepted connection.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<TcpStream>>> {
        let res = ready!(poll_accept(self.listener, &mut self.wait, cx));
        Poll::Ready(Some(res))
    }

    /// Awaits the next accepted connection.
    pub async fn next(&mut self) -> Option<io::Result<TcpStream>> {
        poll_fn(|cx| self.poll_next(cx)).await
    }
}

/// A connected WASI Preview 1 TCP stream.
#[derive(Debug)]
pub struct TcpStream {
    fd: OwnedFd,
    handle: Handle,
}

impl TcpStream {
    /// Adopts a preopened connected WASI socket descriptor on the current runtime.
    ///
    /// # Safety
    ///
    /// `fd` must be a valid, open WASI stream socket descriptor owned solely by
    /// the caller.
    pub unsafe fn from_raw_fd(fd: RawFd) -> io::Result<Self> {
        // SAFETY: caller guarantees exclusive ownership of a valid descriptor.
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        Self::from_owned_fd(owned)
    }

    /// Adopts an owned WASI stream socket descriptor on the current runtime.
    pub fn from_owned_fd(fd: OwnedFd) -> io::Result<Self> {
        let handle = current()?;
        sys::set_nonblocking(fd.as_raw_fd() as u32, true)?;
        Ok(Self { fd, handle })
    }

    /// Reads into `buf` using `sock_recv`.
    pub fn read<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
        Read {
            stream: self,
            buf: Some(buf),
            wait: None,
        }
    }

    /// Writes `buf`'s initialized bytes using `sock_send`.
    pub fn write<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
        Write {
            stream: self,
            buf: Some(buf),
            wait: None,
        }
    }

    /// Writes all initialized bytes of `buf` in turn.
    pub fn write_all<B: IoBuf>(&self, buf: B) -> WriteAll<'_, B> {
        WriteAll {
            stream: self,
            buf: Some(buf),
            done: 0,
            wait: None,
        }
    }

    /// Receives data into buffers from `pool`.
    pub fn recv_stream(&self, pool: &BufPool) -> RecvStream<'_> {
        RecvStream {
            stream: self,
            claim: Claim::new(pool),
            wait: None,
            ended: false,
        }
    }

    /// Shuts down the reading, writing, or both halves of the connection.
    pub async fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        let (rd, wr) = match how {
            Shutdown::Read => (true, false),
            Shutdown::Write => (false, true),
            Shutdown::Both => (true, true),
        };
        sys::raw_sock_shutdown(self.fd.as_raw_fd() as u32, rd, wr)
    }
}

impl AsFd for TcpStream {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl AsRawFd for TcpStream {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

/// Owned-buffer read future for [`TcpStream`].
#[must_use = "a read does nothing until polled"]
pub struct Read<'a, B> {
    stream: &'a TcpStream,
    buf: Option<B>,
    wait: Option<Readiness>,
}

impl<B> Unpin for Read<'_, B> {}

impl<B: IoBufMut> Future for Read<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let raw = this.stream.fd.as_raw_fd() as u32;
        loop {
            if let Some(wait) = &mut this.wait {
                if let Err(err) = ready!(Pin::new(wait).poll(cx)) {
                    this.wait = None;
                    let buf = this.buf.take().expect("Read polled after completion");
                    return Poll::Ready((Err(err), buf));
                }
                this.wait = None;
            }
            let buf = this.buf.as_mut().expect("Read polled after completion");
            let total = buf.bytes_total();
            if total == 0 {
                let buf = this.buf.take().expect("buf present");
                return Poll::Ready((Ok(0), buf));
            }
            // SAFETY: `IoBufMut::stable_mut_ptr` provides `total` writable bytes.
            let res = unsafe { sys::raw_sock_recv(raw, buf.stable_mut_ptr(), total) };
            match res {
                Ok(n) => {
                    // SAFETY: `sock_recv` initialized the first `n` bytes.
                    unsafe { buf.set_init(n) };
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Ok(n), buf));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    this.wait = Some(this.stream.handle.ready(raw, Interest::Readable));
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Err(err), buf));
                }
            }
        }
    }
}

impl<B> fmt::Debug for Read<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Read").finish_non_exhaustive()
    }
}

/// Owned-buffer write future for [`TcpStream`].
#[must_use = "a write does nothing until polled"]
pub struct Write<'a, B> {
    stream: &'a TcpStream,
    buf: Option<B>,
    wait: Option<Readiness>,
}

impl<B> Unpin for Write<'_, B> {}

impl<B: IoBuf> Future for Write<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let raw = this.stream.fd.as_raw_fd() as u32;
        loop {
            if let Some(wait) = &mut this.wait {
                if let Err(err) = ready!(Pin::new(wait).poll(cx)) {
                    this.wait = None;
                    let buf = this.buf.take().expect("Write polled after completion");
                    return Poll::Ready((Err(err), buf));
                }
                this.wait = None;
            }
            let buf = this.buf.as_ref().expect("Write polled after completion");
            let init = buf.bytes_init();
            if init == 0 {
                let buf = this.buf.take().expect("buf present");
                return Poll::Ready((Ok(0), buf));
            }
            // SAFETY: `IoBuf::stable_ptr` provides `init` initialized bytes.
            let slice = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), init) };
            match sys::raw_sock_send(raw, slice) {
                Ok(n) => {
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Ok(n), buf));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    this.wait = Some(this.stream.handle.ready(raw, Interest::Writable));
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Err(err), buf));
                }
            }
        }
    }
}

impl<B> fmt::Debug for Write<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Write").finish_non_exhaustive()
    }
}

/// Whole-buffer write future for [`TcpStream`].
#[must_use = "a write does nothing until polled"]
pub struct WriteAll<'a, B> {
    stream: &'a TcpStream,
    buf: Option<B>,
    done: usize,
    wait: Option<Readiness>,
}

impl<B> Unpin for WriteAll<'_, B> {}

impl<B: IoBuf> Future for WriteAll<'_, B> {
    type Output = BufResult<(), B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let raw = this.stream.fd.as_raw_fd() as u32;
        loop {
            if let Some(wait) = &mut this.wait {
                if let Err(err) = ready!(Pin::new(wait).poll(cx)) {
                    this.wait = None;
                    let buf = this.buf.take().expect("WriteAll polled after completion");
                    return Poll::Ready((Err(err), buf));
                }
                this.wait = None;
            }
            let buf = this.buf.as_ref().expect("WriteAll polled after completion");
            let init = buf.bytes_init();
            if this.done >= init {
                let buf = this.buf.take().expect("buf present");
                return Poll::Ready((Ok(()), buf));
            }
            // SAFETY: `IoBuf::stable_ptr` provides `init` initialized bytes.
            let slice = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), init) };
            match sys::raw_sock_send(raw, &slice[this.done..]) {
                Ok(0) => {
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Err(io::ErrorKind::WriteZero.into()), buf));
                }
                Ok(n) => {
                    this.done += n;
                    if this.done >= init {
                        let buf = this.buf.take().expect("buf present");
                        return Poll::Ready((Ok(()), buf));
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    this.wait = Some(this.stream.handle.ready(raw, Interest::Writable));
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Err(err), buf));
                }
            }
        }
    }
}

impl<B> fmt::Debug for WriteAll<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteAll")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

/// Pooled receive stream for [`TcpStream`].
#[derive(Debug)]
pub struct RecvStream<'a> {
    stream: &'a TcpStream,
    claim: Claim,
    wait: Option<Readiness>,
    ended: bool,
}

impl RecvStream<'_> {
    /// Polls for the next chunk of received data.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<BufBundle>>> {
        if self.ended {
            return Poll::Ready(None);
        }
        let raw = self.stream.fd.as_raw_fd() as u32;
        loop {
            if let Some(wait) = &mut self.wait {
                if let Err(err) = ready!(Pin::new(wait).poll(cx)) {
                    self.wait = None;
                    self.ended = true;
                    return Poll::Ready(Some(Err(err)));
                }
                self.wait = None;
            }
            let mut lease = ready!(self.claim.poll_take(cx));
            let res = lease.fill(|dst| {
                // SAFETY: `dst` is a valid mutable slice of length `dst.len()`.
                unsafe { sys::raw_sock_recv(raw, dst.as_mut_ptr(), dst.len()) }
            });
            match res {
                Ok(0) => {
                    self.ended = true;
                    return Poll::Ready(None);
                }
                Ok(_) => return Poll::Ready(Some(Ok(BufBundle::of(lease)))),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    drop(lease);
                    self.wait = Some(self.stream.handle.ready(raw, Interest::Readable));
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                    drop(lease);
                }
                Err(err) => {
                    self.ended = true;
                    return Poll::Ready(Some(Err(err)));
                }
            }
        }
    }

    /// Awaits the next received chunk.
    pub async fn next(&mut self) -> Option<io::Result<BufBundle>> {
        poll_fn(|cx| self.poll_next(cx)).await
    }

    /// Takes an immediately readable chunk without registering a readiness wait
    /// or pool claim.
    pub fn next_ready(&mut self) -> Option<io::Result<BufBundle>> {
        if self.ended {
            return None;
        }
        let mut lease = self.claim.take()?;
        let raw = self.stream.fd.as_raw_fd() as u32;
        loop {
            let res = lease.fill(|dst| {
                // SAFETY: `dst` is a valid mutable slice of length `dst.len()`.
                unsafe { sys::raw_sock_recv(raw, dst.as_mut_ptr(), dst.len()) }
            });
            match res {
                Ok(0) => {
                    self.ended = true;
                    return None;
                }
                Ok(_) => return Some(Ok(BufBundle::of(lease))),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => return None,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    self.ended = true;
                    return Some(Err(err));
                }
            }
        }
    }

    /// Whether the stream reached EOF or yielded an error.
    pub fn is_ended(&self) -> bool {
        self.ended
    }
}

impl AsyncRead for TcpStream {
    type Read<'a, B: IoBufMut>
        = Read<'a, B>
    where
        Self: 'a;

    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        TcpStream::read(self, buf)
    }
}

impl AsyncWrite for TcpStream {
    type Write<'a, B: IoBuf>
        = Write<'a, B>
    where
        Self: 'a;

    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        TcpStream::write(self, buf)
    }
}
