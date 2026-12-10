//! Owned-buffer I/O traits and descriptor readiness on WASI Preview 1.

use std::fmt;
use std::future::Future;
use std::io;
use std::os::fd::{AsFd, AsRawFd};
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use ruio_wasip1::{Handle, Interest, Readiness, sys};

use crate::buf::{BufResult, IoBuf, IoBufMut};

#[path = "../../shared/io/traits.rs"]
mod traits;

pub use traits::{AsyncRead, AsyncWrite, Copy, ReadExact, ReadToEnd, WriteAll, copy};

pub(crate) fn current() -> io::Result<Handle> {
    Handle::current().ok_or_else(|| io::Error::other("no current WASI Preview 1 runtime"))
}

/// A nonblocking WASI Preview 1 descriptor registered for readiness waits on
/// the current runtime.
#[derive(Debug)]
pub struct AsyncFd<T> {
    inner: T,
    handle: Handle,
}

impl<T: AsFd> AsyncFd<T> {
    /// Wraps `inner` on the current runtime and enables `FDFLAGS_NONBLOCK`.
    ///
    /// # Errors
    ///
    /// If there is no current WASI Preview 1 runtime or nonblocking mode
    /// cannot be enabled.
    pub fn new(inner: T) -> io::Result<Self> {
        let handle = current()?;
        let fd = inner.as_fd().as_raw_fd() as u32;
        sys::set_nonblocking(fd, true)?;
        Ok(Self { inner, handle })
    }

    /// Borrows the underlying descriptor.
    pub fn get_ref(&self) -> &T {
        &self.inner
    }

    /// Releases the underlying descriptor.
    pub fn into_inner(self) -> T {
        self.inner
    }

    /// Waits until `poll_oneoff` reports `FD_READ` readiness.
    pub async fn readable(&self) -> io::Result<()> {
        let fd = self.inner.as_fd().as_raw_fd() as u32;
        self.handle.ready(fd, Interest::Readable).await
    }

    /// Waits until `poll_oneoff` reports `FD_WRITE` readiness.
    pub async fn writable(&self) -> io::Result<()> {
        let fd = self.inner.as_fd().as_raw_fd() as u32;
        self.handle.ready(fd, Interest::Writable).await
    }
}

/// Owned-buffer read future for [`AsyncFd`].
#[must_use = "a read does nothing until polled"]
pub struct FdRead<'a, T, B> {
    fd: &'a AsyncFd<T>,
    buf: Option<B>,
    wait: Option<Readiness>,
}

impl<T, B> Unpin for FdRead<'_, T, B> {}

impl<T: AsFd, B: IoBufMut> Future for FdRead<'_, T, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let raw = this.fd.inner.as_fd().as_raw_fd() as u32;
        loop {
            if let Some(wait) = &mut this.wait {
                if let Err(err) = ready!(Pin::new(wait).poll(cx)) {
                    this.wait = None;
                    let buf = this.buf.take().expect("FdRead polled after completion");
                    return Poll::Ready((Err(err), buf));
                }
                this.wait = None;
            }
            let buf = this.buf.as_mut().expect("FdRead polled after completion");
            let total = buf.bytes_total();
            if total == 0 {
                let buf = this.buf.take().expect("buf present");
                return Poll::Ready((Ok(0), buf));
            }
            // SAFETY: `IoBufMut::stable_mut_ptr` provides `bytes_total`
            // writable bytes that remain valid for the duration of the call.
            let res = unsafe { sys::raw_fd_read(raw, buf.stable_mut_ptr(), total) };
            match res {
                Ok(n) => {
                    // SAFETY: `raw_fd_read` initialized the first `n` bytes.
                    unsafe { buf.set_init(n) };
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Ok(n), buf));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    this.wait = Some(this.fd.handle.ready(raw, Interest::Readable));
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

impl<T, B> fmt::Debug for FdRead<'_, T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FdRead").finish_non_exhaustive()
    }
}

/// Owned-buffer write future for [`AsyncFd`].
#[must_use = "a write does nothing until polled"]
pub struct FdWrite<'a, T, B> {
    fd: &'a AsyncFd<T>,
    buf: Option<B>,
    wait: Option<Readiness>,
}

impl<T, B> Unpin for FdWrite<'_, T, B> {}

impl<T: AsFd, B: IoBuf> Future for FdWrite<'_, T, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let raw = this.fd.inner.as_fd().as_raw_fd() as u32;
        loop {
            if let Some(wait) = &mut this.wait {
                if let Err(err) = ready!(Pin::new(wait).poll(cx)) {
                    this.wait = None;
                    let buf = this.buf.take().expect("FdWrite polled after completion");
                    return Poll::Ready((Err(err), buf));
                }
                this.wait = None;
            }
            let buf = this.buf.as_ref().expect("FdWrite polled after completion");
            let init = buf.bytes_init();
            if init == 0 {
                let buf = this.buf.take().expect("buf present");
                return Poll::Ready((Ok(0), buf));
            }
            // SAFETY: `IoBuf::stable_ptr` provides `bytes_init` initialized bytes.
            let slice = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), init) };
            match sys::raw_fd_write(raw, slice) {
                Ok(n) => {
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Ok(n), buf));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    this.wait = Some(this.fd.handle.ready(raw, Interest::Writable));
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

impl<T, B> fmt::Debug for FdWrite<'_, T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FdWrite").finish_non_exhaustive()
    }
}

impl<T: AsFd> AsyncRead for AsyncFd<T> {
    type Read<'a, B: IoBufMut>
        = FdRead<'a, T, B>
    where
        Self: 'a;

    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        FdRead {
            fd: self,
            buf: Some(buf),
            wait: None,
        }
    }
}

impl<T: AsFd> AsyncWrite for AsyncFd<T> {
    type Write<'a, B: IoBuf>
        = FdWrite<'a, T, B>
    where
        Self: 'a;

    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        FdWrite {
            fd: self,
            buf: Some(buf),
            wait: None,
        }
    }
}
