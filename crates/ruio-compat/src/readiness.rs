#[cfg(any(feature = "futures-io", feature = "tokio"))]
use std::task::ready;
#[cfg(any(feature = "futures-io", feature = "hyper", feature = "tokio"))]
use std::{
    io::{self, IoSlice},
    mem::MaybeUninit,
    task::{Context, Poll},
};

use ruio::net::PollStream;
pub use ruio::net::StreamSocket as Adaptable;

/// A local stream of a readiness engine, kqueue's or epoll's, with Tokio,
/// futures-io and Hyper I/O traits. Reads share one read-ahead buffer
/// allocated on demand; writes go directly to the socket.
#[derive(Debug)]
pub struct Compat<S> {
    stream: PollStream<S>,
    buf: Vec<u8>,
    pos: usize,
    #[cfg(any(feature = "futures-io", feature = "tokio"))]
    capacity: usize,
}

impl<S: Adaptable> Compat<S> {
    /// Adapts `stream` with a 16 KiB read buffer.
    pub fn new(stream: S) -> Self {
        Self::with_capacity(16 << 10, stream)
    }

    /// Adapts `stream` with a read buffer of `capacity` bytes.
    ///
    /// # Panics
    ///
    /// If `capacity` is zero.
    pub fn with_capacity(capacity: usize, stream: S) -> Self {
        assert!(capacity > 0, "a read buffer holds at least one byte");
        Self {
            stream: PollStream::new(stream),
            buf: Vec::new(),
            pos: 0,
            #[cfg(any(feature = "futures-io", feature = "tokio"))]
            capacity,
        }
    }

    /// The underlying stream, on its original runtime.
    pub fn get_ref(&self) -> &S {
        self.stream.get_ref()
    }

    /// The data already read but not yet consumed.
    pub fn buffer(&self) -> &[u8] {
        &self.buf[self.pos..]
    }
}

#[cfg(any(feature = "futures-io", feature = "hyper", feature = "tokio"))]
#[inline]
fn copy_to_uninit(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
    let len = src.len();
    debug_assert_eq!(len, dst.len());
    // SAFETY: `src` is valid for `len` initialized bytes and `dst` is valid
    // for `len` writable bytes; the two slices cannot overlap.
    unsafe { std::ptr::copy_nonoverlapping(src.as_ptr(), dst.as_mut_ptr().cast(), len) };
}

#[cfg(any(feature = "futures-io", feature = "hyper", feature = "tokio"))]
impl<S: Adaptable> Compat<S> {
    // A read bypasses the read-ahead buffer whenever reading straight into
    // the caller's buffer preserves observable state.

    /// Reads directly into `dst` when the read-ahead buffer is empty, or
    /// drains buffered bytes first.
    #[cfg(feature = "hyper")]
    pub(crate) fn poll_read_direct(
        &mut self,
        cx: &mut Context<'_>,
        dst: &mut [MaybeUninit<u8>],
    ) -> Poll<io::Result<usize>> {
        if dst.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let buffered = self.buffer();
        if !buffered.is_empty() {
            let len = buffered.len().min(dst.len());
            copy_to_uninit(&buffered[..len], &mut dst[..len]);
            self.consume(len);
            return Poll::Ready(Ok(len));
        }
        self.stream.poll_read(cx, dst)
    }

    /// Reads directly into `dst` when the read-ahead buffer is empty and `dst`
    /// is at least as large as the adapter's read-ahead capacity (so buffering
    /// could never retain unread tail bytes); otherwise fills the read-ahead
    /// buffer and copies from it.
    #[cfg(any(feature = "futures-io", feature = "tokio"))]
    pub(crate) fn poll_read_uninit(
        &mut self,
        cx: &mut Context<'_>,
        dst: &mut [MaybeUninit<u8>],
    ) -> Poll<io::Result<usize>> {
        if dst.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if self.buffer().is_empty() && dst.len() >= self.capacity {
            return self.stream.poll_read(cx, dst);
        }
        let data = ready!(self.poll_fill_buf(cx))?;
        let len = data.len().min(dst.len());
        copy_to_uninit(&data[..len], &mut dst[..len]);
        self.consume(len);
        Poll::Ready(Ok(len))
    }

    #[cfg(feature = "futures-io")]
    pub(crate) fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        dst: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        // SAFETY: `poll_read_uninit` writes only initialized bytes into `dst`,
        // so it never de-initializes any element.
        let dst = unsafe { &mut *(std::ptr::from_mut(dst) as *mut [MaybeUninit<u8>]) };
        self.poll_read_uninit(cx, dst)
    }

    #[cfg(any(feature = "futures-io", feature = "tokio"))]
    pub(crate) fn poll_fill_buf(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        if self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
            if self.buf.capacity() == 0 {
                self.buf.reserve_exact(self.capacity);
            }
            let n = ready!(self.stream.poll_read(cx, self.buf.spare_capacity_mut()))?;
            // SAFETY: poll_read initialized the first n bytes of the empty
            // buffer's spare capacity and retained no reference to them.
            unsafe { self.buf.set_len(n) };
        }
        Poll::Ready(Ok(self.buffer()))
    }

    pub(crate) fn consume(&mut self, amount: usize) {
        self.pos += amount.min(self.buffer().len());
    }

    pub(crate) fn poll_write(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.stream.poll_write_vectored(cx, bufs)
    }

    pub(crate) fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stream.poll_flush(cx)
    }

    pub(crate) fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stream.poll_shutdown_write(cx)
    }
}
