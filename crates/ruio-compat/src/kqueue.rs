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

/// A local kqueue stream with Tokio, futures-io and Hyper I/O traits.
/// Reads share one read-ahead buffer allocated on demand; writes go directly
/// to the socket.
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
impl<S: Adaptable> Compat<S> {
    #[cfg(any(feature = "futures-io", feature = "tokio"))]
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(crate) fn poll_stream_read(
        &mut self,
        cx: &mut Context<'_>,
        dst: &mut [MaybeUninit<u8>],
    ) -> Poll<io::Result<usize>> {
        self.stream.poll_read(cx, dst)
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
