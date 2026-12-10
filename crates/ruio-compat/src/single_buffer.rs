//! Reads from the kqueue adapter, bypassing the read-ahead buffer whenever
//! reading straight into the caller's buffer preserves observable state.

use std::io;
use std::mem::MaybeUninit;
#[cfg(any(feature = "futures-io", feature = "tokio"))]
use std::task::ready;
use std::task::{Context, Poll};

use crate::{Adaptable, Compat};

#[inline]
fn copy_to_uninit(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
    let len = src.len();
    debug_assert_eq!(len, dst.len());
    // SAFETY: `src` is valid for `len` initialized bytes and `dst` is valid
    // for `len` writable bytes; the two slices cannot overlap.
    unsafe { std::ptr::copy_nonoverlapping(src.as_ptr(), dst.as_mut_ptr().cast(), len) };
}

impl<S: Adaptable> Compat<S> {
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
        self.poll_stream_read(cx, dst)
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
        if self.buffer().is_empty() && dst.len() >= self.capacity() {
            return self.poll_stream_read(cx, dst);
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
}
