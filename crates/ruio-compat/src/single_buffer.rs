//! Reads from adapters with a single read-ahead buffer.

use std::io;
use std::task::{Context, Poll, ready};

use crate::{Adaptable, Compat};

impl<S: Adaptable> Compat<S> {
    pub(crate) fn poll_copy(
        &mut self,
        cx: &mut Context<'_>,
        room: usize,
        mut put: impl FnMut(&[u8]),
    ) -> Poll<io::Result<usize>> {
        if room == 0 {
            return Poll::Ready(Ok(0));
        }
        let data = ready!(self.poll_fill_buf(cx))?;
        let len = data.len().min(room);
        put(&data[..len]);
        self.consume(len);
        Poll::Ready(Ok(len))
    }

    #[cfg(feature = "futures-io")]
    pub(crate) fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        dst: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_copy(cx, dst.len(), |data| {
            dst[..data.len()].copy_from_slice(data);
        })
    }
}
