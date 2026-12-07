//! Progress through a stream write, in buffers and bytes within a buffer.

use ruio_driver::Fd;
use ruio_driver::buf::IoBufs;
use ruio_driver::ops::SendVectored;

#[derive(Clone, Copy, Default)]
pub(super) struct Cursor {
    index: usize,
    offset: usize,
}

impl Cursor {
    pub(super) fn at_end(self, bufs: &impl IoBufs) -> bool {
        self.index == bufs.buf_count()
    }

    /// Consumes at most `bytes` from the next `buffers` fragments. Empty
    /// fragments cost a position but no bytes, even when `bytes` is zero.
    pub(super) fn take(&mut self, bufs: &impl IoBufs, bytes: usize, buffers: usize) -> usize {
        let end = bufs.buf_count().min(self.index.saturating_add(buffers));
        let mut left = bytes;
        while self.index < end {
            let available = bufs.buf(self.index).1 - self.offset;
            if left < available {
                self.offset += left;
                return bytes;
            }
            left -= available;
            self.index += 1;
            self.offset = 0;
        }
        bytes - left
    }

    /// The next nonempty span that fits in one send.
    pub(super) fn next_send<V: IoBufs>(&mut self, bufs: &V, limit: usize) -> Option<(Self, usize)> {
        while !self.at_end(bufs) {
            let start = *self;
            let len = self.take(bufs, limit, SendVectored::<V>::MAX_BUFFERS);
            if len != 0 {
                return Some((start, len));
            }
        }
        None
    }

    pub(super) fn send<V: IoBufs>(self, fd: Fd, bufs: V) -> SendVectored<V> {
        SendVectored::new(fd, bufs)
            .from_buffer(self.index, self.offset)
            .flags(libc::MSG_WAITALL)
    }
}
