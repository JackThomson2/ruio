//! Progress through a stream write, in buffers and bytes within a buffer.

use ruio_driver::Fd;
use ruio_driver::buf::IoBufs;
use ruio_driver::ops::SendVectored;

#[derive(Clone, Copy, Default)]
pub(super) struct Cursor {
    index: usize,
    offset: usize,
}

/// One kernel send. The span ends at the last fragment containing data,
/// even when the cursor has already passed trailing empty fragments.
pub(super) struct Span {
    start: Cursor,
    bytes: usize,
    fragments: usize,
}

impl Span {
    pub(super) fn send<V: IoBufs>(self, fd: Fd, bufs: V) -> SendVectored<V> {
        self.start
            .send(fd, bufs)
            .limit_span(self.bytes, self.fragments)
    }
}

impl Cursor {
    pub(super) fn at_end(self, bufs: &impl IoBufs) -> bool {
        self.index == bufs.buf_count()
    }

    /// Consumes at most `bytes` from the next `buffers` fragments. Empty
    /// fragments cost a position but no bytes, even when `bytes` is zero.
    pub(super) fn take(&mut self, bufs: &impl IoBufs, bytes: usize, buffers: usize) -> Span {
        let start = *self;
        let end = bufs.buf_count().min(self.index.saturating_add(buffers));
        let mut data_end = start.index;
        let mut left = bytes;
        while self.index < end {
            let available = bufs.buf(self.index).1 - self.offset;
            let take = left.min(available);
            if take != 0 {
                data_end = self.index + 1;
            }
            left -= take;
            if take < available {
                self.offset += take;
                break;
            }
            self.index += 1;
            self.offset = 0;
        }
        Span {
            start,
            bytes: bytes - left,
            fragments: data_end - start.index,
        }
    }

    /// The next nonempty span that fits in one send.
    pub(super) fn next_send<V: IoBufs>(&mut self, bufs: &V, limit: usize) -> Option<Span> {
        while !self.at_end(bufs) {
            let span = self.take(bufs, limit, SendVectored::<V>::MAX_BUFFERS);
            if span.bytes != 0 {
                return Some(span);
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
