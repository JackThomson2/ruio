use std::io::{self, IoSlice};
use std::slice;

use socket2::Socket;

use super::MAX_BYTES;
use crate::buf::IoBufs;

/// The first unsent byte. No borrowed iovec survives a syscall.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Cursor {
    index: usize,
    offset: usize,
}

/// One bounded sendmsg, built on the polling stack. Its size is the
/// length offered to a reactor, not the size of the whole transfer.
pub(super) struct Batch<'a> {
    slices: [IoSlice<'a>; 64],
    count: usize,
    pub(super) offered: usize,
    end: Cursor,
}

impl Batch<'_> {
    pub(super) fn send(&self, socket: &Socket) -> io::Result<usize> {
        if self.count == 0 {
            Ok(0)
        } else {
            socket.send_vectored_with_flags(&self.slices[..self.count], libc::MSG_NOSIGNAL)
        }
    }
}

impl Cursor {
    /// Sends one batch without blocking, returning true once all bytes are
    /// sent. An error (including WouldBlock) leaves the cursor unchanged.
    pub(super) fn send(&mut self, socket: &Socket, bufs: &impl IoBufs) -> io::Result<bool> {
        let batch = self.batch(bufs);
        self.advance(bufs, &batch, batch.send(socket)?)
    }

    pub(super) fn batch<'a>(&self, bufs: &'a impl IoBufs) -> Batch<'a> {
        // Both the iovec count and their combined size must fit sendmsg.
        let mut slices = [IoSlice::new(&[]); 64];
        let mut count = 0;
        let mut offered = 0;
        let mut end = *self;
        let buffers = bufs.buf_count();
        while end.index < buffers && count < slices.len() && offered < MAX_BYTES {
            let (ptr, len) = bufs.buf(end.index);
            let n = (len - end.offset).min(MAX_BYTES - offered);
            if n != 0 {
                let start = ptr.wrapping_add(end.offset);
                // SAFETY: IoBufs provides len initialized, stable bytes and
                // this nonempty range is entirely within them.
                slices[count] = IoSlice::new(unsafe { slice::from_raw_parts(start, n) });
                count += 1;
                offered += n;
            }
            end.offset += n;
            if end.offset == len {
                end.index += 1;
                end.offset = 0;
            }
        }
        Batch {
            slices,
            count,
            offered,
            end,
        }
    }

    pub(super) fn advance(
        &mut self,
        bufs: &impl IoBufs,
        batch: &Batch<'_>,
        mut sent: usize,
    ) -> io::Result<bool> {
        if sent == batch.offered {
            *self = batch.end;
        } else if sent == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        } else {
            while sent != 0 {
                let left = bufs.buf(self.index).1 - self.offset;
                if sent < left {
                    self.offset += sent;
                    break;
                }
                sent -= left;
                self.index += 1;
                self.offset = 0;
            }
        }
        Ok(self.index == bufs.buf_count())
    }
}
