use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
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
    slices: [MaybeUninit<IoSlice<'a>>; 64],
    count: usize,
    pub(super) offered: usize,
    end: Cursor,
}

impl Batch<'_> {
    pub(super) fn send(&self, socket: &Socket) -> io::Result<usize> {
        if self.count == 0 {
            return Ok(0);
        }
        // SAFETY: `batch` initialized the first `self.count` entries of `slices`.
        let slices = unsafe { self.slices[..self.count].assume_init_ref() };
        match slices {
            [single] => socket.send_with_flags(single, libc::MSG_NOSIGNAL),
            many => socket.send_vectored_with_flags(many, libc::MSG_NOSIGNAL),
        }
    }
}

impl Cursor {
    /// Sends one batch without blocking, returning true once all bytes are
    /// sent. An error (including WouldBlock) leaves the cursor unchanged.
    pub(super) fn send(&mut self, socket: &Socket, bufs: &impl IoBufs) -> io::Result<bool> {
        let count = bufs.buf_count();
        if self.index == count {
            return Ok(true);
        }
        if self.index + 1 == count {
            let (ptr, len) = bufs.buf(self.index);
            let remaining = len - self.offset;
            if remaining == 0 {
                self.index += 1;
                self.offset = 0;
                return Ok(true);
            }
            let n = remaining.min(MAX_BYTES);
            let start = ptr.wrapping_add(self.offset);
            // SAFETY: IoBufs provides `len` initialized, stable bytes and
            // `self.offset..self.offset + n` lies within them.
            let slice = unsafe { slice::from_raw_parts(start, n) };
            let sent = socket.send_with_flags(slice, libc::MSG_NOSIGNAL)?;
            if sent == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            self.offset += sent;
            if self.offset == len {
                self.index += 1;
                self.offset = 0;
                return Ok(true);
            }
            return Ok(false);
        }
        let batch = self.batch(bufs);
        self.advance(bufs, &batch, batch.send(socket)?)
    }

    pub(super) fn batch<'a>(&self, bufs: &'a impl IoBufs) -> Batch<'a> {
        // Both the iovec count and their combined size must fit sendmsg.
        let mut slices = [const { MaybeUninit::uninit() }; 64];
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
                slices[count].write(IoSlice::new(unsafe { slice::from_raw_parts(start, n) }));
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
