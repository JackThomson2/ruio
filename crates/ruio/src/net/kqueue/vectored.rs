use std::io::{self, IoSlice};
use std::slice;

use socket2::Socket;

use crate::buf::IoBufs;

/// The first unsent byte. No borrowed iovec survives a syscall.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Cursor {
    index: usize,
    offset: usize,
}

impl Cursor {
    /// Sends one batch without blocking, returning true once all bytes are
    /// sent. An error (including WouldBlock) leaves the cursor unchanged.
    pub(super) fn send(&mut self, socket: &Socket, bufs: &impl IoBufs) -> io::Result<bool> {
        // Both the iovec count and their combined size must fit sendmsg.
        const MAX_BYTES: usize = libc::c_int::MAX as usize - 1;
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
        if count == 0 {
            *self = end;
            return Ok(true);
        }
        let mut sent = socket.send_vectored_with_flags(&slices[..count], libc::MSG_NOSIGNAL)?;
        if sent == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        if sent == offered {
            *self = end;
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
        Ok(self.index == buffers)
    }
}
