//! Buffered, poll-based I/O at the open file's shared position.

use std::fs;
use std::io::{self, Seek, SeekFrom, Write};
use std::mem::{self, MaybeUninit};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use ruio_executor::blocking::BlockingHandle;

use super::{File, read_into_spare};

pub(super) const MAX_BUF: usize = 2 << 20;

/// At most one worker owns the staging buffer or advances the descriptor.
/// When idle, `buf[pos..]` lies between the reader and the kernel cursor.
#[derive(Default)]
pub(super) struct Polling {
    job: Option<BlockingHandle<io::Result<Transfer>>>,
    buf: Vec<u8>,
    pos: usize,
    seek: Request,
}

enum Transfer {
    Read(Vec<u8>),
    Written(Vec<u8>),
}

#[derive(Default)]
enum Request {
    #[default]
    None,
    Asked(SeekFrom),
    Made(io::Result<u64>),
}

impl Polling {
    /// Returns true for a completed read, even one that returned no bytes.
    /// A write hands back its empty allocation.
    /// Take the handle even on failure, so the next call can make progress.
    fn settle(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<bool>> {
        let Some(job) = &mut self.job else {
            return Poll::Ready(Ok(false));
        };
        let result = ready!(Pin::new(job).poll(cx));
        self.job = None;
        let (buf, read) = match result.map_err(io::Error::other)?? {
            Transfer::Read(buf) => (buf, true),
            Transfer::Written(buf) => (buf, false),
        };
        self.buf = buf;
        Poll::Ready(Ok(read))
    }

    fn take_buf(&mut self) -> Vec<u8> {
        self.pos = 0;
        let mut buf = mem::take(&mut self.buf);
        buf.clear();
        buf
    }

    fn copy_into(&mut self, dst: &mut [MaybeUninit<u8>]) -> usize {
        let src = &self.buf[self.pos..];
        let n = src.len().min(dst.len());
        dst[..n].write_copy_of_slice(&src[..n]);
        self.pos += n;
        n
    }

    fn ahead(&self) -> i64 {
        // Read jobs are bounded by MAX_BUF.
        (self.buf.len() - self.pos) as i64
    }

    /// lseek changes only the descriptor position, not the file data.
    /// Discard unread bytes only after the seek succeeds.
    fn move_to(&mut self, mut file: &fs::File, to: SeekFrom) -> io::Result<u64> {
        let to = match to {
            SeekFrom::Current(delta) => SeekFrom::Current(
                delta
                    .checked_sub(self.ahead())
                    .ok_or(io::ErrorKind::InvalidInput)?,
            ),
            pos => pos,
        };
        let pos = file.seek(to)?;
        self.buf.clear();
        self.pos = 0;
        Ok(pos)
    }

    fn seek_if_asked(&mut self, file: &fs::File) -> bool {
        if let Request::Asked(to) = self.seek {
            self.seek = Request::Made(self.move_to(file, to));
            return true;
        }
        false
    }
}

impl File {
    /// Reads at the current position using at most 2 MiB of staging space.
    /// A pending read never borrows `dst`; a later poll with a smaller buffer
    /// leaves the unread suffix for the next read. Zero bytes indicates EOF
    /// when `dst` is not empty.
    #[cfg_attr(
        ruio_epoll,
        doc = "
What the kernel can read without waiting is read into `dst` itself, with
nothing staged."
    )]
    pub fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        dst: &mut [MaybeUninit<u8>],
    ) -> Poll<io::Result<usize>> {
        let state = &mut self.polling;
        let read = ready!(state.settle(cx))?;
        let sought = state.seek_if_asked(&self.inner);
        if (read && !sought) || state.pos < state.buf.len() || dst.is_empty() {
            return Poll::Ready(Ok(state.copy_into(dst)));
        }
        // Nothing is staged and no worker has the cursor: a read made here
        // goes where the reader is.
        let len = dst.len().min(MAX_BUF);
        if let Some(n) = ready!(self.poll_read_now(cx, [&mut dst[..len]], None)) {
            return Poll::Ready(Ok(n.get()));
        }
        let state = &mut self.polling;
        let mut buf = state.take_buf();
        let file = Arc::clone(&self.inner);
        state.job = Some(crate::spawn_blocking(move || {
            while let Err(e) = read_into_spare(&file, &mut buf, len, None) {
                if e.kind() != io::ErrorKind::Interrupted {
                    return Err(e);
                }
            }
            Ok(Transfer::Read(buf))
        }));
        ready!(state.settle(cx))?;
        Poll::Ready(Ok(state.copy_into(dst)))
    }

    /// Copies up to 2 MiB and submits a write of that whole prefix. The
    /// worker retains the file and bytes even if this handle is dropped.
    /// The next poll operation or [`close`](Self::close) waits for the write
    /// and reports its error if it failed.
    pub fn poll_write(&mut self, cx: &mut Context<'_>, src: &[u8]) -> Poll<io::Result<usize>> {
        let state = &mut self.polling;
        ready!(state.settle(cx))?;
        state.seek_if_asked(&self.inner);
        if src.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if state.ahead() != 0 {
            state.move_to(&self.inner, SeekFrom::Current(0))?;
        }
        let n = src.len().min(MAX_BUF);
        let mut buf = state.take_buf();
        buf.extend_from_slice(&src[..n]);
        let file = Arc::clone(&self.inner);
        state.job = Some(crate::spawn_blocking(move || {
            (&*file).write_all(&buf)?;
            buf.clear();
            Ok(Transfer::Written(buf))
        }));
        Poll::Ready(Ok(n))
    }

    /// Waits for a submitted poll operation. This is not a durability flush.
    pub fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.polling.settle(cx).map_ok(|_| ())
    }

    /// Requests a seek. The last request before the operation is polled
    /// wins; a relative seek starts where the reader is, not after read-ahead.
    pub fn start_seek(&mut self, pos: SeekFrom) -> io::Result<()> {
        self.polling.seek = Request::Asked(pos);
        Ok(())
    }

    /// Completes a requested seek once no worker is using the cursor. With
    /// no request, returns the logical position without discarding read-ahead.
    pub fn poll_seek(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        let state = &mut self.polling;
        ready!(state.settle(cx))?;
        let pos = match mem::take(&mut state.seek) {
            Request::Made(result) => result?,
            Request::Asked(to) => state.move_to(&self.inner, to)?,
            Request::None => (&*self.inner)
                .stream_position()?
                .saturating_sub(state.ahead() as u64),
        };
        Poll::Ready(Ok(pos))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;
    use std::io::Read as _;
    use std::sync::mpsc;
    use std::task::Waker;

    #[test]
    fn repolling_a_cancelled_read_preserves_the_logical_position() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!("ruio-read-ahead-{}", std::process::id()));
        let mut std = fs::File::create_new(&path)?;
        fs::remove_file(&path)?;
        std.write_all(b"0123456789")?;
        std.rewind()?;
        let mut file = File::from_std(std);

        // Hold the worker until the first caller, with room for ten bytes,
        // has stopped polling. The real cursor advances only on the worker.
        let (release, gate) = mpsc::channel();
        let worker = Arc::clone(&file.inner);
        file.polling.job = Some(crate::spawn_blocking(move || {
            gate.recv().unwrap();
            let mut buf = Vec::new();
            (&*worker).read_to_end(&mut buf)?;
            Ok(Transfer::Read(buf))
        }));
        let mut room = [MaybeUninit::uninit(); 10];
        assert!(
            file.poll_read(&mut Context::from_waker(Waker::noop()), &mut room)
                .is_pending()
        );
        release.send(()).unwrap();

        futures_executor::block_on(async {
            let n = poll_fn(|cx| file.poll_read(cx, &mut room[..3])).await?;
            assert_eq!(n, 3);
            assert_eq!(poll_fn(|cx| file.poll_seek(cx)).await?, 3);
            file.start_seek(SeekFrom::Current(-4))?;
            assert_eq!(
                poll_fn(|cx| file.poll_seek(cx)).await.unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(poll_fn(|cx| file.poll_write(cx, b"xy")).await?, 2);
            poll_fn(|cx| file.poll_flush(cx)).await?;
            let mut actual = [0; 10];
            use std::os::unix::fs::FileExt;
            file.inner.read_exact_at(&mut actual, 0)?;
            assert_eq!(&actual, b"012xy56789");
            Ok(())
        })
    }
}
