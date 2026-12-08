//! A single file transfer on a blocking worker. The caller's buffer may be
//! thread-local; only the bounded staging allocation crosses threads.

use std::fs;
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::FileExt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ruio_executor::blocking::BlockingHandle;

use super::{File, pool_path::staged, pool_poll::MAX_BUF};
use crate::buf::{BufResult, IoBuf, IoBufMut};
use crate::io::{AsyncRead, AsyncWrite};
use crate::time::{Sleep, sleep};

#[derive(Debug)]
struct Transfer<'a, B, R> {
    buf: Option<B>,
    state: State<'a, R>,
}

#[derive(Debug)]
enum State<'a, R> {
    Start(&'a Arc<fs::File>, Option<u64>, Option<Duration>),
    Running(BlockingHandle<io::Result<R>>, Option<Sleep>),
    Finished,
}

// No reference or pin into the caller's buffer is retained by the worker.
impl<B, R> Unpin for Transfer<'_, B, R> {}

impl<'a, B, R> Transfer<'a, B, R> {
    fn new(file: &'a Arc<fs::File>, buf: B, offset: Option<u64>) -> Self {
        Self {
            buf: Some(buf),
            state: State::Start(file, offset, None),
        }
    }

    fn timeout(&mut self, duration: Duration) {
        if let State::Start(_, _, limit) = &mut self.state {
            *limit = Some(duration);
        }
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        start: impl FnOnce(Arc<fs::File>, Option<u64>, &B) -> BlockingHandle<io::Result<R>>,
        finish: impl FnOnce(&mut B, R) -> usize,
    ) -> Poll<BufResult<usize, B>> {
        if let State::Start(file, offset, limit) = self.state {
            let timer = limit.map(sleep);
            let job = start(
                Arc::clone(file),
                offset,
                self.buf.as_ref().expect("unstarted transfer"),
            );
            self.state = State::Running(job, timer);
        }
        let State::Running(job, timer) = &mut self.state else {
            panic!("polled after completion");
        };
        let result = match Pin::new(job).poll(cx) {
            Poll::Ready(result) => result.map_err(io::Error::other).and_then(|r| r),
            Poll::Pending => {
                let Some(timer) = timer else {
                    return Poll::Pending;
                };
                ready!(Pin::new(timer).poll(cx));
                Err(io::ErrorKind::TimedOut.into())
            }
        };
        self.state = State::Finished;
        let mut buf = self.buf.take().expect("running transfer");
        Poll::Ready((result.map(|r| finish(&mut buf, r)), buf))
    }
}

/// A possibly short read. A timeout returns the original buffer; a worker
/// already submitted can still read and advance the shared position.
#[must_use = "a file read does nothing until polled"]
#[derive(Debug)]
pub struct Read<'a, B>(Transfer<'a, B, Vec<u8>>);

impl<'a, B> Read<'a, B> {
    pub(super) fn new(file: &'a Arc<fs::File>, buf: B, offset: Option<u64>) -> Self {
        Self(Transfer::new(file, buf, offset))
    }

    /// Bounds the wait from the first poll. Does not stop a submitted job.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.0.timeout(duration);
        self
    }
}

impl<B: IoBufMut> Future for Read<'_, B> {
    type Output = BufResult<usize, B>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().0.poll(
            cx,
            |file, offset, buf| {
                let len = buf.bytes_total().min(MAX_BUF);
                crate::spawn_blocking(move || {
                    let mut bytes = vec![0; len];
                    let n = match offset {
                        Some(at) => file.read_at(&mut bytes, at),
                        None => (&*file).read(&mut bytes),
                    }?;
                    bytes.truncate(n);
                    Ok(bytes)
                })
            },
            |buf, bytes| {
                let n = bytes.len();
                if n != 0 {
                    // SAFETY: the worker read at most bytes_total() bytes into
                    // independent storage, still live for this copy.
                    unsafe {
                        buf.stable_mut_ptr()
                            .copy_from_nonoverlapping(bytes.as_ptr(), n)
                    };
                    // SAFETY: the copy initialized this prefix.
                    unsafe { buf.set_init(n) };
                }
                n
            },
        )
    }
}

/// A possibly short write. A timeout returns the original buffer; the
/// worker may still write its staged bytes.
#[must_use = "a file write does nothing until polled"]
#[derive(Debug)]
pub struct Write<'a, B>(Transfer<'a, B, usize>);

impl<'a, B> Write<'a, B> {
    pub(super) fn new(file: &'a Arc<fs::File>, buf: B, offset: Option<u64>) -> Self {
        Self(Transfer::new(file, buf, offset))
    }

    /// Bounds the wait from the first poll. Does not stop a submitted job.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.0.timeout(duration);
        self
    }
}

impl<B: IoBuf> Future for Write<'_, B> {
    type Output = BufResult<usize, B>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().0.poll(
            cx,
            |file, offset, buf| {
                let bytes = staged(buf, MAX_BUF);
                crate::spawn_blocking(move || match offset {
                    Some(at) => file.write_at(&bytes, at),
                    None => (&*file).write(&bytes),
                })
            },
            |_, n| n,
        )
    }
}

impl AsyncRead for File {
    type Read<'a, B: IoBufMut> = Read<'a, B>;
    fn read<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
        self.read(buf)
    }
}

impl AsyncWrite for File {
    type Write<'a, B: IoBuf> = Write<'a, B>;
    fn write<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
        self.write(buf)
    }
}
