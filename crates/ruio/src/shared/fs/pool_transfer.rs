//! A single file transfer on a blocking worker. The caller's buffer may be
//! thread-local; only the bounded staging allocation crosses threads.

use std::io::{self, Write as _};
use std::iter;
use std::os::unix::fs::FileExt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ruio_executor::blocking::BlockingHandle;

use super::{File, pool_poll::MAX_BUF, read_into_spare};
use crate::buf::{BufResult, IoBuf, IoBufMut};
use crate::io::readiness_op::Deadline;
use crate::io::readiness_portable::writable;
use crate::io::{AsyncRead, AsyncWrite};

#[derive(Debug)]
struct Transfer<'a, B, R> {
    file: &'a File,
    offset: Option<u64>,
    /// The buffer, until the transfer ends, with its job once it has one.
    active: Option<(B, Option<BlockingHandle<io::Result<R>>>)>,
    /// The limit on the transfer's wait, counted from its first poll.
    deadline: Deadline,
}

/// What a transfer's start comes to: the count of the bytes it moved at
/// once, or the job that is to move them.
enum Started<R> {
    Moved(usize),
    Job(BlockingHandle<io::Result<R>>),
}

// No reference or pin into the caller's buffer is retained by the worker.
impl<B, R> Unpin for Transfer<'_, B, R> {}

impl<'a, B, R> Transfer<'a, B, R> {
    fn new(file: &'a File, buf: B, offset: Option<u64>) -> Self {
        Self {
            file,
            offset,
            active: Some((buf, None)),
            deadline: Deadline::default(),
        }
    }

    fn timeout(&mut self, duration: Duration) {
        self.deadline.set(duration);
    }

    /// Starts the transfer with `start` when first polled, which is
    /// `Pending` only for want of a step of the task's budget, and waits
    /// within the deadline for its job, whose result `finish` makes the
    /// count of the bytes moved.
    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        start: impl FnOnce(&File, &mut Context<'_>, Option<u64>, &mut B) -> Poll<Started<R>>,
        finish: impl FnOnce(&File, &mut B, R) -> usize,
    ) -> Poll<BufResult<usize, B>> {
        let Self {
            file,
            offset,
            active,
            deadline,
        } = self;
        let moved = ready!(deadline.poll(cx, |cx| {
            let (buf, job) = active.as_mut().expect("polled after completion");
            let job = match job {
                Some(job) => job,
                None => match ready!(start(file, cx, *offset, buf)) {
                    Started::Moved(n) => return Poll::Ready(Ok(n)),
                    Started::Job(started) => job.insert(started),
                },
            };
            let done = ready!(Pin::new(job).poll(cx));
            let done = done.map_err(io::Error::other).and_then(|done| done);
            Poll::Ready(done.map(|done| finish(file, buf, done)))
        }));
        // Lets go of the job with the buffer: one that the deadline cut
        // short runs on, and its result goes nowhere.
        let (buf, _) = active.take().expect("polled after completion");
        Poll::Ready((moved, buf))
    }
}

/// A possibly short read. A timeout returns the original buffer; a worker
/// already submitted can still read and advance the shared position.
#[cfg_attr(
    ruio_epoll,
    doc = "
A read that the kernel can make without waiting, of what the page cache
holds, is made as the future is first polled, into the buffer itself,
and submits no job."
)]
#[must_use = "a file read does nothing until polled"]
#[derive(Debug)]
pub struct Read<'a, B>(Transfer<'a, B, Vec<u8>>);

impl<'a, B> Read<'a, B> {
    pub(super) fn new(file: &'a File, buf: B, offset: Option<u64>) -> Self {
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
            |file, cx, offset, buf| {
                let len = buf.bytes_total().min(MAX_BUF);
                // The buffer is asked for its room only if a read is made
                // into it here.
                let room = {
                    let buf = &mut *buf;
                    iter::once_with(move || &mut writable(buf)[..len])
                };
                if let Some(n) = ready!(file.poll_read_now(cx, room, offset)) {
                    // SAFETY: the read initialized this prefix of the buffer.
                    unsafe { buf.set_init(n.get()) };
                    return Poll::Ready(Started::Moved(n.get()));
                }
                let mut bytes = if len == 0 {
                    Vec::new()
                } else {
                    file.take_staging(len)
                };
                let inner = Arc::clone(&file.inner);
                Poll::Ready(Started::Job(crate::spawn_blocking(move || {
                    read_into_spare(&inner, &mut bytes, len, offset)?;
                    Ok(bytes)
                })))
            },
            |file, buf, bytes| {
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
                file.return_staging(bytes);
                n
            },
        )
    }
}

/// A possibly short write. A timeout returns the original buffer; the
/// worker may still write its staged bytes.
#[must_use = "a file write does nothing until polled"]
#[derive(Debug)]
pub struct Write<'a, B>(Transfer<'a, B, (usize, Vec<u8>)>);

impl<'a, B> Write<'a, B> {
    pub(super) fn new(file: &'a File, buf: B, offset: Option<u64>) -> Self {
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
            |file, _, offset, buf| {
                let bytes = file.stage_bytes(buf, MAX_BUF);
                let inner = Arc::clone(&file.inner);
                Poll::Ready(Started::Job(crate::spawn_blocking(move || {
                    let n = match offset {
                        Some(at) => inner.write_at(&bytes, at),
                        None => (&*inner).write(&bytes),
                    }?;
                    Ok((n, bytes))
                })))
            },
            |file, _, (n, bytes)| {
                file.return_staging(bytes);
                n
            },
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
