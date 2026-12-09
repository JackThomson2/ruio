//! Scalar transfers, built as a child of each backend's `nonblocking`
//! module so the futures use its concrete I/O and wait types.

use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::slice;
use std::task::{Context, Poll, ready};

use super::{Nonblocking, READABLE, WRITABLE, Wait};
use crate::buf::{BufResult, IoBuf, IoBufMut};

impl Nonblocking {
    /// Reads into `buf`, up to its capacity, what has arrived, waiting for
    /// more if nothing has arrived; 0 bytes at the end.
    #[inline]
    pub(crate) fn read<B: IoBufMut>(&self, buf: B) -> PortableRead<'_, B> {
        PortableRead {
            io: self,
            buf: Some(buf),
            wait: Wait::new(),
        }
    }

    /// Writes `buf`'s initialized bytes, or as many as there is room for,
    /// waiting for room if there is none.
    #[inline]
    pub(crate) fn write<B: IoBuf>(&self, buf: B) -> PortableWrite<'_, B> {
        PortableWrite {
            io: self,
            buf: Some(buf),
            wait: Wait::new(),
        }
    }

    /// Reads until `buf` is full, with as many reads as it takes, waiting
    /// whenever nothing has arrived.
    #[inline]
    pub(crate) fn read_exact<B: IoBufMut>(&self, buf: B) -> PortableReadExact<'_, B> {
        PortableReadExact {
            io: self,
            buf: Some(buf),
            done: 0,
            wait: Wait::new(),
        }
    }

    /// Writes all of `buf`'s initialized bytes, with as many writes as it
    /// takes, waiting for room whenever there is none.
    #[inline]
    pub(crate) fn write_all<B: IoBuf>(&self, buf: B) -> PortableWriteAll<'_, B> {
        PortableWriteAll {
            io: self,
            buf: Some(buf),
            done: 0,
            wait: Wait::new(),
        }
    }
}

/// A read made at once, waiting if nothing has arrived: made by the `read`
/// of the portable sockets and of a child's standard output and error.
/// The output is how many bytes were read, 0 at the end, and the buffer,
/// of which that many are then initialized from its start.
///
/// It spends a step of the task's budget ([`crate::coop`]) when it reads.
/// Dropped while it waits, it takes no bytes from the socket or pipe.
#[cfg_attr(
    target_os = "linux",
    doc = "
It waits on the foreign reactor where the thread is one of its, and
otherwise on the local or foreign ring where a
[`PortableOp`](ruio_driver::PortableOp) first polled on the same thread
would. If no backend takes the wait, it fails with `ENOSYS`, whose kind
is [`io::ErrorKind::Unsupported`].
"
)]
#[cfg_attr(
    windows,
    doc = "
Off-runtime, a socket prefers a foreign reactor that takes its wait.
Otherwise it waits on the local or designated foreign completion port.
A pipe waits on that port for the operation it owns to complete; dropping
the future does not cancel the pipe's read in flight. With neither a local
nor a suitable foreign backend the wait fails with
[`io::ErrorKind::Unsupported`].
"
)]
///
/// # Panics
///
/// If polled after it completed.
#[must_use = "a read does nothing until polled"]
pub struct PortableRead<'a, B> {
    io: &'a Nonblocking,
    /// Taken as the read completes.
    buf: Option<B>,
    /// The wait for something to read, once nothing was found.
    wait: Wait,
}

impl<B: IoBufMut> Future for PortableRead<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let buf = this
            .buf
            .as_mut()
            .expect("`PortableRead` polled after it completed");
        let room = buf.bytes_total();
        // SAFETY: the buffer has room for `bytes_total` bytes from its
        // pointer, which the slice borrows, mutably, for no longer than the
        // buffer is borrowed; the read writes none but initialized bytes.
        let into = unsafe { slice::from_raw_parts_mut(buf.stable_mut_ptr().cast(), room) };
        let read = ready!(this.io.poll_read(cx, into, &mut this.wait));
        let mut buf = this.buf.take().expect("taken once, as the read completes");
        Poll::Ready(match read {
            Ok(read) => {
                let read = read.min(room);
                // SAFETY: the read initialized the first `read` bytes.
                unsafe { buf.set_init(read) };
                (Ok(read), buf)
            }
            Err(err) => (Err(err), buf),
        })
    }
}

// Nothing is pinned: the buffer is only ever moved.
impl<B> Unpin for PortableRead<'_, B> {}

impl<B> fmt::Debug for PortableRead<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PortableRead")
            .field("io", &self.io)
            .field("wait", &self.wait)
            .finish_non_exhaustive()
    }
}

/// A write made at once, waiting if there is no room: made by the `write`
/// of the portable sockets and of a child's standard input. The output is
/// how many bytes were written, and the buffer.
///
/// It spends a step of the task's budget ([`crate::coop`]) when it writes.
/// Dropped while it waits, it has written none of its buffer. Its wait
/// runs as [`PortableRead`]'s does.
#[cfg_attr(
    windows,
    doc = "
For a child's pipe, a successful write hands the bytes to the pipe's
operation in flight; it does not wait for that operation to complete.
"
)]
///
/// # Panics
///
/// If polled after it completed.
#[must_use = "a write does nothing until polled"]
pub struct PortableWrite<'a, B> {
    io: &'a Nonblocking,
    /// Taken as the write completes.
    buf: Option<B>,
    /// The wait for room, once there was none.
    wait: Wait,
}

impl<B: IoBuf> Future for PortableWrite<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let buf = this
            .buf
            .as_ref()
            .expect("`PortableWrite` polled after it completed");
        // SAFETY: the buffer's first `bytes_init` bytes from its pointer are
        // initialized, which the slice borrows for no longer than the buffer
        // is borrowed.
        let from = unsafe { slice::from_raw_parts(buf.stable_ptr(), buf.bytes_init()) };
        let written = ready!(this.io.poll_write(cx, from, &mut this.wait));
        let buf = this.buf.take().expect("taken once, as the write completes");
        Poll::Ready((written, buf))
    }
}

// Nothing is pinned: the buffer is only ever moved.
impl<B> Unpin for PortableWrite<'_, B> {}

impl<B> fmt::Debug for PortableWrite<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PortableWrite")
            .field("io", &self.io)
            .field("wait", &self.wait)
            .finish_non_exhaustive()
    }
}

/// A read that fills a whole buffer, with as many reads as it takes,
/// waiting when nothing has arrived: made by the `read_exact` of the
/// portable sockets.
///
/// The read fills the buffer from its start, up to its
/// [`bytes_total`](IoBuf::bytes_total). The output is the buffer, and
/// `Ok(())` once it is full, or the error that stopped the read:
/// [`io::ErrorKind::UnexpectedEof`] if the stream ended first. Each
/// successful read marks the bytes it has read so far initialized.
///
/// It is `Send` if the buffer is `Send`, and `Sync` if the buffer is
/// `Sync`, as is [`PortableWriteAll`]. Its waits run as [`PortableRead`]'s
/// do. Dropping it part way does not undo earlier reads.
///
/// # Panics
///
/// If polled after it completed.
#[must_use = "a read does nothing until polled"]
pub struct PortableReadExact<'a, B> {
    io: &'a Nonblocking,
    /// Taken as the read completes.
    buf: Option<B>,
    /// How many bytes have been read.
    done: usize,
    /// The wait for something to read, once nothing was found.
    wait: Wait,
}

impl<B: IoBufMut> Future for PortableReadExact<'_, B> {
    type Output = BufResult<(), B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let buf = this
            .buf
            .as_mut()
            .expect("`PortableReadExact` polled after it completed");
        let total = buf.bytes_total();
        let mut failed = None;
        while this.done < total {
            // SAFETY: `done` is less than `total`, so the pointer stays in the
            // buffer's room.
            let start = unsafe { buf.stable_mut_ptr().add(this.done) };
            // SAFETY: the buffer has room for `total` bytes from its pointer,
            // of which the slice borrows those past `done`, mutably, for no
            // longer than the buffer is borrowed; the read writes none but
            // initialized bytes.
            let into = unsafe { slice::from_raw_parts_mut(start.cast(), total - this.done) };
            let len = into.len();
            let read = ready!(
                this.io
                    .poll_transfer(cx, READABLE, &mut this.wait, len, |io| io.try_read(into))
            );
            match read {
                Ok(0) => {
                    failed = Some(io::ErrorKind::UnexpectedEof.into());
                    break;
                }
                Ok(read) => {
                    this.done += read.min(total - this.done);
                    // SAFETY: the reads initialized the first `done` bytes.
                    unsafe { buf.set_init(this.done) };
                }
                Err(err) => {
                    failed = Some(err);
                    break;
                }
            }
        }
        let buf = this.buf.take().expect("taken once, as the read completes");
        Poll::Ready((failed.map_or(Ok(()), Err), buf))
    }
}

// Nothing is pinned: the buffer is only ever moved.
impl<B> Unpin for PortableReadExact<'_, B> {}

impl<B> fmt::Debug for PortableReadExact<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PortableReadExact")
            .field("io", &self.io)
            .field("done", &self.done)
            .field("wait", &self.wait)
            .finish_non_exhaustive()
    }
}

/// A write of all of a buffer's initialized bytes, with as many writes as
/// it takes, waiting when there is no room: made by the `write_all` of the
/// portable sockets. The output is the buffer and the result of the
/// writes: a write that writes nothing fails with [`io::ErrorKind::WriteZero`].
///
/// Its waits run as [`PortableRead`]'s do. Dropping it part way does not
/// undo earlier writes.
///
/// # Panics
///
/// If polled after it completed.
#[must_use = "a write does nothing until polled"]
pub struct PortableWriteAll<'a, B> {
    io: &'a Nonblocking,
    /// Taken as the write completes.
    buf: Option<B>,
    /// How many bytes have been written.
    done: usize,
    /// The wait for room, once there was none.
    wait: Wait,
}

impl<B: IoBuf> Future for PortableWriteAll<'_, B> {
    type Output = BufResult<(), B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let buf = this
            .buf
            .as_ref()
            .expect("`PortableWriteAll` polled after it completed");
        let total = buf.bytes_init();
        let mut failed = None;
        while this.done < total {
            // SAFETY: `done` is less than `total`, so the pointer stays in the
            // buffer's initialized bytes.
            let start = unsafe { buf.stable_ptr().add(this.done) };
            // SAFETY: the buffer's first `total` bytes from its pointer are
            // initialized, of which the slice borrows those past `done` for no
            // longer than the buffer is borrowed.
            let from = unsafe { slice::from_raw_parts(start, total - this.done) };
            let written =
                ready!(
                    this.io
                        .poll_transfer(cx, WRITABLE, &mut this.wait, from.len(), |io| io
                            .try_write(from))
                );
            match written {
                Ok(0) => {
                    failed = Some(io::ErrorKind::WriteZero.into());
                    break;
                }
                Ok(written) => this.done += written,
                Err(err) => {
                    failed = Some(err);
                    break;
                }
            }
        }
        let buf = this.buf.take().expect("taken once, as the write completes");
        Poll::Ready((failed.map_or(Ok(()), Err), buf))
    }
}

// Nothing is pinned: the buffer is only ever moved.
impl<B> Unpin for PortableWriteAll<'_, B> {}

impl<B> fmt::Debug for PortableWriteAll<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PortableWriteAll")
            .field("io", &self.io)
            .field("done", &self.done)
            .field("wait", &self.wait)
            .finish_non_exhaustive()
    }
}
