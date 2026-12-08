use std::cell::{Cell, OnceCell};
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use ruio_kqueue::{Readiness, Registration};

use super::descriptor::{is_pipe, kind};
use super::kqueue_op::{MAX_BYTES, Operation, poll_retry};
use super::{AsyncFd, AsyncRead, AsyncWrite};
use crate::buf::{BufResult, IoBuf, IoBufMut};

// Darwin <sys/fcntl.h>; not in the locked libc.
const F_SETNOSIGPIPE: libc::c_int = 73;

#[derive(Debug)]
enum Kind {
    Socket,
    Device,
    Pipe { no_sigpipe: Cell<bool> },
}

impl Kind {
    fn classify(fd: BorrowedFd<'_>) -> io::Result<Option<Self>> {
        Ok(match kind(fd)? {
            libc::S_IFSOCK => Some(Self::Socket),
            libc::S_IFCHR => Some(Self::Device),
            libc::S_IFIFO if is_pipe(fd)? => Some(Self::Pipe {
                no_sigpipe: Cell::new(false),
            }),
            _ => None,
        })
    }

    fn write<B: IoBuf>(&self, fd: BorrowedFd<'_>, buf: &B, len: usize) -> io::Result<usize> {
        let fd = fd.as_raw_fd();
        let src = buf.stable_ptr().cast();
        let n = match self {
            // SAFETY: `fd` is a live nonblocking socket and `src` points
            // to at least `len` initialized bytes for this call.
            Self::Socket => unsafe { libc::send(fd, src, len, libc::MSG_NOSIGNAL) },
            // SAFETY: the character device is open in nonblocking mode,
            // and the buffer holds len initialized bytes.
            Self::Device => unsafe { libc::write(fd, src, len) },
            Self::Pipe { no_sigpipe } => {
                if !no_sigpipe.get() {
                    // SAFETY: Sets a flag on the live pipe description.
                    let result = unsafe { libc::fcntl(fd, F_SETNOSIGPIPE, 1) };
                    if result == -1 {
                        return Err(io::Error::last_os_error());
                    }
                    no_sigpipe.set(true);
                }
                // SAFETY: `fd` is a live nonblocking pipe and `src` points
                // to at least `len` initialized bytes for this call.
                unsafe { libc::write(fd, src, len) }
            }
        };
        count(n)
    }
}

fn count(n: libc::ssize_t) -> io::Result<usize> {
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

// An initialized None records an unsupported kind. The cache describes the
// registration's duplicate, which cannot be replaced while the cache lives.
#[derive(Debug, Default)]
pub(super) struct Descriptor(OnceCell<Option<Kind>>);

impl Descriptor {
    fn kind(&self, fd: BorrowedFd<'_>) -> io::Result<&Kind> {
        let kind = match self.0.get() {
            Some(kind) => kind,
            None => {
                let kind = Kind::classify(fd)?;
                self.0.get_or_init(|| kind)
            }
        };
        kind.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "owned I/O requires a socket, anonymous pipe, or nonblocking character device",
            )
        })
    }
}

#[derive(Debug)]
struct Transfer<'a, B> {
    op: Operation<'a, B>,
    descriptor: &'a Descriptor,
}

impl<'a, B> Transfer<'a, B> {
    fn new<T: AsFd>(fd: &'a AsyncFd<T>, buf: B) -> Self {
        Self {
            op: Operation::new(&fd.registration, buf),
            descriptor: &fd.descriptor,
        }
    }

    fn timeout(&mut self, duration: Duration) {
        self.op.timeout(duration);
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        interest: fn(&Registration) -> Readiness,
        len: impl FnOnce(&B) -> usize,
        mut syscall: impl FnMut(&Kind, BorrowedFd<'_>, &mut B, usize) -> io::Result<usize>,
    ) -> Poll<BufResult<usize, B>> {
        let Self { op, descriptor } = self;
        op.poll(cx, |cx, reg, wait, buf| {
            let len = len(buf).min(MAX_BYTES);
            if len == 0 {
                return Poll::Ready(Ok(0));
            }
            let fd = reg.as_fd();
            poll_retry(cx, wait, reg, interest, || {
                syscall(descriptor.kind(fd)?, fd, buf, len)
            })
        })
    }
}

/// A possibly short read from an [`AsyncFd`], made by [`AsyncRead::read`].
/// Reads into the start of the buffer, returning it on success or error.
/// An empty buffer consumes nothing. Dropping the future cancels its wait.
#[must_use = "a read does nothing until polled"]
#[derive(Debug)]
pub struct FdRead<'a, B>(Transfer<'a, B>);

impl<B> FdRead<'_, B> {
    /// Bounds the read from its first poll, returning the buffer on timeout.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.0.timeout(duration);
        self
    }
}

impl<B: IoBufMut> Future for FdRead<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().0.poll(
            cx,
            Registration::readable,
            IoBuf::bytes_total,
            |_, fd, buf, len| {
                let dst = buf.stable_mut_ptr().cast();
                // SAFETY: `fd` is a live nonblocking descriptor;
                // `buf` provides at least `len` writable bytes.
                let n = count(unsafe { libc::read(fd.as_raw_fd(), dst, len) })?;
                // SAFETY: read initialized exactly the first `n` bytes.
                unsafe { buf.set_init(n) };
                Ok(n)
            },
        )
    }
}

/// A possibly short write to an [`AsyncFd`], made by [`AsyncWrite::write`].
/// Returns the original buffer on success or error. An empty buffer sends
/// nothing. Dropping the future cancels its wait.
#[must_use = "a write does nothing until polled"]
#[derive(Debug)]
pub struct FdWrite<'a, B>(Transfer<'a, B>);

impl<B> FdWrite<'_, B> {
    /// Bounds the write from its first poll, returning the buffer on timeout.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.0.timeout(duration);
        self
    }
}

impl<B: IoBuf> Future for FdWrite<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().0.poll(
            cx,
            Registration::writable,
            IoBuf::bytes_init,
            |kind, fd, buf, len| kind.write(fd, buf, len),
        )
    }
}

impl<T: AsFd> AsyncRead for AsyncFd<T> {
    type Read<'a, B: IoBufMut>
        = FdRead<'a, B>
    where
        Self: 'a;

    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        FdRead(Transfer::new(self, buf))
    }
}

impl<T: AsFd> AsyncWrite for AsyncFd<T> {
    type Write<'a, B: IoBuf>
        = FdWrite<'a, B>
    where
        Self: 'a;

    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        FdWrite(Transfer::new(self, buf))
    }
}
