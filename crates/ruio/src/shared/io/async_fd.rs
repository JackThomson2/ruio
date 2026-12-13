use std::cell::OnceCell;
use std::future::poll_fn;
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use super::descriptor::{self, DescriptorKind};
use super::engine::{Interest, Registration};
use super::pipe::PipeWrites;
use super::readiness_op::{MAX_BYTES, Operation, poll_retry};
use super::{AsyncRead, AsyncWrite, current, portable};
use crate::buf::{BufResult, IoBuf, IoBufMut};

/// A nonblocking descriptor registered with the current runtime. Registration
/// duplicates the descriptor once; do not replace the inner descriptor or
/// change its blocking mode while registered. Wait support depends on the
/// descriptor and is checked when a wait is polled.
///
/// Readiness is a hint to retry I/O, not an event mask. One read and one
/// write wait can be pending together; another wait in the same direction
/// fails with `AlreadyExists`. Dropping a pending wait cancels it.
///
/// [`AsyncRead`] and [`AsyncWrite`] transfer owned buffers on sockets,
/// pipes and character devices that honor nonblocking I/O. Named FIFOs are
/// supported only on Linux. Transfers wait for readiness only when the
/// syscall would block; the kernel never borrows the buffer across a wait.
/// Other descriptor types return `Unsupported` for nonempty transfers.
///
/// Pipe I/O enables `F_SETNOSIGPIPE` when supported. This flag also
/// applies to duplicates, including the descriptor returned by
/// [`into_inner`](Self::into_inner); do not clear it while registered.
/// Without that flag, writes require the process to keep `SIGPIPE` ignored.
#[derive(Debug)]
pub struct AsyncFd<T> {
    inner: T,
    registration: Registration,
    descriptor: Descriptor,
}

impl<T: AsFd> AsyncFd<T> {
    /// Registers `inner` without changing its flags. Fails outside a runtime
    /// or if `inner` does not have `O_NONBLOCK` set.
    pub fn new(inner: T) -> io::Result<Self> {
        let handle = current()?;
        descriptor::nonblocking(inner.as_fd())?;
        let registration = handle.register(inner.as_fd())?;
        Ok(Self {
            inner,
            registration,
            descriptor: Default::default(),
        })
    }

    /// Borrows the registered descriptor for nonblocking I/O.
    pub fn get_ref(&self) -> &T {
        &self.inner
    }

    /// Returns the original descriptor, still nonblocking.
    pub fn into_inner(self) -> T {
        self.inner
    }

    /// Waits until a read is worth retrying, including at EOF.
    pub async fn readable(&self) -> io::Result<()> {
        self.registration.readable().await
    }

    /// Waits until a write is worth retrying, including on socket errors.
    pub async fn writable(&self) -> io::Result<()> {
        self.registration.writable().await
    }

    /// Makes `f`, a nonblocking call on the descriptor in the direction of
    /// `interest`, [`READABLE`](portable::Interest::READABLE) or
    /// [`WRITABLE`](portable::Interest::WRITABLE), until it does not fail
    /// with [`WouldBlock`](io::ErrorKind::WouldBlock) or
    /// [`Interrupted`](io::ErrorKind::Interrupted), and gives what it
    /// returns.
    ///
    /// A [`readable`](Self::readable) wait asks the kernel anew each time.
    /// This waits instead on the readiness the registration keeps: `f` is
    /// not called while a read is known to block, and once the descriptor
    /// is watched for reads, waiting on it asks nothing of the kernel. So
    /// `f` must fail with `WouldBlock` when its call would block, as the
    /// call itself does, which records that the descriptor would.
    ///
    /// # Errors
    ///
    /// What `f` returns, or what the wait reports. Any other interest is
    /// `Unsupported`.
    pub async fn async_io<R>(
        &self,
        interest: portable::Interest,
        mut f: impl FnMut(&T) -> io::Result<R>,
    ) -> io::Result<R> {
        let interest = if interest == portable::Interest::READABLE {
            Interest::Readable
        } else if interest == portable::Interest::WRITABLE {
            Interest::Writable
        } else {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "async_io waits in one direction, READABLE or WRITABLE",
            ));
        };
        let mut wait = None;
        poll_fn(|cx| {
            poll_retry(cx, &mut wait, &self.registration, interest, || {
                f(&self.inner)
            })
        })
        .await
    }
}

#[derive(Debug)]
enum Kind {
    Socket,
    Device,
    Pipe(PipeWrites),
}

impl Kind {
    fn classify(fd: BorrowedFd<'_>) -> io::Result<Option<Self>> {
        Ok(match DescriptorKind::of(fd)? {
            DescriptorKind::Socket => Some(Self::Socket),
            DescriptorKind::CharacterDevice => Some(Self::Device),
            DescriptorKind::Pipe => Some(Self::Pipe(PipeWrites::new(fd)?)),
            #[cfg(ruio_kqueue)]
            DescriptorKind::Kqueue => None,
            #[cfg(ruio_epoll)]
            DescriptorKind::Anonymous => None,
            DescriptorKind::Other => None,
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
            Self::Pipe(writes) => {
                return writes.run(|| {
                    // SAFETY: `fd` is a live nonblocking pipe and `src` points
                    // to at least `len` initialized bytes for this call.
                    count(unsafe { libc::write(fd, src, len) })
                });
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
struct Descriptor(OnceCell<Option<Kind>>);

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
                "owned I/O requires a socket, pipe, or nonblocking character device",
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
        interest: Interest,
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
            Interest::Readable,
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
            Interest::Writable,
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
