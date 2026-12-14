use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use ruio_kqueue::Interest;

use crate::buf::{BufResult, IoBuf, IoBufMut};
use crate::io::pipe::PipeWrites;
use crate::io::readiness_op::MAX_BYTES;
use crate::io::readiness_portable::{
    Portable, Wait, initialized, interrupted, iov_batch, writable,
};
use crate::io::{AsyncRead, AsyncWrite};

#[derive(Debug)]
struct Pipe {
    // Cancel a retained poll wait before dropping the descriptor.
    wait: Wait,
    fd: Portable<OwnedFd>,
}

impl Pipe {
    fn new(fd: OwnedFd) -> io::Result<Self> {
        // The standard library supplied a parent pipe end, so there's no
        // need to classify the descriptor or inspect the child's end.
        set_nonblocking(&fd, true)?;
        Ok(Self {
            wait: Wait::default(),
            fd: Portable::new(fd),
        })
    }

    fn into_owned_fd(self) -> OwnedFd {
        let Self { wait, fd } = self;
        drop(wait);
        let fd = fd.into_inner();
        let _ = set_nonblocking(&fd, false);
        fd
    }
}

fn set_nonblocking(fd: &OwnedFd, on: bool) -> io::Result<()> {
    let on = libc::c_int::from(on);
    interrupted(|| {
        // SAFETY: the descriptor is open and FIONBIO reads one c_int.
        if unsafe { libc::ioctl(fd.as_raw_fd(), libc::FIONBIO, &raw const on) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    })
}

fn count(n: libc::ssize_t) -> io::Result<usize> {
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

fn read(fd: BorrowedFd<'_>, buf: &mut [MaybeUninit<u8>]) -> io::Result<usize> {
    if buf.is_empty() {
        return Ok(0);
    }
    let len = buf.len().min(MAX_BYTES);
    // SAFETY: the descriptor is open and buf is exclusively writable for
    // len bytes. The kernel retains no pointer after the call.
    count(unsafe { libc::read(fd.as_raw_fd(), buf.as_mut_ptr().cast(), len) })
}

fn write(fd: BorrowedFd<'_>, writes: &PipeWrites, buf: &[u8]) -> io::Result<usize> {
    if buf.is_empty() {
        return Ok(0);
    }
    let len = buf.len().min(MAX_BYTES);
    writes.run(|| {
        // SAFETY: the descriptor is open and buf is initialized for len bytes.
        count(unsafe { libc::write(fd.as_raw_fd(), buf.as_ptr().cast(), len) })
    })
}

fn write_vectored(
    fd: BorrowedFd<'_>,
    writes: &PipeWrites,
    bufs: &[IoSlice<'_>],
) -> io::Result<usize> {
    if bufs.is_empty() {
        return Ok(0);
    }
    let len = bufs.len() as libc::c_int;
    writes.run(|| {
        // SAFETY: IoSlice has iovec's layout on Unix, and iov_batch limited
        // the number of slices. Each slice is readable throughout the call.
        count(unsafe { libc::writev(fd.as_raw_fd(), bufs.as_ptr().cast(), len) })
    })
}

fn poll_read(
    fd: &Portable<OwnedFd>,
    cx: &mut Context<'_>,
    wait: &mut Wait,
    buf: &mut [MaybeUninit<u8>],
) -> Poll<io::Result<usize>> {
    let len = buf.len().min(MAX_BYTES);
    if len == 0 {
        *wait = Wait::default();
        return Poll::Ready(Ok(0));
    }
    fd.poll_transfer(
        cx,
        wait,
        Interest::Readable,
        || len,
        || read(fd.as_fd(), buf),
    )
}

fn poll_write(
    fd: &Portable<OwnedFd>,
    writes: &PipeWrites,
    cx: &mut Context<'_>,
    wait: &mut Wait,
    buf: &[u8],
) -> Poll<io::Result<usize>> {
    if buf.is_empty() {
        *wait = Wait::default();
        return Poll::Ready(Ok(0));
    }
    fd.poll_transfer(
        cx,
        wait,
        Interest::Writable,
        || buf.len().min(MAX_BYTES),
        || write(fd.as_fd(), writes, buf),
    )
}

/// The nonblocking parent end of a child's standard input.
#[derive(Debug)]
pub struct ChildStdin(Pipe, PipeWrites);

impl ChildStdin {
    /// Writes as much of the owned buffer as the pipe accepts, waiting for
    /// room if needed, and returns the buffer even on error.
    pub fn write<B: IoBuf>(&self, buf: B) -> PipeWrite<'_, B> {
        PipeWrite(Transfer::new(&self.0.fd, buf), &self.1)
    }

    /// Writes from `buf`, retaining no bytes if it has to wait.
    pub fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        poll_write(&self.0.fd, &self.1, cx, &mut self.0.wait, buf)
    }

    /// Writes from several slices in order, as far as the pipe has room.
    pub fn poll_write_vectored(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let bufs = iov_batch(bufs);
        if bufs.is_empty() {
            self.0.wait = Wait::default();
            return Poll::Ready(Ok(0));
        }
        let fd = &self.0.fd;
        fd.poll_transfer(
            cx,
            &mut self.0.wait,
            Interest::Writable,
            || {
                bufs.iter()
                    .fold(0usize, |len, buf| len.saturating_add(buf.len()))
            },
            || write_vectored(fd.as_fd(), &self.1, bufs),
        )
    }

    /// Writes without a wait. Returns `WouldBlock` on a full pipe and
    /// `BrokenPipe` once the reading end closes.
    pub fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
        interrupted(|| write(self.as_fd(), &self.1, buf))
    }

    /// Writes from several slices in order, without a wait.
    pub fn try_write_vectored(&self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        let bufs = iov_batch(bufs);
        interrupted(|| write_vectored(self.as_fd(), &self.1, bufs))
    }

    /// Waits until a write is worth retrying, including on hangup.
    pub async fn writable(&self) -> io::Result<()> {
        self.0.fd.readiness(Interest::Writable).await
    }
}

impl AsyncWrite for ChildStdin {
    type Write<'a, B: IoBuf> = PipeWrite<'a, B>;

    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        self.write(buf)
    }
}

/// Adopts the anonymous pipe returned by the standard library.
impl TryFrom<std::process::ChildStdin> for ChildStdin {
    type Error = io::Error;

    fn try_from(stdin: std::process::ChildStdin) -> io::Result<Self> {
        let fd = OwnedFd::from(stdin);
        let writes = interrupted(|| PipeWrites::new(fd.as_fd()))?;
        Ok(Self(Pipe::new(fd)?, writes))
    }
}

macro_rules! reader {
    ($doc:literal, $ty:ident) => {
        #[doc = $doc]
        #[derive(Debug)]
        pub struct $ty(Pipe);

        impl $ty {
            /// Reads into the owned buffer, returning it even on error.
            /// A zero-length read into a nonempty buffer marks EOF.
            pub fn read<B: IoBufMut>(&self, buf: B) -> PipeRead<'_, B> {
                PipeRead(Transfer::new(&self.0.fd, buf))
            }

            /// Reads into `buf`, initializing the returned prefix.
            pub fn poll_read(
                &mut self,
                cx: &mut Context<'_>,
                buf: &mut [MaybeUninit<u8>],
            ) -> Poll<io::Result<usize>> {
                poll_read(&self.0.fd, cx, &mut self.0.wait, buf)
            }

            /// Reads without a wait, returning `WouldBlock` if no data
            /// is available yet and zero at EOF.
            pub fn try_read(&self, buf: &mut [u8]) -> io::Result<usize> {
                // SAFETY: read only writes initialized bytes, so all bytes
                // of buf stay initialized even on short reads or errors.
                let buf = unsafe { &mut *(std::ptr::from_mut(buf) as *mut [MaybeUninit<u8>]) };
                interrupted(|| read(self.as_fd(), buf))
            }

            /// Waits until a read is worth retrying, including at EOF.
            pub async fn readable(&self) -> io::Result<()> {
                self.0.fd.readiness(Interest::Readable).await
            }
        }

        impl AsyncRead for $ty {
            type Read<'a, B: IoBufMut> = PipeRead<'a, B>;

            fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
                self.read(buf)
            }
        }

        /// Adopts the anonymous pipe returned by the standard library.
        impl TryFrom<std::process::$ty> for $ty {
            type Error = io::Error;

            fn try_from(pipe: std::process::$ty) -> io::Result<Self> {
                Pipe::new(pipe.into()).map(Self)
            }
        }
    };
}

reader!(
    "The nonblocking parent end of a child's standard output.",
    ChildStdout
);
reader!(
    "The nonblocking parent end of a child's standard error.",
    ChildStderr
);

macro_rules! descriptor {
    ($($ty:ident),+ $(,)?) => {$(
        impl $ty {
            /// Returns the pipe descriptor. Blocking mode is restored on
            /// a best-effort basis after cancelling any retained wait
            /// and registration.
            pub fn into_owned_fd(self) -> OwnedFd {
                self.0.into_owned_fd()
            }
        }

        impl AsFd for $ty {
            fn as_fd(&self) -> BorrowedFd<'_> {
                self.0.fd.as_fd()
            }
        }

        impl AsRawFd for $ty {
            fn as_raw_fd(&self) -> RawFd {
                self.as_fd().as_raw_fd()
            }
        }
    )+};
}

descriptor!(ChildStdin, ChildStdout, ChildStderr);

#[derive(Debug)]
struct Transfer<'a, B> {
    fd: &'a Portable<OwnedFd>,
    wait: Wait,
    buf: Option<B>,
}

// The pipe never borrows the buffer across a readiness wait.
impl<B> Unpin for Transfer<'_, B> {}

impl<'a, B> Transfer<'a, B> {
    fn new(fd: &'a Portable<OwnedFd>, buf: B) -> Self {
        Self {
            fd,
            wait: Wait::default(),
            buf: Some(buf),
        }
    }

    fn finish(&mut self, result: io::Result<usize>) -> Poll<BufResult<usize, B>> {
        self.wait = Wait::default();
        Poll::Ready((result, self.buf.take().expect("polled after completion")))
    }
}

/// A possibly short owned-buffer read from a child pipe.
#[derive(Debug)]
#[must_use = "a read does nothing until polled"]
pub struct PipeRead<'a, B>(Transfer<'a, B>);

impl<B: IoBufMut> Future for PipeRead<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let op = &mut self.get_mut().0;
        let buf = op.buf.as_mut().expect("polled after completion");
        let result = ready!(poll_read(op.fd, cx, &mut op.wait, writable(buf)));
        if let Ok(n) = result {
            // SAFETY: the read initialized exactly this prefix of buf.
            unsafe { buf.set_init(n) };
        }
        op.finish(result)
    }
}

/// A possibly short owned-buffer write to a child pipe.
#[derive(Debug)]
#[must_use = "a write does nothing until polled"]
pub struct PipeWrite<'a, B>(Transfer<'a, B>, &'a PipeWrites);

impl<B: IoBuf> Future for PipeWrite<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self(op, writes) = self.get_mut();
        let buf = op.buf.as_ref().expect("polled after completion");
        let result = ready!(poll_write(
            op.fd,
            writes,
            cx,
            &mut op.wait,
            initialized(buf)
        ));
        op.finish(result)
    }
}
