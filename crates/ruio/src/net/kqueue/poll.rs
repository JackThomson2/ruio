use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
use std::net::Shutdown;
use std::task::{Context, Poll};

use ruio_kqueue::{Readiness, Registration};
use socket2::SockRef;

use super::{TcpStream, UnixStream, poll_retry};

mod sealed {
    use super::*;

    pub trait Socket {
        fn registration(&self) -> &Registration;
    }

    impl Socket for TcpStream {
        fn registration(&self) -> &Registration {
            &self.0
        }
    }

    impl Socket for UnixStream {
        fn registration(&self) -> &Registration {
            &self.0
        }
    }
}

/// A local stream socket that can be polled with borrowed buffers.
/// This trait is sealed.
pub trait StreamSocket: sealed::Socket + Unpin {}

impl StreamSocket for TcpStream {}
impl StreamSocket for UnixStream {}

/// Borrowed-buffer I/O on a local stream. Each direction keeps only its
/// readiness wait across `Pending`, never the caller's buffer. Dropping the
/// wrapper cancels both waits. No bytes are staged for a later write.
#[derive(Debug)]
pub struct PollStream<S> {
    stream: S,
    read: Option<Readiness>,
    write: Option<Readiness>,
    write_closed: bool,
}

pub(super) fn recv(
    registration: &Registration,
    wait: &mut Option<Readiness>,
    cx: &mut Context<'_>,
    dst: &mut [MaybeUninit<u8>],
) -> Poll<io::Result<usize>> {
    if dst.is_empty() {
        return Poll::Ready(Ok(0));
    }
    poll_retry(cx, wait, registration, Registration::readable, || {
        SockRef::from(registration).recv(dst)
    })
}

impl<S: StreamSocket> PollStream<S> {
    /// Takes ownership without duplicating or re-registering the descriptor.
    pub fn new(stream: S) -> Self {
        Self {
            stream,
            read: None,
            write: None,
            write_closed: false,
        }
    }

    /// The stream. Concurrent reads or writes on it compete with the wrapper
    /// for the same data and the same readiness registration.
    pub fn get_ref(&self) -> &S {
        &self.stream
    }

    /// Reads directly into `dst`, initializing exactly the prefix reported.
    pub fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        dst: &mut [MaybeUninit<u8>],
    ) -> Poll<io::Result<usize>> {
        recv(self.stream.registration(), &mut self.read, cx, dst)
    }

    /// Sends directly from `bufs`. A short write reports only the bytes the
    /// socket accepted; `Pending` has sent none.
    pub fn poll_write_vectored(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let Some(first) = bufs.iter().position(|buf| !buf.is_empty()) else {
            return Poll::Ready(Ok(0));
        };
        if self.write_closed {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        let bufs = &bufs[first..];
        let bufs = &bufs[..bufs.len().min(libc::IOV_MAX as usize)];
        let reg = self.stream.registration();
        poll_retry(cx, &mut self.write, reg, Registration::writable, || {
            SockRef::from(reg).send_vectored_with_flags(bufs, libc::MSG_NOSIGNAL)
        })
    }

    /// Shuts down the writing half, cancelling an outstanding write wait.
    /// There is nothing to flush, and reads remain usable.
    pub fn shutdown_write(&mut self) -> io::Result<()> {
        if !self.write_closed {
            SockRef::from(self.stream.registration()).shutdown(Shutdown::Write)?;
            self.write = None;
            self.write_closed = true;
        }
        Ok(())
    }
}
