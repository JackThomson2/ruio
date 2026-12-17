use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
use std::net::Shutdown;
use std::rc::Rc;
use std::task::{Context, Poll, Waker, ready};

use super::engine::{Interest, Readiness, Registration};
use socket2::SockRef;

use super::{TcpStream, UnixStream, poll_retry, stream::recv_stream};

mod sealed {
    use super::*;

    pub trait Socket {
        fn registration(&self) -> &Registration;
        fn poll_done(
            &self,
            cx: &mut Context<'_>,
            waiter: &mut Option<Rc<Waker>>,
        ) -> Poll<io::Result<()>>;
        fn write_status(&self) -> Option<io::Result<()>>;
        /// Counts a writer that lives as long as the stream.
        fn count_writer(&self);
    }

    macro_rules! stream_socket {
        ($stream:ty) => {
            impl Socket for $stream {
                fn registration(&self) -> &Registration {
                    &self.registration
                }
                fn poll_done(
                    &self,
                    cx: &mut Context<'_>,
                    waiter: &mut Option<Rc<Waker>>,
                ) -> Poll<io::Result<()>> {
                    self.behind.poll_done(cx, waiter)
                }
                fn write_status(&self) -> Option<io::Result<()>> {
                    self.try_flush()
                }
                fn count_writer(&self) {
                    self.behind.count_writer()
                }
            }
        };
    }
    stream_socket!(TcpStream);
    stream_socket!(UnixStream);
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
    gate_waiter: Option<Rc<Waker>>,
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
    poll_retry(cx, wait, registration, Interest::Readable, || {
        recv_stream(registration, dst)
    })
}

impl<S: StreamSocket> PollStream<S> {
    /// Takes ownership without duplicating or re-registering the descriptor.
    pub fn new(stream: S) -> Self {
        // This wrapper can keep a write wait across polls. A write_behind
        // through get_ref must be able to wait independently.
        stream.count_writer();
        Self {
            stream,
            read: None,
            write: None,
            gate_waiter: None,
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
        ready!(self.poll_flush(cx))?;
        let bufs = super::iov_batch(bufs);
        if bufs.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if self.write_closed {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        let reg = self.stream.registration();
        poll_retry(
            cx,
            &mut self.write,
            reg,
            Interest::Writable,
            || match bufs {
                [single] => {
                    let len = single.len().min(super::MAX_BYTES);
                    SockRef::from(reg).send_with_flags(&single[..len], libc::MSG_NOSIGNAL)
                }
                many => SockRef::from(reg).send_vectored_with_flags(many, libc::MSG_NOSIGNAL),
            },
        )
    }

    /// Poll-based writes buffer nothing. An explicit `write_behind` on the
    /// underlying stream, however, must finish before a flush or close.
    pub fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stream.poll_done(cx, &mut self.gate_waiter)
    }

    /// Waits for an admitted write before shutting down the writing half.
    pub fn poll_shutdown_write(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_flush(cx))?;
        Poll::Ready(self.shutdown_write())
    }

    /// Shuts down the writing half, cancelling an outstanding readiness
    /// wait. Returns `WouldBlock` if a detached write still has bytes to send.
    pub fn shutdown_write(&mut self) -> io::Result<()> {
        self.stream
            .write_status()
            .ok_or(io::ErrorKind::WouldBlock)??;
        if !self.write_closed {
            SockRef::from(self.stream.registration()).shutdown(Shutdown::Write)?;
            self.write = None;
            self.write_closed = true;
        }
        Ok(())
    }
}
