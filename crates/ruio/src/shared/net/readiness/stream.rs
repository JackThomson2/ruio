use std::io;
use std::mem::MaybeUninit;
use std::net::Shutdown;
use std::ops::Range;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use super::engine::{Interest, Readiness, Registration};
use socket2::{SockRef, Socket};

use super::{
    Flush, RecvStream, TcpStream, UnixStream, WriteBehind, datagram::Input, initialized,
    op::Operation, poll_retry, vectored::Cursor, writable,
};
use crate::buf::{BufPool, BufResult, IoBuf, IoBufMut, IoBufs};
use crate::io::{AsyncRead, AsyncWrite};

/// A stream read or a connected datagram receive. An empty stream buffer
/// consumes nothing; an empty datagram buffer still consumes one packet.
#[must_use = "a read does nothing until polled"]
#[derive(Debug)]
pub struct Read<'a, B> {
    op: Operation<'a, B>,
    input: Input<'a>,
}

impl<'a, B: IoBufMut> Read<'a, B> {
    pub(super) fn new(input: Input<'a>, buf: B) -> Self {
        Self {
            op: Operation::new(input.registration(), buf),
            input,
        }
    }

    /// Bounds the receive from its first poll, returning the buffer on timeout.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.timeout(duration);
        self
    }
}

impl<B: IoBufMut> Future for Read<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self { op, input } = self.get_mut();
        op.poll(cx, |cx, reg, wait, buf| {
            poll_retry(cx, wait, reg, Interest::Readable, || input.read(buf))
        })
    }
}

/// A potentially short stream write or a single datagram send.
#[must_use = "a write does nothing until polled"]
#[derive(Debug)]
pub struct Write<'a, B> {
    op: Operation<'a, B>,
    packet: bool,
}

impl<'a, B: IoBuf> Write<'a, B> {
    pub(super) fn packet(reg: &'a Registration, buf: B) -> Self {
        Self {
            op: Operation::new(reg, buf),
            packet: true,
        }
    }

    /// Bounds the send from its first poll, returning the buffer on timeout.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.timeout(duration);
        self
    }
}

impl<B: IoBuf> Future for Write<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self { op, packet } = self.get_mut();
        op.poll_with(cx, Interest::Writable, |socket, buf| {
            let src = initialized(buf);
            if *packet {
                socket.send_with_flags(src, libc::MSG_NOSIGNAL)
            } else {
                send_from(socket, src, 0)
            }
        })
    }
}

/// Poll each nonblocking step with its own cooperative budget check. A step
/// reports `true` when it finishes the transfer, or `false` after progress.
fn poll_transfer(
    cx: &mut Context<'_>,
    reg: &Registration,
    wait: &mut Option<Readiness>,
    interest: Interest,
    mut step: impl FnMut(&Socket) -> io::Result<bool>,
) -> Poll<io::Result<()>> {
    let socket = SockRef::from(reg);
    loop {
        if ready!(poll_retry(cx, wait, reg, interest, || step(&socket)))? {
            return Poll::Ready(Ok(()));
        }
    }
}

fn stream_chunk(offset: usize, len: usize) -> Range<usize> {
    offset..offset + (len - offset).min(super::MAX_BYTES)
}

fn send_from(socket: &Socket, src: &[u8], offset: usize) -> io::Result<usize> {
    if offset == src.len() {
        Ok(0)
    } else {
        socket.send_with_flags(&src[stream_chunk(offset, src.len())], libc::MSG_NOSIGNAL)
    }
}

/// Receives from a stream socket, recording a read that drains it.
pub(super) fn recv_stream(reg: &Registration, dst: &mut [MaybeUninit<u8>]) -> io::Result<usize> {
    let n = SockRef::from(reg).recv(dst)?;
    reg.stream_read(n, dst.len());
    Ok(n)
}

/// Fills a buffer from the start up to [`IoBuf::bytes_total`]. The original
/// buffer is returned with the received prefix initialized, including on
/// timeout or [`io::ErrorKind::UnexpectedEof`].
#[must_use = "a read does nothing until polled"]
#[derive(Debug)]
pub struct ReadExact<'a, B> {
    op: Operation<'a, B>,
    done: usize,
}

impl<B: IoBufMut> ReadExact<'_, B> {
    /// Bounds the whole read from its first poll, returning `TimedOut` and
    /// the buffer if it is still pending at the deadline.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.timeout(duration);
        self
    }
}

impl<B: IoBufMut> Future for ReadExact<'_, B> {
    type Output = BufResult<(), B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self { op, done } = self.get_mut();
        op.poll(cx, |cx, reg, wait, buf| {
            let len = buf.bytes_total();
            if *done == len {
                return Poll::Ready(Ok(()));
            }
            poll_transfer(cx, reg, wait, Interest::Readable, |_| {
                let n = recv_stream(reg, &mut writable(buf)[stream_chunk(*done, len)])?;
                if n == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                *done += n;
                // SAFETY: earlier reads initialized the prefix and this
                // read initialized the following n bytes.
                unsafe { buf.set_init(*done) };
                Ok(*done == len)
            })
        })
    }
}

/// Sends every initialized byte of a buffer, returning it even on error.
#[must_use = "a write does nothing until polled"]
#[derive(Debug)]
pub struct WriteAll<'a, B> {
    op: Operation<'a, B>,
    done: usize,
}

impl<B: IoBuf> WriteAll<'_, B> {
    /// Bounds the whole write from its first poll, returning `TimedOut` and
    /// the buffer if it is still pending at the deadline.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.timeout(duration);
        self
    }
}

impl<B: IoBuf> Future for WriteAll<'_, B> {
    type Output = BufResult<(), B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self { op, done } = self.get_mut();
        op.poll(cx, |cx, reg, wait, buf| {
            let src = initialized(buf);
            if *done == src.len() {
                return Poll::Ready(Ok(()));
            }
            poll_transfer(cx, reg, wait, Interest::Writable, |socket| {
                let n = send_from(socket, src, *done)?;
                if n == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                *done += n;
                Ok(*done == src.len())
            })
        })
    }
}

// The caller owns the wait and deadline. Only the cursor keeps progress
// between polls; the registration and buffers are borrowed just for this poll.
pub(super) fn poll_write_all_vectored(
    cx: &mut Context<'_>,
    reg: &Registration,
    wait: &mut Option<Readiness>,
    cursor: &mut Cursor,
    bufs: &impl IoBufs,
) -> Poll<io::Result<()>> {
    poll_transfer(cx, reg, wait, Interest::Writable, |socket| {
        cursor.send(socket, bufs)
    })
}

/// Sends all the initialized bytes of several buffers in order, returning
/// the original collection even on error.
#[must_use = "a write does nothing until polled"]
#[derive(Debug)]
pub struct WriteAllVectored<'a, V> {
    op: Operation<'a, V>,
    cursor: Cursor,
}

impl<V: IoBufs> WriteAllVectored<'_, V> {
    /// Bounds the whole write from its first poll; see [`WriteAll::timeout`].
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.op.timeout(duration);
        self
    }
}

impl<V: IoBufs> Future for WriteAllVectored<'_, V> {
    type Output = BufResult<(), V>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self { op, cursor } = self.get_mut();
        op.poll(cx, |cx, reg, wait, bufs| {
            poll_write_all_vectored(cx, reg, wait, cursor, bufs)
        })
    }
}

/// The address family affects setup, not byte-stream I/O.
macro_rules! stream_io {
    ($stream:ty) => {
        impl $stream {
            pub(super) fn new(registration: Registration) -> Self {
                Self {
                    registration,
                    behind: Default::default(),
                }
            }

            /// Reads from the start of `buf` up to its capacity, returning
            /// the byte count (zero at EOF) and the original buffer.
            pub fn read<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
                Read::new(Input::Stream(&self.registration), buf)
            }

            /// Fills `buf` from its start, returning it even on error.
            pub fn read_exact<B: IoBufMut>(&self, buf: B) -> ReadExact<'_, B> {
                ReadExact {
                    op: Operation::new(&self.registration, buf),
                    done: 0,
                }
            }

            /// Receives incoming data into buffers of `pool`; see [`RecvStream`].
            pub fn recv_stream(&self, pool: &BufPool) -> RecvStream<'_> {
                RecvStream::bytes(&self.registration, pool)
            }

            /// Writes as much of the initialized data as the socket accepts.
            pub fn write<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
                Write {
                    op: Operation::new(&self.registration, buf).after(&self.behind),
                    packet: false,
                }
            }

            /// Writes every initialized byte, returning the buffer even on error.
            pub fn write_all<B: IoBuf>(&self, buf: B) -> WriteAll<'_, B> {
                WriteAll {
                    op: Operation::new(&self.registration, buf).after(&self.behind),
                    done: 0,
                }
            }

            /// Writes all the buffers' initialized bytes in order.
            pub fn write_all_vectored<V: IoBufs>(&self, bufs: V) -> WriteAllVectored<'_, V> {
                WriteAllVectored {
                    op: Operation::new(&self.registration, bufs).after(&self.behind),
                    cursor: Cursor::default(),
                }
            }

            /// Sends owned buffers without waiting for the socket to accept
            /// them all. At most one such write is in flight. Later writes,
            /// flushes and shutdown wait for it and report its error.
            pub fn write_behind<V: IoBufs>(&self, bufs: V) -> WriteBehind<'_, V> {
                WriteBehind::new(&self.registration, &self.behind, bufs)
            }

            /// Waits for a write behind the stream and reports its outcome.
            pub fn flush(&self) -> Flush<'_> {
                Flush::new(&self.behind)
            }

            /// Like `flush`, but returns `None` if the send is still in flight.
            pub fn try_flush(&self) -> Option<io::Result<()>> {
                self.behind.status()
            }

            /// Shuts down one or both halves once an admitted write is finished.
            pub async fn shutdown(&self, how: Shutdown) -> io::Result<()> {
                self.flush().await?;
                SockRef::from(&self.registration).shutdown(how)
            }
        }

        impl AsyncRead for $stream {
            type Read<'a, B: IoBufMut> = Read<'a, B>;
            fn read<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
                self.read(buf)
            }
        }

        impl AsyncWrite for $stream {
            type Write<'a, B: IoBuf> = Write<'a, B>;
            fn write<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
                self.write(buf)
            }

            async fn write_borrowed(&self, bytes: &[u8]) -> Option<io::Result<usize>> {
                // Use the owned path's write-behind ordering, readiness
                // wait and cooperative budget. Only send borrows the data.
                let mut op = Operation::new(&self.registration, ()).after(&self.behind);
                let (result, ()) = std::future::poll_fn(|cx| {
                    op.poll_with(cx, Interest::Writable, |socket, ()| {
                        send_from(socket, bytes, 0)
                    })
                })
                .await;
                Some(result)
            }
        }
    };
}

stream_io!(TcpStream);
stream_io!(UnixStream);
