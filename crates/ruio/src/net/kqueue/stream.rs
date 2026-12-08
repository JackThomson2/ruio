use std::io;
use std::net::Shutdown;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use ruio_kqueue::Registration;
use socket2::SockRef;

use super::{RecvStream, TcpStream, UnixStream, datagram, initialized, op::Operation};
use crate::buf::{BufPool, BufResult, IoBuf, IoBufMut};
use crate::io::{AsyncRead, AsyncWrite};

/// A stream read or a connected datagram receive. An empty stream buffer
/// consumes nothing; an empty datagram buffer still consumes one packet.
#[must_use = "a read does nothing until polled"]
#[derive(Debug)]
pub struct Read<'a, B> {
    op: Operation<'a, B>,
    packet: bool,
}

impl<'a, B: IoBufMut> Read<'a, B> {
    pub(super) fn packet(reg: &'a Registration, buf: B) -> Self {
        Self {
            op: Operation::new(reg, buf),
            packet: true,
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
        let Self { op, packet } = self.get_mut();
        op.poll_with(cx, Registration::readable, |socket, buf| {
            if !*packet && buf.bytes_total() == 0 {
                Ok(0)
            } else {
                datagram::recv(socket, buf)
            }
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
        op.poll_with(cx, Registration::writable, |socket, buf| {
            let src = initialized(buf);
            if !*packet && src.is_empty() {
                Ok(0)
            } else {
                socket.send_with_flags(src, libc::MSG_NOSIGNAL)
            }
        })
    }
}

/// The address family affects setup, not byte-stream I/O.
macro_rules! stream_io {
    ($stream:ty) => {
        impl $stream {
            /// Reads from the start of `buf` up to its capacity, returning
            /// the byte count (zero at EOF) and the original buffer.
            pub fn read<B: IoBufMut>(&self, buf: B) -> Read<'_, B> {
                Read {
                    op: Operation::new(&self.0, buf),
                    packet: false,
                }
            }

            /// Receives incoming data into buffers of `pool`; see [`RecvStream`].
            pub fn recv_stream(&self, pool: &BufPool) -> RecvStream<'_> {
                RecvStream::bytes(&self.0, pool)
            }

            /// Writes as much of the initialized data as the socket accepts.
            pub fn write<B: IoBuf>(&self, buf: B) -> Write<'_, B> {
                Write {
                    op: Operation::new(&self.0, buf),
                    packet: false,
                }
            }

            /// Writes every initialized byte, returning the buffer even on error.
            pub async fn write_all<B: IoBuf>(&self, buf: B) -> BufResult<(), B> {
                AsyncWrite::write_all(self, buf).await
            }

            /// Shuts down one or both halves of the connection.
            pub async fn shutdown(&self, how: Shutdown) -> io::Result<()> {
                SockRef::from(&self.0).shutdown(how)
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
        }
    };
}

stream_io!(TcpStream);
stream_io!(UnixStream);
