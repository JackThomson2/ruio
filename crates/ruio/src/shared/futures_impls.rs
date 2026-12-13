//! The `Stream` and `FusedStream` traits of futures-core, for the streams of
//! connections, data, datagrams, directory entries, readiness and signals,
//! so that they compose with the combinators of futures-util and with
//! everything else that takes a `Stream`.
//!
//! Each implementation is one call to the type's own `poll_next`, which the
//! compiler inlines: the trait costs nothing over the method, and what the
//! method does between items, such as a directory reader's yield between
//! batches, it does through the trait too. A stream that never ends, of
//! connections, of readiness or of signals, says it is never terminated; one
//! that ends says so once it has.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::stream::{FusedStream, Stream};

use crate::buf::BufBundle;
use crate::net::{Incoming, RecvStream};

#[cfg(ruio_uring)]
#[path = "../uring/futures_impls/uring.rs"]
mod uring;

/// Each item is a connection, or an error the kernel reported instead; the
/// stream never ends.
impl<S> Stream for Incoming<'_, S> {
    type Item = io::Result<S>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Incoming::poll_next(self.get_mut(), cx)
    }
}

/// Never terminated: the connections never end.
impl<S> FusedStream for Incoming<'_, S> {
    #[inline]
    fn is_terminated(&self) -> bool {
        false
    }
}

impl Stream for RecvStream<'_> {
    type Item = io::Result<BufBundle>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        RecvStream::poll_next(self.get_mut(), cx)
    }
}

/// Terminated once the peer has shut down or an error has been yielded.
impl FusedStream for RecvStream<'_> {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.is_ended()
    }
}

#[cfg(ruio_io)]
mod full {
    use super::*;
    use crate::buf::BufLease;
    use crate::fs::ReadStream;
    use crate::net::{Datagram, RecvFromStream};
    use crate::signal::Signal;

    impl Stream for RecvFromStream<'_> {
        type Item = io::Result<Datagram>;

        #[inline]
        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            RecvFromStream::poll_next(self.get_mut(), cx)
        }
    }

    /// Terminated once an error has been yielded.
    impl FusedStream for RecvFromStream<'_> {
        #[inline]
        fn is_terminated(&self) -> bool {
            self.is_ended()
        }
    }

    impl Stream for ReadStream<'_> {
        type Item = io::Result<BufLease>;

        #[inline]
        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            ReadStream::poll_next(self.get_mut(), cx)
        }
    }

    /// Terminated once the file has ended or an error has been yielded.
    impl FusedStream for ReadStream<'_> {
        #[inline]
        fn is_terminated(&self) -> bool {
            self.is_ended()
        }
    }

    /// Each item is an arrival of the signal, coalesced with any others
    /// delivered since the previous item.
    impl Stream for Signal {
        type Item = ();

        #[inline]
        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<()>> {
            self.get_mut().poll_recv(cx)
        }
    }

    impl FusedStream for Signal {
        #[inline]
        fn is_terminated(&self) -> bool {
            false
        }
    }
}
