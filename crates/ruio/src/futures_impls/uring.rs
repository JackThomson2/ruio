use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::stream::{FusedStream, Stream};

use crate::fs::{DirEntry, ReadDir};
use crate::io::Readiness;
use crate::signal::Signal;

/// Each item is an entry, or the error that stopped the reading; the stream
/// ends at the end of the directory, and after an error.
impl Stream for ReadDir {
    type Item = io::Result<DirEntry>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().poll_next_entry(cx).map(Result::transpose)
    }
}

/// Terminated once every entry has been taken.
impl FusedStream for ReadDir {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.is_ended()
    }
}

/// Each item is the events the descriptor was woken for, or the error that
/// ended the request, after which it is armed again; the stream never ends.
impl Stream for Readiness<'_> {
    type Item = io::Result<u32>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Readiness::poll_next(self.get_mut(), cx).map(Some)
    }
}

/// Never terminated: the descriptor's readiness never ends.
impl FusedStream for Readiness<'_> {
    #[inline]
    fn is_terminated(&self) -> bool {
        false
    }
}

/// Each item is an arrival of the signal, however many arrived together;
/// the stream never ends.
impl Stream for Signal {
    type Item = ();

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<()>> {
        self.get_mut().poll_recv(cx)
    }
}

/// Never terminated: the signal may always arrive again.
impl FusedStream for Signal {
    #[inline]
    fn is_terminated(&self) -> bool {
        false
    }
}
