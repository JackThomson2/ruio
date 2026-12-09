//! `futures_core::stream::{Stream, FusedStream}` implementations for channel
//! receivers behind the `futures` feature.

use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures_core::stream::{FusedStream, Stream};

use crate::{broadcast, local, mpsc};

impl<T> Stream for mpsc::Receiver<T> {
    type Item = T;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.get_mut().poll_recv(cx)
    }
}

/// Terminated once every sender is gone (or the channel is closed) and every
/// queued value has been received.
impl<T> FusedStream for mpsc::Receiver<T> {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.is_ended()
    }
}

impl<T> Stream for mpsc::UnboundedReceiver<T> {
    type Item = T;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.get_mut().poll_recv(cx)
    }
}

/// Terminated once every sender is gone (or the channel is closed) and every
/// queued value has been received.
impl<T> FusedStream for mpsc::UnboundedReceiver<T> {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.is_ended()
    }
}

impl<T> Stream for local::mpsc::Receiver<T> {
    type Item = T;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.get_mut().poll_recv(cx)
    }
}

/// Terminated once a receive has found every sender gone and every value taken.
impl<T> FusedStream for local::mpsc::Receiver<T> {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.is_ended()
    }
}

impl<T> Stream for local::mpsc::UnboundedReceiver<T> {
    type Item = T;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.get_mut().poll_recv(cx)
    }
}

/// Terminated once a receive has found the channel ended: every sender gone,
/// or the channel closed, and every value taken.
impl<T> FusedStream for local::mpsc::UnboundedReceiver<T> {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.is_ended()
    }
}

/// Each item is a value, or [`broadcast::RecvError::Lagged`] where the
/// receiver fell behind and missed some; the stream ends, rather than yielding
/// [`broadcast::RecvError::Closed`], once every sender is gone and every value
/// has been read.
impl<T: Clone> Stream for broadcast::Receiver<T> {
    type Item = Result<T, broadcast::RecvError>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(match ready!(self.get_mut().poll_recv(cx)) {
            Err(broadcast::RecvError::Closed) => None,
            received => Some(received),
        })
    }
}

/// Terminated once every sender is gone and every value has been read.
impl<T: Clone> FusedStream for broadcast::Receiver<T> {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.is_closed() && self.is_empty()
    }
}
