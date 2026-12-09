//! The `Stream` and `FusedStream` traits of futures-core for intervals, so
//! that they compose with the combinators of futures-util and with everything
//! else that takes a `Stream`. Channel receivers implement these traits
//! directly in `ruio-sync`.

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;

use futures_core::stream::{FusedStream, Stream};

use crate::time::Interval;

/// Each item is a tick's deadline; the stream never ends.
impl Stream for Interval {
    type Item = Instant;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Instant>> {
        self.get_mut().poll_tick(cx).map(Some)
    }
}

/// Never terminated: the ticks never end.
impl FusedStream for Interval {
    #[inline]
    fn is_terminated(&self) -> bool {
        false
    }
}
