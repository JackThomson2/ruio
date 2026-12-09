//! io_uring's half of the portable UDP socket: a wait is a poll on the ring
//! of the thread that polls it, or on the foreign reactor where that thread
//! is one of its.

use std::fmt;
use std::io;
use std::net::UdpSocket as StdUdp;
use std::ops::Deref;
use std::os::fd::AsFd;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use ruio_uring::{PortableOp, ops::PollAdd};

use super::{Direction, UdpSocket};
use crate::io::portable::Interest;
use crate::io::{Foreign, READABLE, Subscription, WRITABLE};

/// One wait for the socket to be ready.
#[derive(Default)]
pub(super) struct Wait {
    native: Option<PortableOp<'static, PollAdd<Arc<StdUdp>>>>,
    foreign: Subscription,
}

/// The socket, and its registration with the foreign reactor.
pub(super) struct Socket {
    foreign: Foreign,
    // Each queued POLL_ADD retains this owner, even across cancellation
    // on a different ring. Ring ordering alone covers only the last ring.
    std: Arc<StdUdp>,
}

impl Socket {
    #[inline]
    pub(super) fn new(socket: StdUdp) -> Self {
        Self {
            foreign: Foreign::new(),
            std: Arc::new(socket),
        }
    }
}

impl Deref for Socket {
    type Target = StdUdp;

    #[inline]
    fn deref(&self) -> &StdUdp {
        &self.std
    }
}

impl fmt::Debug for Socket {
    #[inline]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.std, f)
    }
}

impl UdpSocket {
    /// Waits with `wait` until the socket may be ready for `direction`.
    pub(super) fn poll_level(
        &self,
        cx: &mut Context<'_>,
        direction: Direction,
        wait: &mut Wait,
    ) -> Poll<io::Result<()>> {
        let events = match direction {
            Direction::Read => READABLE,
            Direction::Write => WRITABLE,
        };
        let interest = match direction {
            Direction::Read => Interest::READABLE,
            Direction::Write => Interest::WRITABLE,
        };
        let Socket { foreign, std } = &self.socket;
        if wait.native.is_none()
            && let Some(poll) =
                foreign.poll_level(std.as_fd(), cx, &mut wait.foreign, interest, events)
        {
            return poll.map_ok(|_| ());
        }
        wait.foreign.clear();
        let op = wait
            .native
            .get_or_insert_with(|| PortableOp::new(PollAdd::owned(std.clone(), events)));
        let result = ready!(Pin::new(op).poll(cx));
        wait.native = None;
        if result? == 0 {
            // A wake without matching events is not a readiness hint.
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }
}
