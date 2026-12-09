//! The completion port's half of the portable UDP socket: a wait is a poll
//! of the AFD driver's that completes to the port of the thread that polls
//! it, or a wait on the foreign reactor where that thread is one of its.

use std::fmt;
use std::io;
use std::net::UdpSocket as StdUdp;
use std::ops::Deref;
use std::os::windows::io::{AsSocket, BorrowedSocket, RawSocket};
use std::task::{Context, Poll, ready};

use ruio_iocp::portable::{ReadyWait, base_socket};

use super::{Direction, UdpSocket};
use crate::io::portable::Interest;
use crate::io::{Foreign, READABLE, Subscription, WRITABLE};

/// One wait for the socket to be ready.
#[derive(Default)]
pub(super) struct Wait {
    native: ReadyWait,
    foreign: Subscription,
}

/// The socket, its registration with the foreign reactor, and the socket
/// the AFD driver polls for it.
pub(super) struct Socket {
    foreign: Foreign,
    base: RawSocket,
    std: StdUdp,
}

impl Socket {
    #[inline]
    pub(super) fn new(socket: StdUdp) -> Self {
        Self {
            foreign: Foreign::new(),
            base: base_socket(socket.as_socket()),
            std: socket,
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
        let Socket { foreign, base, std } = &self.socket;
        if !wait.native.is_waiting()
            && let Some(poll) =
                foreign.poll_level(std.as_socket(), cx, &mut wait.foreign, interest, events)
        {
            return poll.map_ok(|_| ());
        }
        wait.foreign.clear();
        // SAFETY: base is the socket itself or its underlying provider
        // handle. The retained owner cannot be replaced or closed here.
        let base = unsafe { BorrowedSocket::borrow_raw(*base) };
        loop {
            if ready!(wait.native.poll_ready(cx, base, events))? != 0 {
                return Poll::Ready(Ok(()));
            }
        }
    }
}
