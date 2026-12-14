//! The readiness engines' half of the portable UDP socket: a wait follows
//! the runtime that polls it, as every portable descriptor's does on epoll
//! and on kqueue.

use std::io;
use std::net::UdpSocket as StdUdp;
use std::task::{Context, Poll};

use super::{Direction, UdpSocket};
pub(super) use crate::io::readiness_portable::Wait;
use crate::io::readiness_portable::{Interest, Portable};

/// The socket as a portable descriptor.
pub(super) type Socket = Portable<StdUdp>;

impl UdpSocket {
    /// Waits with `wait` until the socket may be ready for `direction`.
    pub(super) fn poll_level(
        &self,
        cx: &mut Context<'_>,
        direction: Direction,
        wait: &mut Wait,
    ) -> Poll<io::Result<()>> {
        let filter = match direction {
            Direction::Read => Interest::Readable,
            Direction::Write => Interest::Writable,
        };
        self.socket.poll_readiness(cx, wait, filter)
    }
}
