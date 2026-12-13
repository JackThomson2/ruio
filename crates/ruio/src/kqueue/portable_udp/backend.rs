//! kqueue's half of the portable UDP socket: a wait follows the runtime
//! that polls it, as every portable descriptor's does.

use std::io;
use std::net::UdpSocket as StdUdp;
use std::task::{Context, Poll};

use super::{Direction, UdpSocket};
use crate::io::readiness_portable::Portable;
pub(super) use crate::io::readiness_portable::Wait;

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
            Direction::Read => ruio_kqueue::Interest::Readable,
            Direction::Write => ruio_kqueue::Interest::Writable,
        };
        self.socket.poll_readiness(cx, wait, filter)
    }
}
