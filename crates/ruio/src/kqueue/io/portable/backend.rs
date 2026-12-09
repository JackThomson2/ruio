//! Portable descriptor waits use the current kqueue or the configured fallback.

use std::io;
pub(super) use std::os::fd::AsFd as Descriptor;
use std::os::fd::BorrowedFd;
use std::sync::OnceLock;
use std::task::{Context, Poll};

use ruio_kqueue::{Interest as Filter, PortableReadiness};

use super::{Interest, POLLIN, POLLOUT};
use crate::io::descriptor::{DescriptorKind, nonblocking};

// Private cache bits, never passed to poll(2). Darwin's POLLHUP does not
// distinguish the direction that reported EOF; the two kqueue filters do.
pub(super) const POLLRDHUP: u32 = 1 << 16;
pub(super) const POLLWRHUP: u32 = 1 << 17;
pub(super) type Fd<'a> = BorrowedFd<'a>;

/// Whether lending the owner mutably, when it may be replaced, discards
/// the waits and hints kept for its descriptor: on kqueue it does, and the
/// next wait checks the replacement's descriptor and interests again.
pub(super) const RESETS_WHEN_LENT: bool = true;

/// The interests the descriptor supports, found as it first waits.
pub(super) type DescriptorState = OnceLock<Interest>;

pub(super) fn descriptor(owner: &impl Descriptor) -> Fd<'_> {
    owner.as_fd()
}

pub(super) fn check_interest(
    supported: &DescriptorState,
    fd: Fd<'_>,
    interest: Interest,
) -> io::Result<()> {
    if interest.is_priority() || interest.is_error() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "kqueue descriptor waits support read and write interests",
        ));
    }
    let supported = match supported.get() {
        Some(mask) => *mask,
        None => {
            let mask = supported_interests(fd)?;
            *supported.get_or_init(|| mask)
        }
    };
    if interest.remove(supported).is_some() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "an event queue supports only readable readiness",
        ));
    }
    Ok(())
}

fn supported_interests(fd: Fd<'_>) -> io::Result<Interest> {
    match DescriptorKind::of(fd)? {
        DescriptorKind::Socket | DescriptorKind::CharacterDevice | DescriptorKind::Pipe => {
            nonblocking(fd)?;
            Ok(Interest::READABLE | Interest::WRITABLE)
        }
        DescriptorKind::Kqueue => Ok(Interest::READABLE),
        DescriptorKind::Other => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "descriptor is not a socket, anonymous pipe, character device, or kqueue",
        )),
    }
}

#[derive(Default)]
pub(super) struct Wait {
    read: PortableReadiness,
    write: PortableReadiness,
}

impl Wait {
    pub(super) fn poll(
        slot: &mut Option<Self>,
        _: &DescriptorState,
        fd: Fd<'_>,
        events: u32,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<u32>> {
        let wait = slot.get_or_insert_with(Self::default);
        let mut seen = 0;
        for (interest, bit, closed, state) in [
            (Filter::Readable, POLLIN, POLLRDHUP, &mut wait.read),
            (Filter::Writable, POLLOUT, POLLWRHUP, &mut wait.write),
        ] {
            if events & bit == 0 {
                continue;
            }
            if let Poll::Ready(event) = state.poll_event(cx, fd, interest) {
                seen |= bit;
                if event?.is_eof() {
                    seen |= closed;
                }
            }
        }
        if seen == 0 {
            Poll::Pending
        } else {
            // The caller drops the wait, retiring a still-armed sibling.
            Poll::Ready(Ok(seen))
        }
    }
}
