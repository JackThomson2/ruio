//! One portable wait per direction, on the current engine or its fallback.

use std::io;
pub(super) use std::os::fd::AsFd as Descriptor;
use std::os::fd::BorrowedFd;
use std::sync::OnceLock;
use std::task::{Context, Poll};

use super::{Interest, POLLIN, POLLOUT};
use crate::io::descriptor::{DescriptorKind, nonblocking};
use crate::io::engine::{Interest as Filter, PortableReadiness};

// Private cache bits, never passed to poll(2). Each direction reports its
// own end of stream, unlike POLLHUP.
pub(super) const POLLRDHUP: u32 = 1 << 16;
pub(super) const POLLWRHUP: u32 = 1 << 17;
pub(super) type Fd<'a> = BorrowedFd<'a>;

/// Lending the owner mutably discards its waits and hints. The next
/// wait checks the replacement's descriptor and interests again.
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
            "descriptor waits support read and write interests",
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
        DescriptorKind::Socket | DescriptorKind::CharacterDevice | DescriptorKind::Pipe => {}
        #[cfg(ruio_epoll)]
        DescriptorKind::Anonymous => {}
        #[cfg(ruio_kqueue)]
        DescriptorKind::Kqueue => return Ok(Interest::READABLE),
        DescriptorKind::Other => {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unsupported descriptor for readiness waits",
            ));
        }
    }
    nonblocking(fd)?;
    Ok(Interest::READABLE | Interest::WRITABLE)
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
