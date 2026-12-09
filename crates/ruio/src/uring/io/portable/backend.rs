use std::io;
use std::os::fd::RawFd;
use std::pin::Pin;
use std::task::{Context, Poll};

use ruio_uring::PortableOp;
use ruio_uring::ops::PollAdd;

use super::Interest;

pub(super) const POLLRDHUP: u32 = super::event(libc::POLLRDHUP);
// POLLHUP is reported to both directions on Linux.
pub(super) const POLLWRHUP: u32 = 0;

pub(super) use std::os::fd::AsRawFd as Descriptor;
pub(super) type Fd<'a> = RawFd;

/// Whether lending the owner mutably, when it may be replaced, discards
/// the waits and hints kept for its descriptor: not on io_uring, which
/// keeps them as they are.
pub(super) const RESETS_WHEN_LENT: bool = false;

/// The interests a descriptor supports, which here is any: the kernel's
/// poll answers for whatever the descriptor is.
#[derive(Default)]
pub(super) struct Supported;

#[inline]
pub(super) fn check_interest(_: &Supported, _: Fd<'_>, _: Interest) -> io::Result<()> {
    Ok(())
}

#[inline]
pub(super) fn descriptor(owner: &impl Descriptor) -> Fd<'_> {
    owner.as_raw_fd()
}

/// The queued poll stays with its original ring, even if its future moves.
pub(super) struct Wait {
    events: u32,
    op: PortableOp<'static, PollAdd>,
}

impl Wait {
    #[inline]
    pub(super) fn poll(
        slot: &mut Option<Self>,
        fd: Fd<'_>,
        events: u32,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<u32>> {
        if slot.as_ref().is_some_and(|wait| wait.events != events) {
            *slot = None;
        }
        let wait = slot.get_or_insert_with(|| Wait {
            events,
            op: PortableOp::new(PollAdd::new(fd, events)),
        });
        Pin::new(&mut wait.op).poll(cx)
    }
}
