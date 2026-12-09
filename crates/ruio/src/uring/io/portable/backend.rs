use std::io;
use std::os::fd::RawFd;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::task::{Context, Poll};

use ruio_uring::ops::PollAdd;
use ruio_uring::{Driver, PortableOp};

use super::{Interest, POLLNVAL, POLLOUT, poll_level_once};

pub(super) const POLLRDHUP: u32 = super::event(libc::POLLRDHUP);
// POLLHUP is reported to both directions on Linux.
pub(super) const POLLWRHUP: u32 = 0;

pub(super) use std::os::fd::AsRawFd as Descriptor;
pub(super) type Fd<'a> = RawFd;

/// Whether lending the owner mutably, when it may be replaced, discards
/// the waits and hints kept for its descriptor: not on io_uring, which
/// keeps them as they are.
pub(super) const RESETS_WHEN_LENT: bool = false;

/// How many waits should go straight to the ring after a level check found
/// nothing. A reader that always parks spends one extra syscall in eight;
/// a burst of ready reads goes on avoiding the ring altogether.
const SKIP_AFTER_MISS: u8 = 7;

#[derive(Default)]
pub(super) struct DescriptorState {
    read_skip: AtomicU8,
    write_skip: AtomicU8,
}

impl DescriptorState {
    fn ready_now(&self, fd: RawFd, events: u32) -> Option<u32> {
        let skip = if events & POLLOUT != 0 {
            &self.write_skip
        } else {
            &self.read_skip
        };
        // Advisory only: concurrent waits need not agree on which probes.
        let left = skip.load(Ordering::Relaxed);
        if left != 0 {
            skip.store(left - 1, Ordering::Relaxed);
            return None;
        }
        // A fresh off-runtime wait still belongs to the foreign ring.
        Driver::current()?;
        if let Ok(seen) = poll_level_once(fd, events)
            && seen != 0
            && seen & POLLNVAL == 0
        {
            return Some(seen);
        }
        // Leave errors (including an invalid fd) to the ring operation.
        skip.store(SKIP_AFTER_MISS, Ordering::Relaxed);
        None
    }
}

#[inline]
pub(super) fn check_interest(_: &DescriptorState, _: Fd<'_>, _: Interest) -> io::Result<()> {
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
        state: &DescriptorState,
        fd: Fd<'_>,
        events: u32,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<u32>> {
        if slot.as_ref().is_some_and(|wait| wait.events != events) {
            *slot = None;
        }
        // A queued wait must keep polling its original operation, including
        // updating its waker. Only a fresh local wait can bypass the ring.
        if slot.is_none()
            && let Some(seen) = state.ready_now(fd, events)
        {
            return Poll::Ready(Ok(seen));
        }
        let wait = slot.get_or_insert_with(|| Wait {
            events,
            op: PortableOp::new(PollAdd::new(fd, events)),
        });
        Pin::new(&mut wait.op).poll(cx)
    }
}
