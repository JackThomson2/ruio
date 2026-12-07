//! One-shot filters that follow a task to the kqueue polling it.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker};

use crate::Handle;
use crate::engine::Shared;
use crate::sys::{self, Event};

/// The high bit of `udata` distinguishes portable from thread-local tickets.
pub(crate) const PORTABLE: u64 = 1 << 63;

/// The direction of a descriptor readiness wait.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Interest {
    /// Data, EOF or an error may be available.
    Readable,
    /// A write or nonblocking connect may now complete.
    Writable,
}

impl Interest {
    fn filter(self) -> i16 {
        match self {
            Self::Readable => libc::EVFILT_READ,
            Self::Writable => libc::EVFILT_WRITE,
        }
    }
}

#[derive(Debug, Default)]
struct Tickets {
    last: u64,
    pending: HashMap<u64, Waker>,
}

#[derive(Debug, Default)]
pub(crate) struct PortableWaits(Mutex<Tickets>);

impl PortableWaits {
    fn lock(&self) -> MutexGuard<'_, Tickets> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn deliver(&self, event: Event) {
        let waker = self.lock().pending.remove(&event.udata);
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl Drop for PortableWaits {
    fn drop(&mut self) {
        for (_, waker) in self
            .0
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .pending
            .drain()
        {
            waker.wake();
        }
    }
}

#[derive(Debug)]
struct Armed {
    owner: Weak<Shared>,
    original: std::os::fd::RawFd,
    fd: OwnedFd,
    interest: Interest,
    ticket: u64,
}

impl Armed {
    fn event(&self, flags: u16) -> Event {
        Event {
            ident: self.fd.as_raw_fd() as u64,
            filter: self.interest.filter(),
            flags,
            udata: self.ticket,
            ..sys::EMPTY
        }
    }
}

impl Drop for Armed {
    fn drop(&mut self) {
        if let Some(shared) = self.owner.upgrade() {
            let waker = shared.portable.lock().pending.remove(&self.ticket);
            if waker.is_some() {
                // Only this wait uses the duplicate fd. A one-shot may have
                // been dequeued already; its stale ticket cannot wake a new wait.
                let _ = sys::change(&shared.queue, self.event(libc::EV_DELETE));
            }
        }
    }
}

/// Scratch state for a `Send + Sync` readiness wait. A wait first polled on
/// one runtime can be polled on another even if the first stops turning.
/// Dropping this state from any thread cancels its registration.
#[derive(Debug, Default)]
pub struct PortableReadiness(Option<Armed>);

impl PortableReadiness {
    /// Empty state; owns no descriptor and allocates nothing until polled.
    pub const fn new() -> Self {
        Self(None)
    }

    /// Whether an earlier call returned `Pending`.
    pub fn is_waiting(&self) -> bool {
        self.0.is_some()
    }

    /// Polls a one-shot wait on the current engine. Readiness is a hint to
    /// retry the syscall, not the syscall's result. While pending, supply the
    /// same open descriptor and direction, or drop the state to cancel it.
    /// Without a current engine the wait is cancelled and returns `Unsupported`.
    pub fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        fd: BorrowedFd<'_>,
        interest: Interest,
    ) -> Poll<io::Result<()>> {
        let Some(engine) = Handle::current().and_then(|h| h.engine().ok()) else {
            self.0 = None;
            return Poll::Ready(Err(io::ErrorKind::Unsupported.into()));
        };
        let shared = &engine.shared;
        let waker = cx.waker().clone();
        if let Some(armed) = &self.0
            && armed.original == fd.as_raw_fd()
            && armed.interest == interest
            && armed.owner.as_ptr() == Arc::as_ptr(shared)
        {
            let mut tickets = shared.portable.lock();
            if let Some(slot) = tickets.pending.get_mut(&armed.ticket) {
                let old = std::mem::replace(slot, waker);
                drop(tickets);
                drop(old);
                return Poll::Pending;
            }
            drop(tickets);
            self.0 = None;
            return Poll::Ready(Ok(()));
        }
        self.0 = None;

        // A kqueue admits one filter per (fd, direction). A private fd
        // keeps independent operations from replacing one another's wait,
        // and pins the registered descriptor through cancellation.
        let dup = fd.try_clone_to_owned()?;
        let mut tickets = shared.portable.lock();
        let next = tickets
            .last
            .checked_add(1)
            .filter(|t| t & PORTABLE == 0)
            .ok_or_else(|| io::Error::other("kqueue readiness tickets exhausted"))?;
        tickets.last = next;
        let armed = Armed {
            owner: Arc::downgrade(shared),
            original: fd.as_raw_fd(),
            fd: dup,
            interest,
            ticket: next | PORTABLE,
        };
        let result = sys::change(&shared.queue, armed.event(libc::EV_ADD | libc::EV_ONESHOT));
        if result.is_ok() {
            tickets.pending.insert(armed.ticket, waker);
        }
        drop(tickets);
        result?;
        self.0 = Some(armed);
        Poll::Pending
    }
}
