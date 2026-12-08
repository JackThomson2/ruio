//! One-shot filters that follow a task to the kqueue polling it.

use std::collections::{HashMap, hash_map::Entry};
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
    slots: HashMap<u64, Slot>,
}

#[derive(Debug)]
enum Slot {
    Waiting(Waker),
    Delivered(Result<ReadinessEvent, i32>),
}

/// A one-shot notification for the requested direction. EOF on the read
/// filter can accompany unread bytes and says nothing about the write side.
#[derive(Clone, Copy, Debug)]
pub struct ReadinessEvent {
    eof: bool,
}

impl ReadinessEvent {
    /// Whether the filter reported `EV_EOF`.
    pub fn is_eof(self) -> bool {
        self.eof
    }
}

#[derive(Debug, Default)]
pub(crate) struct PortableWaits(Mutex<Tickets>);

impl PortableWaits {
    fn lock(&self) -> MutexGuard<'_, Tickets> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn deliver(&self, event: Event) {
        let mut tickets = self.lock();
        let Entry::Occupied(mut entry) = tickets.slots.entry(event.udata) else {
            return; // Cancelled after kevent took the event.
        };
        if !matches!(entry.get(), Slot::Waiting(_)) {
            return;
        }
        let result = if event.flags & libc::EV_ERROR != 0 {
            Err(event.data as i32)
        } else {
            Ok(ReadinessEvent {
                eof: event.flags & libc::EV_EOF != 0,
            })
        };
        let old = entry.insert(Slot::Delivered(result));
        drop(tickets);
        if let Slot::Waiting(waker) = old {
            waker.wake();
        }
    }
}

impl Drop for PortableWaits {
    fn drop(&mut self) {
        for (_, slot) in self
            .0
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .slots
            .drain()
        {
            if let Slot::Waiting(waker) = slot {
                waker.wake();
            }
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
            let slot = shared.portable.lock().slots.remove(&self.ticket);
            if matches!(slot, Some(Slot::Waiting(_))) {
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
        self.poll_event(cx, fd, interest).map_ok(|_| ())
    }

    /// Like [`poll_ready`](Self::poll_ready), retaining the filter's EOF
    /// indication until the polling task takes the event.
    pub fn poll_event(
        &mut self,
        cx: &mut Context<'_>,
        fd: BorrowedFd<'_>,
        interest: Interest,
    ) -> Poll<io::Result<ReadinessEvent>> {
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
            let Entry::Occupied(mut entry) = tickets.slots.entry(armed.ticket) else {
                return Poll::Ready(Err(io::Error::other("missing portable kqueue ticket")));
            };
            let result = match entry.get_mut() {
                Slot::Waiting(old) => {
                    let old = std::mem::replace(old, waker);
                    drop(tickets);
                    drop(old);
                    return Poll::Pending;
                }
                Slot::Delivered(result) => *result,
            };
            entry.remove();
            drop(tickets);
            self.0 = None;
            return Poll::Ready(result.map_err(io::Error::from_raw_os_error));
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
            tickets.slots.insert(armed.ticket, Slot::Waiting(waker));
        }
        drop(tickets);
        result?;
        self.0 = Some(armed);
        Poll::Pending
    }
}
