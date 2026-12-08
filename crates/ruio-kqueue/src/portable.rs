//! One-shot filters that follow a task to the kqueue polling it.

use std::collections::{HashMap, hash_map::Entry};
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker};

use crate::Handle;
use crate::engine::Shared;
use crate::sys::{self, Event};

/// The high bit of `udata` distinguishes portable from thread-local tickets.
pub(crate) const PORTABLE: u64 = 1 << 63;

static FOREIGN: Mutex<Weak<Shared>> = Mutex::new(Weak::new());

fn foreign() -> MutexGuard<'static, Weak<Shared>> {
    FOREIGN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Designates the current kqueue to drive portable descriptor waits on threads
/// without an entered engine. The caller must keep driving it. This setting
/// neither starts a thread nor keeps the engine alive.
///
/// Replacing or clearing the setting affects new waits. An off-runtime wait
/// already armed on a foreign kqueue stays there until completion, cancellation
/// or a poll on an entered engine. Engine shutdown wakes outstanding waits.
///
/// # Errors
///
/// Returns `Unsupported` without changing the setting if no engine is entered.
pub fn set_foreign_kqueue() -> io::Result<()> {
    let handle = Handle::current().ok_or(io::ErrorKind::Unsupported)?;
    *foreign() = Arc::downgrade(&handle.engine()?.shared);
    Ok(())
}

/// Removes the process fallback for new waits. See [`set_foreign_kqueue`].
pub fn clear_foreign_kqueue() {
    *foreign() = Weak::new();
}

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
    closed: bool,
    last: u64,
    /// Number of Waiting slots; a Delivered ticket no longer has a filter.
    waiting: usize,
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
pub(crate) struct PortableWaits {
    tickets: Mutex<Tickets>,
    /// Mirrors `waiting != 0`. Only transitions under the ticket lock write
    /// it; a busy engine need not contend with registration to test it.
    armed: AtomicBool,
}

impl PortableWaits {
    fn lock(&self) -> MutexGuard<'_, Tickets> {
        self.tickets.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.armed.load(Ordering::Acquire)
    }

    fn insert(&self, tickets: &mut Tickets, ticket: u64, waker: Waker) {
        tickets.slots.insert(ticket, Slot::Waiting(waker));
        tickets.waiting += 1;
        if tickets.waiting == 1 {
            self.armed.store(true, Ordering::Release);
        }
    }

    fn retire(&self, tickets: &mut Tickets) {
        tickets.waiting -= 1;
        if tickets.waiting == 0 {
            self.armed.store(false, Ordering::Release);
        }
    }

    fn remove(&self, ticket: u64) -> Option<Slot> {
        let mut tickets = self.lock();
        let slot = tickets.slots.remove(&ticket);
        if matches!(slot, Some(Slot::Waiting(_))) {
            self.retire(&mut tickets);
        }
        slot
    }

    fn live(&self) -> io::Result<MutexGuard<'_, Tickets>> {
        let tickets = self.lock();
        if tickets.closed {
            Err(io::ErrorKind::Unsupported.into())
        } else {
            Ok(tickets)
        }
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
        self.retire(&mut tickets);
        drop(tickets);
        if let Slot::Waiting(waker) = old {
            waker.wake();
        }
    }

    // A poll on another thread can still hold the queue fd during engine
    // shutdown. Close admission under the ticket lock, not at final Arc drop.
    pub(crate) fn close(&self) {
        let slots = {
            let mut tickets = self.lock();
            tickets.closed = true;
            tickets.waiting = 0;
            self.armed.store(false, Ordering::Release);
            std::mem::take(&mut tickets.slots)
        };
        for slot in slots.into_values() {
            if let Slot::Waiting(waker) = slot {
                waker.wake();
            }
        }
    }
}

#[derive(Debug)]
struct Armed {
    owner: Weak<Shared>,
    foreign: bool,
    original: std::os::fd::RawFd,
    fd: OwnedFd,
    interest: Interest,
    ticket: u64,
}

impl Armed {
    fn matches(&self, fd: BorrowedFd<'_>, interest: Interest) -> bool {
        self.original == fd.as_raw_fd() && self.interest == interest
    }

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
            let slot = shared.portable.remove(self.ticket);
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

    /// Whether this wait is already armed on an off-runtime fallback.
    pub fn is_foreign(&self) -> bool {
        self.0.as_ref().is_some_and(|armed| armed.foreign)
    }

    /// Polls a one-shot wait on the current engine, or the configured
    /// [foreign kqueue](set_foreign_kqueue) off-runtime. Readiness is a hint to
    /// retry the syscall, not the syscall's result. While pending, supply the
    /// same open descriptor and direction, or drop the state to cancel it.
    /// With no live target the wait is cancelled and returns `Unsupported`.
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
        let polled = if let Some(engine) = Handle::current().and_then(|h| h.engine().ok()) {
            self.poll_on(cx, fd, interest, &engine.shared, false)
        } else {
            let shared = match &self.0 {
                Some(armed) if armed.foreign && armed.matches(fd, interest) => {
                    armed.owner.upgrade()
                }
                _ => foreign().upgrade(),
            };
            match shared {
                Some(shared) => self.poll_on(cx, fd, interest, &shared, true),
                None => Poll::Ready(Err(io::ErrorKind::Unsupported.into())),
            }
        };
        if polled.is_ready() {
            self.0 = None;
        }
        polled
    }

    fn poll_on(
        &mut self,
        cx: &mut Context<'_>,
        fd: BorrowedFd<'_>,
        interest: Interest,
        shared: &Arc<Shared>,
        foreign: bool,
    ) -> Poll<io::Result<ReadinessEvent>> {
        let waker = cx.waker().clone();
        if let Some(armed) = &mut self.0
            && armed.matches(fd, interest)
            && armed.owner.as_ptr() == Arc::as_ptr(shared)
        {
            armed.foreign = foreign;
            let mut tickets = shared.portable.live()?;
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
            // The one-shot fired and its ticket is gone. Drop only the
            // private fd, without locking the table again to cancel it.
            armed.owner = Weak::new();
            return Poll::Ready(result.map_err(io::Error::from_raw_os_error));
        }
        self.0 = None;

        // A kqueue admits one filter per (fd, direction). A private fd
        // keeps independent operations from replacing one another's wait,
        // and pins the registered descriptor through cancellation.
        let dup = fd.try_clone_to_owned()?;
        let mut tickets = shared.portable.live()?;
        let next = tickets
            .last
            .checked_add(1)
            .filter(|t| t & PORTABLE == 0)
            .ok_or_else(|| io::Error::other("kqueue readiness tickets exhausted"))?;
        tickets.last = next;
        let armed = Armed {
            owner: Arc::downgrade(shared),
            foreign,
            original: fd.as_raw_fd(),
            fd: dup,
            interest,
            ticket: next | PORTABLE,
        };
        let result = sys::change(&shared.queue, armed.event(libc::EV_ADD | libc::EV_ONESHOT));
        if result.is_ok() {
            shared.portable.insert(&mut tickets, armed.ticket, waker);
        }
        drop(tickets);
        result?;
        self.0 = Some(armed);
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsFd;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::Wake;

    use ruio_engine::{Build, Engine};

    use super::*;

    #[derive(Default)]
    struct Woken(AtomicBool);

    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    #[test]
    fn engine_shutdown_closes_admission_while_a_foreign_poll_pins_the_fd() -> io::Result<()> {
        let engine = crate::Builder::new().build()?;
        let pinned = engine.handle().engine()?.shared.clone();
        {
            let _entered = engine.enter();
            set_foreign_kqueue()?;
        }
        let (reader, _writer) = io::pipe()?;
        let woken = Arc::<Woken>::default();
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);
        let mut wait = PortableReadiness::new();
        assert!(
            wait.poll_ready(&mut cx, reader.as_fd(), Interest::Readable)
                .is_pending()
        );
        drop(engine);
        assert!(woken.0.load(Ordering::Relaxed));
        for wait in [&mut wait, &mut PortableReadiness::new()] {
            assert!(
                matches!(wait.poll_ready(&mut cx, reader.as_fd(), Interest::Readable),
                Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Unsupported)
            );
        }
        drop(pinned);
        clear_foreign_kqueue();
        Ok(())
    }
}
