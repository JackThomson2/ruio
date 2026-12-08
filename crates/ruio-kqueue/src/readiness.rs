use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::Handle;
use crate::portable::PORTABLE;
use crate::sys::{self, Event};

impl Handle {
    /// Registers a borrowed descriptor by duplicating it once. The caller
    /// may close the original without invalidating a wait, even a forgotten one.
    pub fn register(&self, fd: BorrowedFd<'_>) -> io::Result<Registration> {
        self.engine()?;
        Ok(self.registration(fd.try_clone_to_owned()?))
    }

    /// Registers a descriptor by taking ownership, without duplicating it.
    /// Neither registration method changes its blocking mode.
    pub fn register_owned(&self, fd: OwnedFd) -> io::Result<Registration> {
        self.engine()?;
        Ok(self.registration(fd))
    }

    fn registration(&self, fd: OwnedFd) -> Registration {
        Registration {
            handle: self.clone(),
            fd: Rc::new(fd),
        }
    }
}

/// An fd bound to one engine. Clones and waits share the owned descriptor;
/// there is no kernel filter until a wait is polled. Keep sockets nonblocking.
#[derive(Clone, Debug)]
pub struct Registration {
    handle: Handle,
    fd: Rc<OwnedFd>,
}

impl AsFd for Registration {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl Registration {
    /// Takes back the owned descriptor without duplicating it or changing
    /// its flags. Returns the registration unchanged if a clone or a
    /// readiness future still holds it. Each wait owns a clone until drop,
    /// so a successful extraction cannot strand a live wait.
    pub fn try_into_owned_fd(self) -> Result<OwnedFd, Self> {
        let Self { handle, fd } = self;
        Rc::try_unwrap(fd).map_err(|fd| Self { handle, fd })
    }

    /// Whether this registration's engine is the one currently entered on
    /// this thread. Detached I/O must be driven by that engine.
    pub fn is_current(&self) -> bool {
        self.handle.is_current()
    }

    /// Waits for a read to be worth retrying (including EOF or a socket error).
    pub fn readable(&self) -> Readiness {
        self.wait(libc::EVFILT_READ)
    }

    /// Waits for a write to be worth retrying (including a socket error).
    pub fn writable(&self) -> Readiness {
        self.wait(libc::EVFILT_WRITE)
    }

    fn wait(&self, filter: i16) -> Readiness {
        Readiness {
            registration: self.clone(),
            filter,
            ticket: None,
        }
    }
}

/// A one-shot readiness hint. One read and one write may wait concurrently
/// per registration; a second outstanding wait in the same direction fails
/// with [`io::ErrorKind::AlreadyExists`] rather than displacing the first.
/// Dropping this future cancels only its own wait.
#[derive(Debug)]
#[must_use = "readiness is only requested when the future is polled"]
pub struct Readiness {
    registration: Registration,
    filter: i16,
    ticket: Option<u64>,
}

impl Readiness {
    fn key(&self) -> (RawFd, i16) {
        (self.registration.fd.as_raw_fd(), self.filter)
    }

    fn event(&self, flags: u16, ticket: u64) -> Event {
        Event {
            ident: self.registration.fd.as_raw_fd() as u64,
            filter: self.filter,
            flags,
            udata: ticket,
            ..sys::EMPTY
        }
    }
}

struct Pending {
    ticket: u64,
    waker: Waker,
}

#[derive(Default)]
pub(crate) struct Waits {
    /// kqueue allows only one filter for each (fd, direction). A ticket
    /// distinguishes a new wait from one cancelled after an event was taken
    /// into a batch/probe but before the engine delivered it.
    pending: RefCell<HashMap<(RawFd, i16), Pending>>,
    last_ticket: Cell<u64>,
}

impl Waits {
    pub(crate) fn has_pending(&self) -> bool {
        !self.pending.borrow().is_empty()
    }

    fn take(&self, key: (RawFd, i16), ticket: u64) -> Option<Pending> {
        let mut pending = self.pending.borrow_mut();
        if pending.get(&key)?.ticket == ticket {
            pending.remove(&key)
        } else {
            None
        }
    }

    pub(crate) fn deliver(&self, event: Event) {
        if let Some(wait) = self.take((event.ident as RawFd, event.filter), event.udata) {
            // The one-shot has been removed, both here and in the kernel.
            // The waker is free to poll, cancel or register another wait.
            wait.waker.wake();
        }
    }
}

impl Drop for Waits {
    fn drop(&mut self) {
        // Handles are weak: a task woken here will see BrokenPipe on repoll.
        for (_, wait) in self.pending.get_mut().drain() {
            wait.waker.wake();
        }
    }
}

impl Future for Readiness {
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let engine = self.registration.handle.engine()?;
        let waits = &engine.waits;
        let key = self.key();
        // Both cloning and dropping arbitrary wakers can re-enter us. Clone
        // before borrowing the map, and don't drop a waker with it borrowed.
        let waker = cx.waker().clone();
        let mut pending = waits.pending.borrow_mut();
        if let Some(ticket) = self.ticket {
            if let Some(wait) = pending.get_mut(&key)
                && wait.ticket == ticket
            {
                let old = std::mem::replace(&mut wait.waker, waker);
                drop(pending);
                drop(old);
                return Poll::Pending;
            }
            // Only delivery can remove our ticket while this future lives.
            return Poll::Ready(Ok(()));
        }
        if pending.contains_key(&key) {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "another readiness wait is pending in this direction",
            )));
        }
        let ticket = waits
            .last_ticket
            .get()
            .checked_add(1)
            .filter(|ticket| ticket & PORTABLE == 0)
            .ok_or_else(|| io::Error::other("kqueue readiness tickets exhausted"))?;
        sys::change(
            engine.queue(),
            self.event(libc::EV_ADD | libc::EV_ONESHOT, ticket),
        )?;
        waits.last_ticket.set(ticket);
        pending.insert(key, Pending { ticket, waker });
        self.ticket = Some(ticket);
        Poll::Pending
    }
}

impl Drop for Readiness {
    fn drop(&mut self) {
        if let Some(ticket) = self.ticket
            && let Ok(engine) = self.registration.handle.engine()
            && let Some(wait) = engine.waits.take(self.key(), ticket)
        {
            // Delete while the fd is live, before dropping the waker can
            // start a replacement. ENOENT is normal for a dequeued one-shot;
            // even a filter left behind carries a ticket nobody will accept.
            let _ = sys::change(engine.queue(), self.event(libc::EV_DELETE, ticket));
            drop(wait);
        }
    }
}
