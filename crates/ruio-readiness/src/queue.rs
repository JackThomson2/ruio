//! A queue with no kernel behind it, for the tests: it keeps what it is
//! asked to report, as kqueue would, and reports what a test tells it to.

use std::cell::RefCell;
use std::io;
use std::ops::Deref;
use std::os::fd::{AsRawFd, BorrowedFd, RawFd};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::portable::{Interest, PortableWaits};

/// What a queue reports: that a descriptor is ready in one direction.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Event {
    ticket: u64,
    interest: Interest,
    eof: bool,
}

pub(crate) fn ticket(event: &Event) -> u64 {
    event.ticket
}

pub(crate) fn interest(event: &Event) -> Option<Interest> {
    Some(event.interest)
}

pub(crate) fn eof(event: &Event) -> bool {
    event.eof
}

/// The queue watches whatever it is asked to.
pub(crate) fn error(_event: &Event) -> Option<i32> {
    None
}

/// What a queue was asked to report.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Asked {
    fd: RawFd,
    interest: Interest,
    ticket: u64,
    /// Whether the queue holds it only until it has reported it.
    pub(crate) once: bool,
}

#[derive(Debug, Default)]
pub(crate) struct Queue {
    pub(crate) portable: PortableWaits,
    asked: Mutex<Vec<Asked>>,
    /// How many times it was asked to report something.
    asks: AtomicUsize,
    /// Whether each wait armed once had fired as it was disarmed.
    disarmed: Mutex<Vec<bool>>,
}

thread_local! {
    static ENTERED: RefCell<Option<Arc<Queue>>> = const { RefCell::new(None) };
}

/// The queue entered on the thread.
pub(crate) struct Current(Arc<Queue>);

impl Deref for Current {
    type Target = Arc<Queue>;

    fn deref(&self) -> &Arc<Queue> {
        &self.0
    }
}

/// Puts back the queue that was entered before.
pub(crate) struct Entered(Option<Arc<Queue>>);

impl Drop for Entered {
    fn drop(&mut self) {
        ENTERED.set(self.0.take());
    }
}

/// What the waits ask of a queue.
impl Queue {
    /// As on kqueue, whose write filter fires once.
    pub(crate) const WRITE_ONCE: bool = true;

    pub(crate) fn current() -> Option<Current> {
        ENTERED.with_borrow(Clone::clone).map(Current)
    }

    pub(crate) fn arm_once(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        ticket: u64,
    ) -> io::Result<()> {
        self.ask(fd.as_raw_fd(), interest, ticket, true);
        Ok(())
    }

    pub(crate) fn disarm_once(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        ticket: u64,
        fired: bool,
    ) {
        self.disarmed().push(fired);
        let disarmed = (fd.as_raw_fd(), interest, ticket);
        self.asked()
            .retain(|asked| (asked.fd, asked.interest, asked.ticket) != disarmed);
    }

    pub(crate) fn watch(
        &self,
        fd: RawFd,
        interest: Interest,
        ticket: u64,
        _other: bool,
    ) -> io::Result<()> {
        self.ask(fd, interest, ticket, interest == Interest::Writable);
        Ok(())
    }

    pub(crate) fn unwatch(&self, fd: RawFd, _ticket: u64, read: bool, write: bool) {
        self.asked().retain(|asked| {
            asked.fd != fd
                || match asked.interest {
                    Interest::Readable => !read,
                    Interest::Writable => !write,
                }
        });
    }
}

/// What a test asks of it.
impl Queue {
    /// A queue, entered on the calling thread until the guard drops.
    pub(crate) fn entered() -> (Arc<Self>, Entered) {
        let queue = Arc::<Self>::default();
        (queue.clone(), queue.enter())
    }

    pub(crate) fn enter(self: &Arc<Self>) -> Entered {
        Entered(ENTERED.replace(Some(self.clone())))
    }

    fn ask(&self, fd: RawFd, interest: Interest, ticket: u64, once: bool) {
        self.asks.fetch_add(1, Ordering::Relaxed);
        self.asked().push(Asked {
            fd,
            interest,
            ticket,
            once,
        });
    }

    /// What the queue is to report, in the order asked.
    pub(crate) fn asked(&self) -> MutexGuard<'_, Vec<Asked>> {
        self.asked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The directions the queue is to report, in the order asked.
    pub(crate) fn watching(&self) -> Vec<Interest> {
        self.asked().iter().map(|asked| asked.interest).collect()
    }

    pub(crate) fn asks(&self) -> usize {
        self.asks.load(Ordering::Relaxed)
    }

    pub(crate) fn disarmed(&self) -> MutexGuard<'_, Vec<bool>> {
        self.disarmed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Reports every descriptor ready in `interest`, as an engine does
    /// what its queue gives it, and returns the tickets reported.
    pub(crate) fn report(&self, interest: Interest, eof: bool) -> Vec<u64> {
        let ready: Vec<_> = {
            let mut asked = self.asked();
            let ready = asked.iter().filter(|asked| asked.interest == interest);
            let ready = ready.map(|asked| asked.ticket).collect();
            asked.retain(|asked| asked.interest != interest || !asked.once);
            ready
        };
        for &ticket in &ready {
            self.portable.deliver(Event {
                ticket,
                interest,
                eof,
            });
        }
        ready
    }
}
