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

// Bound the time an arm or engine turn spends installing earlier changes.
const ADD_BATCH: usize = 32;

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
/// Dropping this future cancels only its own wait. The first arm in a turn
/// is installed immediately. During a burst, the entered engine installs
/// later arms together and returns each installation error to its own wait.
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
    saw_arm: Cell<bool>,
    /// Each queued ticket is reserved in `pending`. Its future owns the fd
    /// and removes the change before that fd can be dropped or reused.
    adds: RefCell<Vec<Event>>,
    /// Only failed batch installs need storage after waking their waiter.
    errors: RefCell<HashMap<u64, i32>>,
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

    fn stage(&self, mut event: Event) -> bool {
        let mut adds = self.adds.borrow_mut();
        if adds.capacity() == 0 {
            adds.reserve_exact(ADD_BATCH);
        }
        event.flags |= libc::EV_RECEIPT;
        adds.push(event);
        adds.len() == ADD_BATCH
    }

    fn unstage(&self, ticket: u64) -> bool {
        let mut adds = self.adds.borrow_mut();
        if let Some(index) = adds.iter().position(|add| add.udata == ticket) {
            adds.remove(index);
            return true;
        }
        false
    }

    pub(crate) fn end_burst(&self) -> bool {
        self.saw_arm.replace(false)
    }

    /// Publish errors to the engine's delivery queue, never directly to a
    /// waker: flushing is also necessary on a non-consuming `has_work` probe.
    pub(crate) fn flush(&self, queue: &OwnedFd, mut failed: impl FnMut(Event)) {
        fn reject(mut add: Event, error: &io::Error) -> Event {
            add.flags = libc::EV_ERROR;
            add.data = i64::from(error.raw_os_error().unwrap_or(libc::EIO));
            add
        }

        let mut adds = self.adds.borrow_mut();
        match adds.as_slice() {
            [] => return,
            [one] => {
                let mut add = *one;
                add.flags &= !libc::EV_RECEIPT;
                if let Err(error) = sys::change(queue, add) {
                    failed(reject(add, &error));
                }
            }
            many => {
                let mut out = [sys::EMPTY; ADD_BATCH];
                let receipts = &mut out[..many.len()];
                match sys::receipts(queue, many, receipts) {
                    Ok(()) => {
                        for &receipt in receipts.iter().filter(|r| r.data != 0) {
                            failed(receipt);
                        }
                    }
                    Err(error) => {
                        // The batch may have installed a prefix. Do not
                        // replay it blindly or leave its waiters asleep.
                        // All keys are still reserved and all fds pinned.
                        for &add in many {
                            let _ = sys::change(
                                queue,
                                Event {
                                    flags: libc::EV_DELETE,
                                    ..add
                                },
                            );
                            failed(reject(add, &error));
                        }
                    }
                }
            }
        }
        adds.clear();
    }

    pub(crate) fn deliver(&self, event: Event) {
        if let Some(wait) = self.take((event.ident as RawFd, event.filter), event.udata) {
            if event.flags & libc::EV_ERROR != 0 {
                self.errors
                    .borrow_mut()
                    .insert(event.udata, event.data as i32);
            }
            // The key is free before the waker can poll or install a replacement.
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
            return Poll::Ready(match waits.errors.borrow_mut().remove(&ticket) {
                Some(errno) => Err(io::Error::from_raw_os_error(errno)),
                None => Ok(()),
            });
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
        let event = self.event(libc::EV_ADD | libc::EV_ONESHOT, ticket);
        let full = if waits.saw_arm.get() && !pending.is_empty() && self.registration.is_current() {
            waits.stage(event)
        } else {
            sys::change(engine.queue(), event)?;
            waits.saw_arm.set(true);
            false
        };
        waits.last_ticket.set(ticket);
        pending.insert(key, Pending { ticket, waker });
        self.ticket = Some(ticket);
        if full {
            drop(pending);
            engine.flush_local();
        }
        Poll::Pending
    }
}

impl Drop for Readiness {
    fn drop(&mut self) {
        if let Some(ticket) = self.ticket
            && let Ok(engine) = self.registration.handle.engine()
        {
            if let Some(wait) = engine.waits.take(self.key(), ticket) {
                if !engine.waits.unstage(ticket) {
                    // Delete before releasing the fd or dropping the waker.
                    // ENOENT is normal for an already dequeued one-shot.
                    let _ = sys::change(engine.queue(), self.event(libc::EV_DELETE, ticket));
                }
                drop(wait);
            } else {
                engine.waits.errors.borrow_mut().remove(&ticket);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::time::Duration;

    use ruio_engine::{Build, Engine};

    use super::*;

    fn poll(wait: &mut Readiness) -> Poll<io::Result<()>> {
        Pin::new(wait).poll(&mut Context::from_waker(Waker::noop()))
    }

    fn complete(engine: &crate::Kqueue, wait: &mut Readiness) -> io::Result<()> {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Poll::Ready(result) = poll(wait) {
                return result;
            }
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            assert!(!left.is_zero(), "readiness did not arrive");
            engine.park(Some(left))?;
        }
    }

    #[test]
    fn a_burst_pays_one_eager_change_and_one_call_per_tail_batch() -> io::Result<()> {
        let engine = crate::Builder::new().build()?;
        let _entered = engine.enter();
        let handle = engine.handle();
        let (input, _writer) = io::pipe()?;
        for (width, expected) in [(1, 1), (16, 2), (128, 5)] {
            let mut waits = (0..width)
                .map(|_| Ok(handle.register(input.as_fd())?.readable()))
                .collect::<io::Result<Vec<_>>>()?;
            let before = sys::CHANGE_CALLS.get();
            for wait in &mut waits {
                assert!(poll(wait).is_pending());
            }
            engine.submit()?;
            assert_eq!(sys::CHANGE_CALLS.get() - before, expected, "{width} arms");
        }
        Ok(())
    }

    #[test]
    fn a_short_receipt_list_rejects_and_disarms_the_whole_ambiguous_batch() -> io::Result<()> {
        let engine = crate::Builder::new().build()?;
        let handle = engine.handle();
        let inner = handle.engine()?;
        let (input, output) = io::pipe()?;
        let read = handle.register(input.as_fd())?.readable();
        let write = handle.register(output.as_fd())?.writable();
        let a = read.event(libc::EV_ADD | libc::EV_ONESHOT, 1);
        let b = write.event(libc::EV_ADD | libc::EV_ONESHOT, 2);
        inner.waits.stage(a);
        inner.waits.stage(b);
        // The kernel will install both filters but return only one receipt.
        inner.waits.adds.borrow_mut()[0].flags &= !libc::EV_RECEIPT;
        let mut errors = Vec::new();
        inner
            .waits
            .flush(inner.queue(), |e| errors.push((e.udata, e.data)));
        assert_eq!(
            errors,
            [(1, i64::from(libc::EIO)), (2, i64::from(libc::EIO))]
        );
        for add in [a, b] {
            let err = sys::change(
                inner.queue(),
                Event {
                    flags: libc::EV_DELETE,
                    ..add
                },
            )
            .unwrap_err();
            assert_eq!(err.raw_os_error(), Some(libc::ENOENT));
        }
        Ok(())
    }

    #[test]
    fn a_failed_add_in_a_burst_reaches_only_its_own_wait() -> io::Result<()> {
        let engine = crate::Builder::new().build()?;
        let _entered = engine.enter();
        let handle = engine.handle();
        // A kqueue cannot watch itself, even through a different fd number.
        let invalid = handle.register(handle.engine()?.queue().as_fd())?;
        let Poll::Ready(Err(expected)) = poll(&mut invalid.readable()) else {
            panic!("a singleton add must report the kernel's error immediately");
        };
        let (input, mut output) = io::pipe()?;
        let reader = handle.register(input.as_fd())?;
        let writer = handle.register(output.as_fd())?;
        let mut head = reader.readable();
        let mut bad = invalid.readable();
        let mut good = writer.writable();
        for wait in [&mut head, &mut bad, &mut good] {
            assert!(poll(wait).is_pending());
        }
        output.write_all(b"x")?;
        assert!(engine.has_work()); // Flush mixed changes without delivering.
        assert!(poll(&mut bad).is_pending());
        engine.submit()?;
        let Poll::Ready(Err(error)) = poll(&mut bad) else {
            panic!("missing installation error");
        };
        assert_eq!(error.raw_os_error(), expected.raw_os_error());
        complete(&engine, &mut head)?;
        complete(&engine, &mut good)?;
        Ok(())
    }

    #[test]
    fn switching_to_another_engine_installs_the_outer_tail() -> io::Result<()> {
        let outer = crate::Builder::new().build()?;
        let _entered = outer.enter();
        let (input, output) = io::pipe()?;
        let mut head = outer.handle().register(output.as_fd())?.writable();
        let mut tail = outer.handle().register(input.as_fd())?.readable();
        assert!(poll(&mut head).is_pending());
        assert!(poll(&mut tail).is_pending());
        let nested = crate::Builder::new().build()?;
        let _nested = nested.enter();
        // The pipe is empty. Deleting its filter here can only succeed if
        // it reached the kernel without a further turn of the outer engine.
        sys::change(
            outer.handle().engine()?.queue(),
            tail.event(libc::EV_DELETE, tail.ticket.unwrap()),
        )
    }

    #[test]
    fn a_cancelled_staged_add_cannot_displace_its_replacement() -> io::Result<()> {
        let engine = crate::Builder::new().build()?;
        let handle = engine.handle();
        let (input, output) = io::pipe()?;
        let reader = handle.register(input.as_fd())?;
        let writer = handle.register(output.as_fd())?;
        let mut head = reader.readable();
        let mut next = writer.writable();
        {
            let _entered = engine.enter();
            assert!(poll(&mut head).is_pending());
            let mut old = writer.writable();
            assert!(poll(&mut old).is_pending());
            assert!(
                matches!(poll(&mut next), Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::AlreadyExists)
            );
            drop(old);
            assert!(poll(&mut next).is_pending());
            let inner = handle.engine()?;
            let adds = inner.waits.adds.borrow();
            assert_eq!(adds.len(), 1);
            assert_eq!(Some(adds[0].udata), next.ticket);
        }
        // Leaving an entered scope submits its tail even without a tick.
        assert!(handle.engine()?.waits.adds.borrow().is_empty());
        complete(&engine, &mut next)?;
        assert!(poll(&mut head).is_pending());
        Ok(())
    }
}
