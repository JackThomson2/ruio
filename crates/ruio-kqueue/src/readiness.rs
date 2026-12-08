use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::io;
use std::mem;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker};

use crate::engine::Inner;
use crate::portable::PORTABLE;
use crate::sys::{self, Event};
use crate::{Handle, Interest};

// Bound the time an arm or engine turn spends installing earlier changes.
const ADD_BATCH: usize = 32;

impl Handle {
    /// Registers a borrowed descriptor by duplicating it once. The caller
    /// may close the original without invalidating a wait, even a forgotten one.
    pub fn register(&self, fd: BorrowedFd<'_>) -> io::Result<Registration> {
        self.engine()?;
        self.registration(fd.try_clone_to_owned()?)
    }

    /// Registers a descriptor by taking ownership, without duplicating it.
    /// Neither registration method changes its blocking mode.
    pub fn register_owned(&self, fd: OwnedFd) -> io::Result<Registration> {
        self.registration(fd)
    }

    fn registration(&self, fd: OwnedFd) -> io::Result<Registration> {
        let engine = self.engine()?;
        let key = engine.waits.next_ticket()?;
        let source = Rc::new(Source {
            reader: Reader {
                handle: self.clone(),
                key: Cell::new(key),
                installed: Cell::new(false),
                ready: Cell::new(true),
                left: Cell::new(0),
                eof: Cell::new(false),
                waiter: RefCell::new(None),
                error: Cell::new(None),
            },
            fd,
        });
        engine
            .waits
            .sources
            .borrow_mut()
            .insert(key, Rc::downgrade(&source));
        Ok(Registration(source))
    }
}

/// An fd bound to one engine. Clones and waits share the owned descriptor;
/// there is no kernel filter until a wait is polled. The first read wait
/// installs an edge-triggered read filter, which stays until the
/// descriptor closes or is taken back, and by which the registration knows
/// whether a read may make progress. Each write wait arms a one-shot
/// filter: an installed write filter would report every acknowledgement of
/// a send. Keep sockets nonblocking.
#[derive(Clone, Debug)]
pub struct Registration(Rc<Source>);

/// The registered descriptor and its read filter.
#[derive(Debug)]
struct Source {
    // Forgets the read filter's key before the descriptor closes.
    reader: Reader,
    fd: OwnedFd,
}

/// What the engine knows of a registration's reads.
#[derive(Debug)]
struct Reader {
    handle: Handle,
    /// The `udata` the read filter reports with. A level wait installs a
    /// new one, so that no event the engine took before can complete it.
    key: Cell<u64>,
    installed: Cell<bool>,
    /// Whether a read may make progress: cleared when one would block, and
    /// set again by the read filter's next event.
    ready: Cell<bool>,
    /// The bytes the read filter's latest event reported that stream reads
    /// have not taken since.
    left: Cell<i64>,
    /// Whether the read filter has reported EOF, after which a stream read
    /// never blocks.
    eof: Cell<bool>,
    waiter: RefCell<Option<Pending>>,
    /// The kernel's error installing the filter, for the waiter it woke.
    error: Cell<Option<i32>>,
}

impl Drop for Reader {
    fn drop(&mut self) {
        if let Ok(engine) = self.handle.engine() {
            engine.waits.forget(self.key.get());
        }
    }
}

impl AsFd for Registration {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.fd.as_fd()
    }
}

impl Registration {
    /// Takes back the owned descriptor without duplicating it or changing
    /// its flags, deleting its read filter. Returns the registration
    /// unchanged if a clone or a readiness future still holds it. Each wait
    /// owns a clone until drop, so a successful extraction cannot strand a
    /// live wait.
    pub fn try_into_owned_fd(self) -> Result<OwnedFd, Self> {
        let Source { reader, fd } = Rc::try_unwrap(self.0).map_err(Self)?;
        let installed = reader.installed.get();
        let engine = reader.handle.engine();
        drop(reader);
        // Another engine may register the descriptor; this one must not go
        // on reporting it. ENOENT is normal for an install still staged.
        if installed && let Ok(engine) = engine {
            let _ = sys::change(
                engine.queue(),
                Event {
                    ident: fd.as_raw_fd() as u64,
                    filter: libc::EVFILT_READ,
                    flags: libc::EV_DELETE,
                    ..sys::EMPTY
                },
            );
        }
        Ok(fd)
    }

    /// Whether this registration's engine is the one currently entered on
    /// this thread. Detached I/O must be driven by that engine.
    pub fn is_current(&self) -> bool {
        self.0.reader.handle.is_current()
    }

    /// Waits for a read to be worth retrying (including EOF or a socket
    /// error) from the first poll on, whatever readiness was known before.
    pub fn readable(&self) -> Readiness {
        self.wait(libc::EVFILT_READ, Mode::Level)
    }

    /// Waits for a write to be worth retrying (including a socket error).
    pub fn writable(&self) -> Readiness {
        self.wait(libc::EVFILT_WRITE, Mode::Level)
    }

    /// Whether a syscall in `interest` may make progress. A read may not
    /// once [`clear_ready`](Self::clear_ready) has recorded that one would
    /// block, until the read filter reports readiness again. A write is
    /// always worth trying.
    pub fn is_ready(&self, interest: Interest) -> bool {
        interest == Interest::Writable || self.0.reader.ready.get()
    }

    /// Records that a syscall in `interest` would block. Call it before the
    /// engine turns again, so that it cannot discard readiness the kernel
    /// reports after the syscall.
    pub fn clear_ready(&self, interest: Interest) {
        if interest == Interest::Readable {
            self.0.reader.ready.set(false);
        }
    }

    /// Records a read of `read` of `requested` bytes from a byte stream. A
    /// short read, or one that takes the last of the bytes the read
    /// filter's latest event reported, has drained the stream: any byte
    /// that arrives after the event brings another, so the next read would
    /// block until the filter reports one. A stream at EOF stays ready.
    /// Only for stream sockets: a short read from a datagram socket or a
    /// terminal leaves no such knowledge.
    pub fn stream_read(&self, read: usize, requested: usize) {
        let reader = &self.0.reader;
        if read == 0 || reader.eof.get() {
            return;
        }
        let left = reader.left.get().saturating_sub_unsigned(read as u64);
        reader.left.set(left);
        if read < requested || left <= 0 {
            reader.ready.set(false);
        }
    }

    /// Waits until a syscall in `interest` may make progress, after
    /// [`clear_ready`](Self::clear_ready). A read wait is ready at once if
    /// the read filter has reported readiness since; otherwise it installs
    /// the filter if need be and waits for the filter's next event, with
    /// no call to the kernel once the filter is installed. A write wait is
    /// [`writable`](Self::writable).
    pub fn ready(&self, interest: Interest) -> Readiness {
        match interest {
            Interest::Readable => self.wait(libc::EVFILT_READ, Mode::Edge),
            Interest::Writable => self.writable(),
        }
    }

    fn wait(&self, filter: i16, mode: Mode) -> Readiness {
        Readiness {
            registration: self.clone(),
            filter,
            mode,
            ticket: None,
        }
    }
}

/// A readiness hint. One read and one write may wait concurrently per
/// registration; a second outstanding wait in the same direction fails
/// with [`io::ErrorKind::AlreadyExists`] rather than displacing the first.
/// Dropping this future cancels only its own wait; the read filter stays
/// installed. The first install or re-arm in a turn is made immediately.
/// During a burst, the entered engine makes later ones together and
/// returns each installation error to its own wait.
#[derive(Debug)]
#[must_use = "readiness is only requested when the future is polled"]
pub struct Readiness {
    registration: Registration,
    filter: i16,
    mode: Mode,
    ticket: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mode {
    /// Ready once the descriptor is ready after the first poll: the kernel
    /// evaluates the filter anew.
    Level,
    /// Ready at once if the read filter has reported readiness since a read
    /// last would block, and otherwise at the filter's next event.
    Edge,
}

impl Readiness {
    fn key(&self) -> (RawFd, i16) {
        (self.registration.as_fd().as_raw_fd(), self.filter)
    }

    fn event(&self, flags: u16, udata: u64) -> Event {
        Event {
            ident: self.registration.as_fd().as_raw_fd() as u64,
            filter: self.filter,
            flags,
            udata,
            ..sys::EMPTY
        }
    }

    fn poll_read(&mut self, engine: &Inner, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let source = &self.registration.0;
        let reader = &source.reader;
        let waits = &engine.waits;
        // Both cloning and dropping arbitrary wakers can re-enter us. Clone
        // before borrowing the waiter, and don't drop a waker with it borrowed.
        let waker = cx.waker().clone();
        let mut waiter = reader.waiter.borrow_mut();
        if let Some(ticket) = self.ticket {
            if let Some(wait) = waiter.as_mut()
                && wait.ticket == ticket
            {
                let old = mem::replace(&mut wait.waker, waker);
                drop(waiter);
                drop(old);
                return Poll::Pending;
            }
            // Only delivery can remove our ticket while this future lives.
            return Poll::Ready(match reader.error.take() {
                Some(errno) => Err(io::Error::from_raw_os_error(errno)),
                None => Ok(()),
            });
        }
        if self.mode == Mode::Edge && reader.ready.get() {
            return Poll::Ready(Ok(()));
        }
        if waiter.is_some() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "another readiness wait is pending in this direction",
            )));
        }
        drop(waiter);
        let ticket = waits.next_ticket()?;
        let install = match self.mode {
            Mode::Level => {
                // Forget what was known and have the kernel evaluate the
                // descriptor anew, reporting under a key no event the engine
                // took before can carry.
                reader.ready.set(false);
                waits.rekey(source, ticket);
                true
            }
            Mode::Edge => !reader.installed.get(),
        };
        let full = if install {
            let event = self.event(libc::EV_ADD | libc::EV_CLEAR, reader.key.get());
            let full = waits.arm(engine.queue(), event, self.registration.is_current())?;
            reader.installed.set(true);
            full
        } else {
            false
        };
        reader.error.set(None);
        *reader.waiter.borrow_mut() = Some(Pending { ticket, waker });
        waits.read_waiters.set(waits.read_waiters.get() + 1);
        self.ticket = Some(ticket);
        if full {
            engine.flush_local();
        }
        Poll::Pending
    }

    fn poll_write(&mut self, engine: &Inner, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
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
                let old = mem::replace(&mut wait.waker, waker);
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
        drop(pending);
        let ticket = waits.next_ticket()?;
        let event = self.event(libc::EV_ADD | libc::EV_ONESHOT, ticket);
        let full = waits.arm(engine.queue(), event, self.registration.is_current())?;
        waits
            .pending
            .borrow_mut()
            .insert(key, Pending { ticket, waker });
        self.ticket = Some(ticket);
        if full {
            engine.flush_local();
        }
        Poll::Pending
    }
}

#[derive(Debug)]
struct Pending {
    ticket: u64,
    waker: Waker,
}

#[derive(Default)]
pub(crate) struct Waits {
    /// Write waits. kqueue allows only one filter for each (fd, direction).
    /// A ticket distinguishes a new wait from one cancelled after an event
    /// was taken into a batch/probe but before the engine delivered it.
    pending: RefCell<HashMap<(RawFd, i16), Pending>>,
    /// Registrations by the key their read filter reports with.
    sources: RefCell<HashMap<u64, Weak<Source>>>,
    /// How many registrations have a read wait pending.
    read_waiters: Cell<usize>,
    last_ticket: Cell<u64>,
    saw_arm: Cell<bool>,
    /// Each queued change is reserved by its wait or registration, which
    /// owns the fd and removes the change before that fd can be dropped or
    /// reused.
    adds: RefCell<Vec<Event>>,
    /// Only failed batch installs of write waits need storage after waking
    /// their waiter.
    errors: RefCell<HashMap<u64, i32>>,
}

impl Waits {
    pub(crate) fn has_pending(&self) -> bool {
        !self.pending.borrow().is_empty() || self.read_waiters.get() != 0
    }

    fn next_ticket(&self) -> io::Result<u64> {
        let ticket = self
            .last_ticket
            .get()
            .checked_add(1)
            .filter(|ticket| ticket & PORTABLE == 0)
            .ok_or_else(|| io::Error::other("kqueue readiness tickets exhausted"))?;
        self.last_ticket.set(ticket);
        Ok(ticket)
    }

    /// Reports `source`'s read filter under `key` from now on. An install
    /// still staged under the old key must not overwrite the new one.
    fn rekey(&self, source: &Rc<Source>, key: u64) {
        let old = source.reader.key.replace(key);
        self.unstage(old);
        let mut sources = self.sources.borrow_mut();
        sources.remove(&old);
        sources.insert(key, Rc::downgrade(source));
    }

    fn forget(&self, key: u64) {
        self.sources.borrow_mut().remove(&key);
        self.unstage(key);
    }

    fn take(&self, key: (RawFd, i16), ticket: u64) -> Option<Pending> {
        let mut pending = self.pending.borrow_mut();
        if pending.get(&key)?.ticket == ticket {
            pending.remove(&key)
        } else {
            None
        }
    }

    /// Installs a change at once if it is the first of the burst, and
    /// otherwise stages it with the burst's others. Returns whether the
    /// staged batch is full and must be flushed.
    fn arm(&self, queue: &OwnedFd, event: Event, current: bool) -> io::Result<bool> {
        if self.saw_arm.get() && self.has_pending() && current {
            return Ok(self.stage(event));
        }
        sys::change(queue, event)?;
        self.saw_arm.set(true);
        Ok(false)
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

    fn unstage(&self, udata: u64) -> bool {
        let mut adds = self.adds.borrow_mut();
        if let Some(index) = adds.iter().position(|add| add.udata == udata) {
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
        if event.filter == libc::EVFILT_READ {
            return self.deliver_read(event);
        }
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

    fn deliver_read(&self, event: Event) {
        // A miss is an event from before a level wait's new key, or for a
        // descriptor since closed.
        let source = self
            .sources
            .borrow()
            .get(&event.udata)
            .and_then(Weak::upgrade);
        let Some(source) = source else {
            return;
        };
        let reader = &source.reader;
        if event.flags & libc::EV_ERROR != 0 {
            reader.installed.set(false);
            reader.error.set(Some(event.data as i32));
        } else {
            reader.ready.set(true);
            reader.left.set(event.data);
            if event.flags & libc::EV_EOF != 0 {
                reader.eof.set(true);
            }
        }
        let wait = reader.waiter.borrow_mut().take();
        if let Some(wait) = wait {
            self.read_waiters.set(self.read_waiters.get() - 1);
            // The slot is free before the waker can poll or install a replacement.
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
        let sources: Vec<_> = self
            .sources
            .get_mut()
            .drain()
            .filter_map(|(_, source)| source.upgrade())
            .collect();
        for source in sources {
            let wait = source.reader.waiter.borrow_mut().take();
            if let Some(wait) = wait {
                wait.waker.wake();
            }
        }
    }
}

impl Future for Readiness {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let engine = this.registration.0.reader.handle.engine()?;
        if this.filter == libc::EVFILT_READ {
            this.poll_read(&engine, cx)
        } else {
            this.poll_write(&engine, cx)
        }
    }
}

impl Drop for Readiness {
    fn drop(&mut self) {
        let Some(ticket) = self.ticket else {
            return;
        };
        let Ok(engine) = self.registration.0.reader.handle.engine() else {
            return;
        };
        let waits = &engine.waits;
        if self.filter == libc::EVFILT_READ {
            let mut waiter = self.registration.0.reader.waiter.borrow_mut();
            if waiter.as_ref().is_some_and(|wait| wait.ticket == ticket) {
                let wait = waiter.take();
                drop(waiter);
                waits.read_waiters.set(waits.read_waiters.get() - 1);
                drop(wait);
            }
            return;
        }
        if let Some(wait) = waits.take(self.key(), ticket) {
            if !waits.unstage(ticket) {
                // Delete before releasing the fd or dropping the waker.
                // ENOENT is normal for an already dequeued one-shot.
                let _ = sys::change(engine.queue(), self.event(libc::EV_DELETE, ticket));
            }
            drop(wait);
        } else {
            waits.errors.borrow_mut().remove(&ticket);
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
    fn a_read_wait_after_would_block_installs_the_filter_once() -> io::Result<()> {
        let engine = crate::Builder::new().build()?;
        let _entered = engine.enter();
        let (input, mut output) = io::pipe()?;
        let reg = engine.handle().register(input.as_fd())?;
        for round in 0..3 {
            reg.clear_ready(Interest::Readable);
            assert!(!reg.is_ready(Interest::Readable));
            let before = sys::CHANGE_CALLS.get();
            let mut wait = reg.ready(Interest::Readable);
            assert!(poll(&mut wait).is_pending());
            assert_eq!(
                sys::CHANGE_CALLS.get() - before,
                usize::from(round == 0),
                "only the first wait installs the read filter"
            );
            output.write_all(b"x")?;
            complete(&engine, &mut wait)?;
            assert!(reg.is_ready(Interest::Readable));
            io::Read::read_exact(&mut &input, &mut [0])?;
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
