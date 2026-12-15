//! Descriptors registered with an engine, and the waits for a read or a
//! write of one to be worth making.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::io;
use std::mem;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::pin::Pin;
use std::ptr;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker};

use ruio_engine::LocalWaker;

use crate::Interest;
use crate::engine::{Handle, Inner};
use crate::portable::PORTABLE;
use crate::sys::{self, Event};

/// The key the unparkers' eventfd is watched with, which is no
/// registration's: a slot's generations start at one.
pub(crate) const WAKE: u64 = 0;

/// The generations a slot goes through, one for each registration it
/// holds, which a key tells apart: as many as leave a key's high bit
/// clear, which is set in the tickets of the waits that follow a task.
const GENERATIONS: u32 = (PORTABLE >> 32) as u32 - 1;

/// What an instance reports of a descriptor in one direction: that a call
/// in it is worth making again. The descriptor is a registration's, or
/// one of a wait that follows its task, by the key it was watched with.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Report {
    key: u64,
    interest: Interest,
    /// Whether the stream has ended.
    ended: bool,
}

/// The key `report`'s descriptor is watched with.
#[inline]
pub(crate) fn ticket(report: &Report) -> u64 {
    report.key
}

#[inline]
pub(crate) fn interest(report: &Report) -> Option<Interest> {
    Some(report.interest)
}

/// Whether `report` is of the end of the stream.
#[inline]
pub(crate) fn eof(report: &Report) -> bool {
    report.ended
}

/// None: an instance refuses a descriptor as it is asked to watch it, and
/// reports no failure after.
#[inline]
pub(crate) fn error(_report: &Report) -> Option<i32> {
    None
}

impl Report {
    /// What `event` reports, a direction at a time, reads first: nothing,
    /// if it is the unparkers' eventfd's.
    pub(crate) fn of(event: Event) -> impl Iterator<Item = Self> {
        let Event { events, u64: key } = event;
        // An error or a hang-up is found by a call in either direction.
        let broken = events & sys::BROKEN != 0;
        let ended = events & sys::END != 0;
        let ready = [
            (Interest::Readable, events & sys::READABLE != 0),
            (Interest::Writable, events & sys::WRITABLE != 0),
        ];
        ready
            .into_iter()
            .filter(move |&(_, ready)| key != WAKE && (ready || broken))
            .map(move |(interest, _)| Self {
                key,
                interest,
                ended,
            })
    }

    /// The key of the descriptor reported.
    pub(crate) fn key(self) -> u64 {
        self.key
    }
}

/// The registrations of an engine by the keys the instance reports them
/// with: a slot's index in the low half, and in the high half the
/// generation of the slot, which tells its registration from those the
/// slot held before.
#[derive(Default)]
struct Table {
    slots: Vec<Slot>,
    /// The first of the free slots, each of which names the next.
    free: Option<u32>,
}

struct Slot {
    generation: u32,
    entry: Entry,
}

enum Entry {
    Free { next: Option<u32> },
    Taken(Weak<Source>),
}

impl Table {
    /// Takes a slot for a registration about to be made, and returns the
    /// key of its events.
    fn take(&mut self) -> io::Result<u64> {
        let key = |index: u32, generation: u32| u64::from(generation) << 32 | u64::from(index);
        if let Some(index) = self.free {
            let slot = &mut self.slots[index as usize];
            let Entry::Free { next } = slot.entry else {
                unreachable!("the free list holds free slots");
            };
            self.free = next;
            slot.generation += 1;
            slot.entry = Entry::Taken(Weak::new());
            return Ok(key(index, slot.generation));
        }
        let index = u32::try_from(self.slots.len())
            .map_err(|_| io::Error::other("epoll readiness slots exhausted"))?;
        self.slots.push(Slot {
            generation: 1,
            entry: Entry::Taken(Weak::new()),
        });
        Ok(key(index, 1))
    }

    fn slot(&mut self, key: u64) -> &mut Slot {
        &mut self.slots[key as u32 as usize]
    }

    /// Puts the registration made for `key` in its slot.
    fn fill(&mut self, key: u64, source: Weak<Source>) {
        self.slot(key).entry = Entry::Taken(source);
    }

    /// Frees the slot of `key` for another registration, unless it has
    /// been through every generation a key can tell apart.
    fn free(&mut self, key: u64) {
        let next = self.free;
        let slot = self.slot(key);
        slot.entry = Entry::Free { next };
        if slot.generation != GENERATIONS {
            self.free = Some(key as u32);
        }
    }

    /// The registration `key` names, if it is still there.
    fn get(&self, key: u64) -> Option<Rc<Source>> {
        match self.slots.get(key as u32 as usize)? {
            Slot {
                generation,
                entry: Entry::Taken(source),
            } if u64::from(*generation) == key >> 32 => source.upgrade(),
            _ => None,
        }
    }
}

/// How a wait wakes the task waiting on it. A `Local` wake is only ever
/// consumed through [`Sources::release`] or [`Sources::wake_local`].
enum Wake {
    Local(*const ()),
    Foreign(Waker),
}

impl fmt::Debug for Wake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(_) => f.write_str("Local"),
            Self::Foreign(waker) => f.debug_tuple("Foreign").field(waker).finish(),
        }
    }
}

/// A wait that is pending in one direction of a registration: the ticket
/// that tells it from the waits before it, and its task.
#[derive(Debug)]
struct Pending {
    ticket: u64,
    wake: Wake,
}

/// The registrations of an engine.
#[derive(Default)]
pub(crate) struct Sources {
    table: RefCell<Table>,
    /// How many registrations the instance watches. With none it has
    /// nothing to report but an unpark.
    watched: Cell<usize>,
    /// How many waits are pending.
    waiting: Cell<usize>,
    /// The executor's thread-local waker hooks, when registered.
    local: Cell<Option<LocalWaker>>,
}

impl Sources {
    #[inline]
    pub(crate) fn set_local(&self, local: LocalWaker) {
        self.local.set(Some(local));
    }

    /// Whether the instance watches a descriptor, and so may have
    /// something to report of one.
    #[inline]
    pub(crate) fn watched(&self) -> bool {
        self.watched.get() != 0
    }

    /// Whether a task waits for a descriptor.
    #[inline]
    pub(crate) fn waiting(&self) -> bool {
        self.waiting.get() != 0
    }

    /// How to wake the task `waker` wakes: by the reference the executor
    /// counts, if the task is its own, and by a clone otherwise, which is
    /// the caller's code.
    #[inline]
    fn wake_of(&self, waker: &Waker) -> Wake {
        if let Some(local) = self.local.get()
            && ptr::eq(waker.vtable(), local.vtable)
            // SAFETY: the vtable matches the local executor's, so `data` names
            // a live task that `retain` counts on this thread.
            && unsafe { (local.retain)(waker.data()) }
        {
            Wake::Local(waker.data())
        } else {
            Wake::Foreign(waker.clone())
        }
    }

    #[inline]
    fn will_wake(&self, wake: &Wake, waker: &Waker) -> bool {
        match wake {
            Wake::Local(data) => {
                ptr::eq(*data, waker.data())
                    && self
                        .local
                        .get()
                        .is_some_and(|local| ptr::eq(waker.vtable(), local.vtable))
            }
            Wake::Foreign(current) => current.will_wake(waker),
        }
    }

    /// Lets go of the task of `wake` unwoken, and returns any waker that
    /// is not the executor's, for the caller to drop with nothing borrowed.
    #[inline]
    #[must_use]
    fn release(&self, wake: Wake) -> Option<Waker> {
        match wake {
            Wake::Local(data) => {
                let local = self.local.get().expect("local wake without local waker");
                // SAFETY: `data` was retained through this engine's local waker.
                unsafe { (local.release)(data) };
                None
            }
            Wake::Foreign(waker) => Some(waker),
        }
    }

    /// Wakes a task of the executor's at once, which runs no code of the
    /// task's, and returns any other waker for the caller to call.
    #[inline]
    fn wake_local(&self, wake: Wake) -> Option<Waker> {
        match wake {
            Wake::Local(data) => {
                let local = self.local.get().expect("local wake without local waker");
                // SAFETY: `data` was retained through this engine's local waker
                // and is woken and released once on the engine's thread.
                unsafe { (local.wake_release)(data) };
                None
            }
            Wake::Foreign(waker) => Some(waker),
        }
    }

    /// Whether the wait `ticket` is still the one pending in `waiter`,
    /// having given it `waker` to wake in place of the waker it had.
    fn keep(&self, waiter: &RefCell<Option<Pending>>, ticket: u64, waker: &Waker) -> bool {
        let pending =
            |wait: &Option<Pending>| wait.as_ref().is_some_and(|wait| wait.ticket == ticket);
        match &*waiter.borrow() {
            Some(wait) if wait.ticket == ticket => {
                if self.will_wake(&wait.wake, waker) {
                    return true;
                }
            }
            _ => return false,
        }
        // Held, and let go of, with nothing borrowed: a waker that is not
        // the executor's is the caller's code, which may wait on the
        // registration itself.
        let wake = self.wake_of(waker);
        let replaced = match &mut *waiter.borrow_mut() {
            wait if pending(wait) => wait.replace(Pending { ticket, wake }).map(|old| old.wake),
            _ => Some(wake),
        };
        if let Some(replaced) = replaced {
            drop(self.release(replaced));
        }
        pending(&waiter.borrow())
    }

    /// Records what `report` says of its registration, wakes the wait its
    /// direction had if the task is the executor's own, and returns any
    /// other task's waker for the caller to call.
    pub(crate) fn deliver(&self, report: Report) -> Option<Waker> {
        // Not there if the registration was dropped after the report was
        // taken.
        let source = self.table.borrow().get(report.key)?;
        if report.ended && report.interest == Interest::Readable {
            source.ended.set(true);
        }
        let direction = &source.directions[report.interest.index()];
        direction.ready.set(true);
        let wait = direction.waiter.borrow_mut().take()?;
        self.waiting.set(self.waiting.get() - 1);
        // The waiter is gone before its task can poll, or wait again.
        self.wake_local(wait.wake)
    }
}

impl Drop for Sources {
    fn drop(&mut self) {
        // Handles are weak: a task woken here finds the engine gone when
        // it polls its wait again.
        let sources: Vec<_> = self
            .table
            .get_mut()
            .slots
            .drain(..)
            .filter_map(|slot| match slot.entry {
                Entry::Taken(source) => source.upgrade(),
                Entry::Free { .. } => None,
            })
            .collect();
        for source in sources {
            for direction in &source.directions {
                let wait = direction.waiter.borrow_mut().take();
                if let Some(waker) = wait.and_then(|wait| self.wake_local(wait.wake)) {
                    waker.wake();
                }
            }
        }
    }
}

impl Handle {
    /// Registers a borrowed descriptor by duplicating it once. The caller
    /// may close the original without invalidating a wait, even a
    /// forgotten one.
    ///
    /// # Errors
    ///
    /// With [`io::ErrorKind::BrokenPipe`] once the engine is gone, or if
    /// the descriptor cannot be duplicated.
    pub fn register(&self, fd: BorrowedFd<'_>) -> io::Result<Registration> {
        self.engine()?;
        self.register_owned(fd.try_clone_to_owned()?)
    }

    /// Registers a descriptor by taking ownership, without duplicating it.
    /// Neither registration method changes its blocking mode.
    ///
    /// # Errors
    ///
    /// With [`io::ErrorKind::BrokenPipe`] once the engine is gone.
    pub fn register_owned(&self, fd: OwnedFd) -> io::Result<Registration> {
        let engine = self.engine()?;
        let mut table = engine.sources.table.borrow_mut();
        let key = table.take()?;
        let source = Rc::new(Source {
            watch: Watch {
                handle: self.clone(),
                key,
                fd: fd.as_raw_fd(),
                watched: Default::default(),
            },
            directions: Default::default(),
            ended: Cell::new(false),
            fd,
        });
        table.fill(key, Rc::downgrade(&source));
        Ok(Registration(source))
    }
}

/// A descriptor bound to one engine. Clones and waits share the owned
/// descriptor, which the engine's instance does not watch until a wait is
/// polled. From the first wait in a direction on, until the descriptor
/// closes or is taken back, the instance reports each time a call in that
/// direction becomes worth making, and the registration keeps what it
/// reported: whether a call may make progress. Keep sockets nonblocking.
#[derive(Clone, Debug)]
pub struct Registration(Rc<Source>);

/// A registered descriptor and what the engine knows of it.
#[derive(Debug)]
struct Source {
    // Dropped before the descriptor, which it names to the instance.
    watch: Watch,
    /// What is known of reads and of writes, by [`Interest::index`].
    directions: [Direction; 2],
    /// Whether the peer has ended the stream, after which a read of it
    /// never blocks.
    ended: Cell<bool>,
    fd: OwnedFd,
}

/// A registration's slot among its engine's, and its descriptor's place in
/// the engine's instance once a wait has put it there.
#[derive(Debug)]
struct Watch {
    handle: Handle,
    key: u64,
    /// The registration's descriptor, which is open for as long as this is
    /// there to name it.
    fd: RawFd,
    /// The directions the instance watches, by [`Interest::index`].
    watched: [Cell<bool>; 2],
}

impl Watch {
    fn watched(&self) -> [bool; 2] {
        [self.watched[0].get(), self.watched[1].get()]
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        // An engine that is gone took its instance with it, and what that
        // watched.
        let Ok(engine) = self.handle.engine() else {
            return;
        };
        let sources = &engine.sources;
        if self.watched().contains(&true) {
            sys::unwatch(engine.instance(), self.fd);
            sources.watched.set(sources.watched.get() - 1);
        }
        sources.table.borrow_mut().free(self.key);
    }
}

/// What a registration knows of its reads, or of its writes.
#[derive(Debug)]
struct Direction {
    /// Whether a call may make progress: cleared when one would block, and
    /// set again by the instance's next report.
    ready: Cell<bool>,
    /// The ticket of the latest wait.
    waits: Cell<u64>,
    waiter: RefCell<Option<Pending>>,
}

impl Default for Direction {
    /// A call is worth making until one has been seen to block.
    fn default() -> Self {
        Self {
            ready: Cell::new(true),
            waits: Cell::new(0),
            waiter: RefCell::new(None),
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
    /// its flags, which the engine watches no more. Returns the
    /// registration unchanged if a clone or a readiness future still holds
    /// it. Each wait owns a clone until drop, so a successful extraction
    /// cannot strand a live wait.
    pub fn try_into_owned_fd(self) -> Result<OwnedFd, Self> {
        let Source { watch, fd, .. } = Rc::try_unwrap(self.0).map_err(Self)?;
        // Another engine may come to register the descriptor: this one
        // must not go on reporting it.
        drop(watch);
        Ok(fd)
    }

    /// Whether this registration's engine is the one currently entered on
    /// this thread. Detached I/O must be driven by that engine.
    pub fn is_current(&self) -> bool {
        self.0.watch.handle.is_current()
    }

    /// Whether the last turn of this registration's engine, a submit or a
    /// park, delivered reports of more than one descriptor: a measure of
    /// the load on the thread. A thread that waits on one peer at a time,
    /// as a single connection's does, sees one descriptor a turn, in
    /// whichever of its directions; a loaded one sees several.
    #[inline]
    pub fn reported_several_last_turn(&self) -> bool {
        self.0.watch.handle.reported_several_last_turn()
    }

    /// Waits for a read to be worth retrying (including at the end of the
    /// stream or on a socket error) from the first poll on, whatever
    /// readiness was known before.
    pub fn readable(&self) -> Readiness {
        self.wait(Interest::Readable, Mode::Level)
    }

    /// Waits for a write to be worth retrying (including on a socket
    /// error) from the first poll on, whatever readiness was known before.
    pub fn writable(&self) -> Readiness {
        self.wait(Interest::Writable, Mode::Level)
    }

    /// Whether the engine watches the descriptor's reads and the
    /// registration knows that a stream read would block.
    #[inline]
    pub fn is_read_drained(&self) -> bool {
        self.0.watch.watched[Interest::Readable.index()].get() && !self.is_ready(Interest::Readable)
    }

    /// Whether a syscall in `interest` may make progress. It may not once
    /// [`clear_ready`](Self::clear_ready) has recorded that one would
    /// block, until the engine reports the direction ready again.
    #[inline]
    pub fn is_ready(&self, interest: Interest) -> bool {
        self.0.directions[interest.index()].ready.get()
    }

    /// Records that a syscall in `interest` would block. Call it before the
    /// engine turns again, so that it cannot discard readiness the kernel
    /// reports after the syscall.
    #[inline]
    pub fn clear_ready(&self, interest: Interest) {
        self.0.directions[interest.index()].ready.set(false);
    }

    /// Records a read of `read` of `requested` bytes from a byte stream. A
    /// short read has drained the stream: any byte that arrives after it
    /// is reported, so the next read would block until one is. A stream
    /// that has ended stays ready. Only for stream sockets: a short read
    /// from a datagram socket or a terminal leaves no such knowledge.
    pub fn stream_read(&self, read: usize, requested: usize) {
        if read != 0 && read < requested && !self.0.ended.get() {
            self.clear_ready(Interest::Readable);
        }
    }

    /// Waits until a syscall in `interest` may make progress, after
    /// [`clear_ready`](Self::clear_ready). The wait is ready at once if the
    /// engine has reported the direction ready since; otherwise it has the
    /// engine watch the direction if need be and waits for its next
    /// report, with no call to the kernel once the direction is watched.
    pub fn ready(&self, interest: Interest) -> Readiness {
        self.wait(interest, Mode::Edge)
    }

    fn wait(&self, interest: Interest, mode: Mode) -> Readiness {
        Readiness {
            registration: self.clone(),
            interest,
            mode,
            ticket: None,
        }
    }
}

/// A readiness hint. One read and one write may wait concurrently per
/// registration; a second outstanding wait in the same direction fails
/// with [`io::ErrorKind::AlreadyExists`] rather than displacing the first.
/// Dropping this future cancels only its own wait; the engine goes on
/// watching the descriptor.
#[derive(Debug)]
#[must_use = "readiness is only requested when the future is polled"]
pub struct Readiness {
    registration: Registration,
    interest: Interest,
    mode: Mode,
    /// The wait's ticket among its direction's, once it is pending.
    ticket: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mode {
    /// Ready once the descriptor is ready after the first poll: the kernel
    /// looks at it anew.
    Level,
    /// Ready at once if the engine has reported the direction ready since
    /// a call last would block, and otherwise at its next report.
    Edge,
}

impl Readiness {
    /// Why a second wait in a direction fails.
    fn taken() -> io::Error {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            "another readiness wait is pending in this direction",
        )
    }

    /// Has `engine` report the wait's direction from now on: by watching
    /// it, which reports what holds now, and for a level wait in a
    /// direction watched already by having the kernel look at the
    /// descriptor anew, with what the engine took of it before forgotten.
    fn arm(&self, engine: &Inner) -> io::Result<()> {
        let source = &*self.registration.0;
        let watch = &source.watch;
        let mut directions = watch.watched();
        let watched = directions.contains(&true);
        if mem::replace(&mut directions[self.interest.index()], true) {
            if self.mode == Mode::Edge {
                return Ok(());
            }
            engine.forget(watch.key);
        }
        sys::watch(engine.instance(), watch.fd, watch.key, directions, watched)?;
        watch.watched[self.interest.index()].set(true);
        if !watched {
            let sources = &engine.sources;
            sources.watched.set(sources.watched.get() + 1);
        }
        Ok(())
    }
}

impl Future for Readiness {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let source = &*this.registration.0;
        let engine = source.watch.handle.engine()?;
        let sources = &engine.sources;
        let direction = &source.directions[this.interest.index()];
        if let Some(ticket) = this.ticket {
            if sources.keep(&direction.waiter, ticket, cx.waker()) {
                return Poll::Pending;
            }
            // Only a report takes the waiter of a wait that lives.
            this.ticket = None;
            return Poll::Ready(Ok(()));
        }
        // What the wait finds without waiting: its direction ready, for an
        // edge wait, or another wait in its place.
        let settled = || {
            if this.mode == Mode::Edge && direction.ready.get() {
                Some(Ok(()))
            } else if direction.waiter.borrow().is_some() {
                Some(Err(Self::taken()))
            } else {
                None
            }
        };
        if let Some(result) = settled() {
            return Poll::Ready(result);
        }
        // A waker that is not the executor's is cloned, which is the
        // caller's code and may wait on the registration itself: nothing
        // is borrowed across it, and what it may have changed is looked at
        // again after it.
        let wake = sources.wake_of(cx.waker());
        if let Some(result) = settled().or_else(|| this.arm(&engine).err().map(Err)) {
            drop(sources.release(wake));
            return Poll::Ready(result);
        }
        // A level wait starts from what the kernel says next, not from what
        // the registration knew, which a wait that could not be armed
        // leaves as it was.
        direction.ready.set(false);
        let ticket = direction.waits.get().wrapping_add(1);
        direction.waits.set(ticket);
        *direction.waiter.borrow_mut() = Some(Pending { ticket, wake });
        sources.waiting.set(sources.waiting.get() + 1);
        this.ticket = Some(ticket);
        Poll::Pending
    }
}

impl Drop for Readiness {
    fn drop(&mut self) {
        let Some(ticket) = self.ticket else {
            return;
        };
        let source = &*self.registration.0;
        let wait = {
            let mut waiter = source.directions[self.interest.index()].waiter.borrow_mut();
            waiter.take_if(|wait| wait.ticket == ticket)
        };
        // An engine that is gone has woken its waiters.
        if let Some(wait) = wait
            && let Ok(engine) = source.watch.handle.engine()
        {
            let sources = &engine.sources;
            sources.waiting.set(sources.waiting.get() - 1);
            drop(sources.release(wait.wake));
        }
    }
}
