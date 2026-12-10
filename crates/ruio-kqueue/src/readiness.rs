use std::cell::{Cell, RefCell};
use std::fmt;
use std::io;
use std::mem::{self, MaybeUninit};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
use std::pin::Pin;
use std::ptr;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker};

use ruio_engine::LocalWaker;

use crate::engine::Inner;
use crate::portable::PORTABLE;
use crate::sys::{self, Event};
use crate::{Handle, Interest};

// Bound the time an arm or engine turn spends installing earlier changes.
pub(crate) const ADD_BATCH: usize = 32;

/// Sentinel for the end of the free-slot list in [`SourceTable`].
const NO_FREE: u32 = u32::MAX;

/// Low 32 bits of a local `udata` ticket hold the slot index.
const SLOT_MASK: u64 = u32::MAX as u64;

/// Maximum 31-bit generation stored in bits 32..62, keeping bit 63 clear for
/// [`PORTABLE`].
const MAX_GEN: u32 = (1 << 31) - 1;

#[inline]
fn encode_ticket(slot: u32, generation: u32) -> u64 {
    let ticket = (u64::from(generation) << 32) | u64::from(slot);
    debug_assert_eq!(ticket & PORTABLE, 0);
    ticket
}

#[inline]
fn ticket_slot(ticket: u64) -> usize {
    (ticket & SLOT_MASK) as usize
}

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
        let (slot, key) = engine.waits.alloc_slot()?;
        let source = Rc::new(Source {
            reader: Reader {
                handle: self.clone(),
                slot,
                key: Cell::new(key),
                wait_seq: Cell::new(0),
                installed: Cell::new(false),
                ready: Cell::new(true),
                left: Cell::new(0),
                eof: Cell::new(false),
                waiter: RefCell::new(None),
                error: Cell::new(None),
            },
            writer: Writer {
                waiter: RefCell::new(None),
                error: Cell::new(None),
            },
            fd,
        });
        engine.waits.attach(slot, Rc::downgrade(&source));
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

/// The registered descriptor and its read and write wait state.
#[derive(Debug)]
struct Source {
    // Drops before the descriptor closes, freeing the slab slot and
    // unstaging any queued read filter install.
    reader: Reader,
    writer: Writer,
    fd: OwnedFd,
}

/// What the engine knows of a registration's reads.
#[derive(Debug)]
struct Reader {
    handle: Handle,
    /// Slab slot index in `Waits.sources`.
    slot: u32,
    /// The `udata` the read filter reports with. A level wait installs a
    /// new one, so that no event the engine took before can complete it.
    key: Cell<u64>,
    /// Distinguishes successive read waits on this registration without
    /// touching the slab on edge-triggered polls.
    wait_seq: Cell<u64>,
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
    /// The kernel's error installing the filter, tagged with the wait ticket.
    error: Cell<Option<(u64, i32)>>,
}

/// What the engine knows of a registration's one-shot write wait.
#[derive(Debug)]
struct Writer {
    waiter: RefCell<Option<Pending>>,
    /// The kernel's error installing a batched write filter, tagged with its
    /// ticket so a subsequent wait does not hide an uncollected error.
    error: Cell<Option<(u64, i32)>>,
}

impl Drop for Reader {
    fn drop(&mut self) {
        if let Ok(engine) = self.handle.engine() {
            engine
                .waits
                .forget(self.slot, self.key.get(), self.installed.get());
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
        let Source {
            reader,
            writer: _,
            fd,
        } = Rc::try_unwrap(self.0).map_err(Self)?;
        let installed = reader.installed.get();
        let key = reader.key.get();
        let engine = reader.handle.engine();
        let was_staged = installed
            && engine
                .as_ref()
                .is_ok_and(|engine| engine.waits.unstage(libc::EVFILT_READ, key));
        drop(reader);
        // Another engine may register the descriptor; this one must not go
        // on reporting it. If the install was still staged and just unstaged,
        // it never reached the kernel and needs no EV_DELETE.
        if installed
            && !was_staged
            && let Ok(engine) = engine
        {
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

    /// Whether an edge-triggered read filter is installed and the registration
    /// currently knows that a stream read would block.
    #[inline]
    pub fn is_read_drained(&self) -> bool {
        let reader = &self.0.reader;
        reader.installed.get() && !reader.ready.get()
    }

    /// Estimate of unread bytes reported by the latest `EVFILT_READ` event
    /// (`kevent64_s.data`), less bytes already consumed via
    /// [`stream_read`](Self::stream_read). Returns `0` before any read event
    /// has arrived or after [`clear_ready`](Self::clear_ready) marks the
    /// descriptor drained.
    #[inline]
    pub fn read_available(&self) -> usize {
        let left = self.0.reader.left.get();
        if left > 0 { left as usize } else { 0 }
    }

    /// Whether a syscall in `interest` may make progress. A read may not
    /// once [`clear_ready`](Self::clear_ready) has recorded that one would
    /// block, until the read filter reports readiness again. A write is
    /// always worth trying.
    #[inline]
    pub fn is_ready(&self, interest: Interest) -> bool {
        interest == Interest::Writable || self.0.reader.ready.get()
    }

    /// Records that a syscall in `interest` would block. Call it before the
    /// engine turns again, so that it cannot discard readiness the kernel
    /// reports after the syscall.
    pub fn clear_ready(&self, interest: Interest) {
        if interest == Interest::Readable {
            self.0.reader.ready.set(false);
            self.0.reader.left.set(0);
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
/// installed. When the engine is entered on the current thread, filter
/// installs and one-shot write re-arms are staged and piggybacked onto the
/// next `kevent64` turn (or flushed in batches of 32), returning each
/// installation error to its own wait.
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
        if let Some(ticket) = self.ticket {
            {
                let waiter = reader.waiter.borrow();
                if let Some(wait) = waiter.as_ref()
                    && wait.ticket == ticket
                {
                    if waits.will_wake(&wait.wake, cx.waker()) {
                        return Poll::Pending;
                    }
                } else {
                    // Only delivery can remove our ticket while this future lives.
                    self.ticket = None;
                    return Poll::Ready(take_error(&reader.error, ticket));
                }
            }
            // Clone outside the borrow: an arbitrary foreign waker can re-enter.
            let wake = waits.wake_of(cx.waker());
            let old = {
                let mut waiter = reader.waiter.borrow_mut();
                if let Some(wait) = waiter.as_mut()
                    && wait.ticket == ticket
                {
                    Some(mem::replace(&mut wait.wake, wake))
                } else {
                    drop(waiter);
                    drop(waits.release(wake));
                    self.ticket = None;
                    return Poll::Ready(take_error(&reader.error, ticket));
                }
            };
            if let Some(old) = old {
                drop(waits.release(old));
            }
            return Poll::Pending;
        }
        if self.mode == Mode::Edge && reader.ready.get() {
            return Poll::Ready(Ok(()));
        }
        // Fast path: local executor waker on an already-installed edge-triggered
        // read filter. Retaining a local task cannot re-enter user code, so one
        // borrow suffices to check occupancy and install the waiter.
        if self.mode == Mode::Edge
            && reader.installed.get()
            && let Some(wake) = waits.try_local_wake(cx.waker())
        {
            let mut waiter = reader.waiter.borrow_mut();
            if waiter.is_some() {
                drop(waiter);
                drop(waits.release(wake));
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "another readiness wait is pending in this direction",
                )));
            }
            let ticket = reader.wait_seq.get().wrapping_add(1);
            reader.wait_seq.set(ticket);
            *waiter = Some(Pending { ticket, wake });
            waits.read_waiters.set(waits.read_waiters.get() + 1);
            self.ticket = Some(ticket);
            return Poll::Pending;
        }
        if reader.waiter.borrow().is_some() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "another readiness wait is pending in this direction",
            )));
        }
        // Obtain the wake outside any RefCell borrow; a foreign waker clone
        // can re-enter and arm another wait or make this registration ready.
        let wake = waits.wake_of(cx.waker());
        if self.mode == Mode::Edge && reader.ready.get() {
            drop(waits.release(wake));
            return Poll::Ready(Ok(()));
        }
        if reader.waiter.borrow().is_some() {
            drop(waits.release(wake));
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "another readiness wait is pending in this direction",
            )));
        }
        let ticket = reader.wait_seq.get().wrapping_add(1);
        reader.wait_seq.set(ticket);
        let install = match self.mode {
            Mode::Level => {
                // Forget what was known and have the kernel evaluate the
                // descriptor anew, reporting under a key no event the engine
                // took before can carry.
                let new_key = match waits.rekey(reader) {
                    Ok(key) => key,
                    Err(err) => {
                        drop(waits.release(wake));
                        return Poll::Ready(Err(err));
                    }
                };
                reader.ready.set(false);
                reader.key.set(new_key);
                true
            }
            Mode::Edge => !reader.installed.get(),
        };
        let full = if install {
            let event = self.event(libc::EV_ADD | libc::EV_CLEAR, reader.key.get());
            match waits.arm(engine.queue(), event, engine.is_current()) {
                Ok(full) => {
                    if !reader.installed.replace(true) {
                        waits
                            .installed_readers
                            .set(waits.installed_readers.get() + 1);
                    }
                    full
                }
                Err(err) => {
                    drop(waits.release(wake));
                    return Poll::Ready(Err(err));
                }
            }
        } else {
            false
        };
        *reader.waiter.borrow_mut() = Some(Pending { ticket, wake });
        waits.read_waiters.set(waits.read_waiters.get() + 1);
        self.ticket = Some(ticket);
        if full {
            engine.flush_local();
        }
        Poll::Pending
    }

    fn poll_write(&mut self, engine: &Inner, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let source = &self.registration.0;
        let writer = &source.writer;
        let waits = &engine.waits;
        if let Some(ticket) = self.ticket {
            {
                let waiter = writer.waiter.borrow();
                if let Some(wait) = waiter.as_ref()
                    && wait.ticket == ticket
                {
                    if waits.will_wake(&wait.wake, cx.waker()) {
                        return Poll::Pending;
                    }
                } else {
                    // Only delivery can remove our ticket while this future lives.
                    self.ticket = None;
                    return Poll::Ready(take_error(&writer.error, ticket));
                }
            }
            // Clone outside the borrow: an arbitrary foreign waker can re-enter.
            let wake = waits.wake_of(cx.waker());
            let old = {
                let mut waiter = writer.waiter.borrow_mut();
                if let Some(wait) = waiter.as_mut()
                    && wait.ticket == ticket
                {
                    Some(mem::replace(&mut wait.wake, wake))
                } else {
                    drop(waiter);
                    drop(waits.release(wake));
                    self.ticket = None;
                    return Poll::Ready(take_error(&writer.error, ticket));
                }
            };
            if let Some(old) = old {
                drop(waits.release(old));
            }
            return Poll::Pending;
        }
        // Fast path: local executor waker cannot re-enter user code, so one
        // borrow suffices to check occupancy and install the waiter.
        let wake = if let Some(wake) = waits.try_local_wake(cx.waker()) {
            wake
        } else {
            if writer.waiter.borrow().is_some() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "another readiness wait is pending in this direction",
                )));
            }
            // Clone outside the borrow: an arbitrary foreign waker can re-enter.
            waits.wake_of(cx.waker())
        };
        let full = {
            let mut slot = writer.waiter.borrow_mut();
            if slot.is_some() {
                drop(slot);
                drop(waits.release(wake));
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "another readiness wait is pending in this direction",
                )));
            }
            let ticket = match waits.next_write_ticket(source.reader.slot) {
                Ok(ticket) => ticket,
                Err(err) => {
                    drop(slot);
                    drop(waits.release(wake));
                    return Poll::Ready(Err(err));
                }
            };
            let event = self.event(libc::EV_ADD | libc::EV_ONESHOT, ticket);
            let full = match waits.arm(engine.queue(), event, engine.is_current()) {
                Ok(full) => full,
                Err(err) => {
                    drop(slot);
                    drop(waits.release(wake));
                    return Poll::Ready(Err(err));
                }
            };
            *slot = Some(Pending { ticket, wake });
            waits.write_waiters.set(waits.write_waiters.get() + 1);
            self.ticket = Some(ticket);
            full
        };
        if full {
            engine.flush_local();
        }
        Poll::Pending
    }
}

#[inline]
fn take_error(cell: &Cell<Option<(u64, i32)>>, ticket: u64) -> io::Result<()> {
    match cell.get() {
        Some((failed, errno)) if failed == ticket => {
            cell.set(None);
            Err(io::Error::from_raw_os_error(errno))
        }
        _ => Ok(()),
    }
}

/// How a wait wakes the task waiting on it. A `Local` wake is only ever
/// consumed through [`Waits::release`] or [`Waits::wake`].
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

#[derive(Debug)]
struct Pending {
    ticket: u64,
    wake: Wake,
}

enum SlotEntry {
    Free { next: u32 },
    Occupied(Weak<Source>),
}

struct SourceSlot {
    read_gen: u32,
    write_gen: u32,
    entry: SlotEntry,
}

struct SourceTable {
    slots: Vec<SourceSlot>,
    free: u32,
}

impl Default for SourceTable {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            free: NO_FREE,
        }
    }
}

impl SourceTable {
    fn alloc(&mut self) -> io::Result<(u32, u64)> {
        while self.free != NO_FREE {
            let index = self.free;
            let slot = &mut self.slots[index as usize];
            let SlotEntry::Free { next } = slot.entry else {
                unreachable!("free list entry must be free");
            };
            self.free = next;
            if slot.read_gen < MAX_GEN && slot.write_gen < MAX_GEN {
                slot.read_gen += 1;
                slot.entry = SlotEntry::Occupied(Weak::new());
                return Ok((index, encode_ticket(index, slot.read_gen)));
            }
        }
        let index = u32::try_from(self.slots.len())
            .ok()
            .filter(|&n| n != NO_FREE)
            .ok_or_else(|| io::Error::other("kqueue readiness slots exhausted"))?;
        self.slots.push(SourceSlot {
            read_gen: 1,
            write_gen: 0,
            entry: SlotEntry::Occupied(Weak::new()),
        });
        Ok((index, encode_ticket(index, 1)))
    }

    fn attach(&mut self, index: u32, source: Weak<Source>) {
        self.slots[index as usize].entry = SlotEntry::Occupied(source);
    }

    fn next_read_key(&mut self, index: u32) -> io::Result<u64> {
        let slot = &mut self.slots[index as usize];
        if slot.read_gen >= MAX_GEN {
            return Err(io::Error::other("kqueue readiness tickets exhausted"));
        }
        slot.read_gen += 1;
        Ok(encode_ticket(index, slot.read_gen))
    }

    fn next_write_ticket(&mut self, index: u32) -> io::Result<u64> {
        let slot = &mut self.slots[index as usize];
        if slot.write_gen >= MAX_GEN {
            return Err(io::Error::other("kqueue readiness tickets exhausted"));
        }
        slot.write_gen += 1;
        Ok(encode_ticket(index, slot.write_gen))
    }

    fn free(&mut self, index: u32) {
        let slot = &mut self.slots[index as usize];
        if slot.read_gen < MAX_GEN && slot.write_gen < MAX_GEN {
            slot.entry = SlotEntry::Free { next: self.free };
            self.free = index;
        } else {
            slot.entry = SlotEntry::Free { next: NO_FREE };
        }
    }

    #[inline]
    fn get(&self, index: usize) -> Option<Rc<Source>> {
        match self.slots.get(index)?.entry {
            SlotEntry::Occupied(ref source) => source.upgrade(),
            SlotEntry::Free { .. } => None,
        }
    }
}

#[derive(Default)]
pub(crate) struct Waits {
    /// Registrations indexed by the low 32 bits of their kernel `udata`.
    sources: RefCell<SourceTable>,
    /// How many registrations currently have an installed read filter.
    installed_readers: Cell<usize>,
    /// How many registrations have a read wait pending.
    read_waiters: Cell<usize>,
    /// How many registrations have a write wait pending.
    write_waiters: Cell<usize>,
    /// The executor's thread-local waker hooks, when registered.
    local: Cell<Option<LocalWaker>>,
    /// Number of staged changes currently queued in `adds`.
    staged: Cell<usize>,
    /// Each queued change is reserved by its wait or registration, which
    /// owns the fd and removes the change before that fd can be dropped or
    /// reused.
    adds: RefCell<Vec<Event>>,
}

impl Waits {
    #[inline]
    pub(crate) fn set_local(&self, local: LocalWaker) {
        self.local.set(Some(local));
    }

    #[inline]
    pub(crate) fn has_pending(&self) -> bool {
        self.read_waiters.get() != 0 || self.write_waiters.get() != 0
    }

    #[inline]
    pub(crate) fn has_installed_filters(&self) -> bool {
        self.installed_readers.get() != 0 || self.write_waiters.get() != 0
    }

    #[inline]
    pub(crate) fn has_staged(&self) -> bool {
        self.staged.get() != 0
    }

    #[inline]
    fn try_local_wake(&self, waker: &Waker) -> Option<Wake> {
        let local = self.local.get()?;
        if ptr::eq(waker.vtable(), local.vtable)
            // SAFETY: the vtable matches the local executor's, so `data` names
            // a live task that `retain` counts on this thread.
            && unsafe { (local.retain)(waker.data()) }
        {
            Some(Wake::Local(waker.data()))
        } else {
            None
        }
    }

    #[inline]
    fn wake_of(&self, waker: &Waker) -> Wake {
        self.try_local_wake(waker)
            .unwrap_or_else(|| Wake::Foreign(waker.clone()))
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

    #[inline]
    fn wake(&self, wake: Wake) {
        if let Some(waker) = self.wake_local(wake) {
            waker.wake();
        }
    }

    fn alloc_slot(&self) -> io::Result<(u32, u64)> {
        self.sources.borrow_mut().alloc()
    }

    fn attach(&self, slot: u32, source: Weak<Source>) {
        self.sources.borrow_mut().attach(slot, source);
    }

    /// Reports `reader`'s read filter under a new key from now on. An install
    /// still staged under the old key must not overwrite the new one.
    fn rekey(&self, reader: &Reader) -> io::Result<u64> {
        let new_key = self.sources.borrow_mut().next_read_key(reader.slot)?;
        self.unstage(libc::EVFILT_READ, reader.key.get());
        Ok(new_key)
    }

    fn next_write_ticket(&self, slot: u32) -> io::Result<u64> {
        self.sources.borrow_mut().next_write_ticket(slot)
    }

    fn forget(&self, slot: u32, read_key: u64, read_installed: bool) {
        if read_installed {
            self.installed_readers.set(self.installed_readers.get() - 1);
        }
        self.sources.borrow_mut().free(slot);
        self.unstage(libc::EVFILT_READ, read_key);
    }

    /// Stages a change for the entered engine's next `kevent64` call (or
    /// installs it synchronously when polled outside an entered engine).
    /// Returns whether the staged batch is full and must be flushed now.
    fn arm(&self, queue: &OwnedFd, event: Event, current: bool) -> io::Result<bool> {
        if current {
            return Ok(self.stage(event));
        }
        sys::change(queue, event)?;
        Ok(false)
    }

    fn stage(&self, mut event: Event) -> bool {
        let mut adds = self.adds.borrow_mut();
        if adds.capacity() == 0 {
            adds.reserve_exact(ADD_BATCH);
        }
        event.flags |= libc::EV_RECEIPT;
        adds.push(event);
        let len = adds.len();
        self.staged.set(len);
        len == ADD_BATCH
    }

    fn unstage(&self, filter: i16, udata: u64) -> bool {
        if self.staged.get() == 0 {
            return false;
        }
        let mut adds = self.adds.borrow_mut();
        if let Some(index) = adds
            .iter()
            .position(|add| add.filter == filter && add.udata == udata)
        {
            adds.remove(index);
            self.staged.set(adds.len());
            return true;
        }
        false
    }

    /// Moves all staged filter changes into `out`, clearing `EV_RECEIPT` so
    /// the engine can submit them directly in its `kevent64` wait call.
    pub(crate) fn take_staged(&self, out: &mut [MaybeUninit<Event>]) -> usize {
        if self.staged.get() == 0 {
            return 0;
        }
        let mut adds = self.adds.borrow_mut();
        let count = adds.len();
        debug_assert!(count <= out.len());
        for (dst, mut event) in out[..count].iter_mut().zip(adds.drain(..)) {
            event.flags &= !libc::EV_RECEIPT;
            dst.write(event);
        }
        self.staged.set(0);
        count
    }

    /// Publish errors to the engine's delivery queue, never directly to a
    /// waker: flushing is also necessary on a non-consuming `has_work` probe.
    pub(crate) fn flush(&self, queue: &OwnedFd, mut failed: impl FnMut(Event)) {
        fn reject(mut add: Event, error: &io::Error) -> Event {
            add.flags = libc::EV_ERROR;
            add.data = i64::from(error.raw_os_error().unwrap_or(libc::EIO));
            add
        }

        if self.staged.get() == 0 {
            return;
        }
        let mut adds = self.adds.borrow_mut();
        match adds.as_slice() {
            [] => {}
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
        self.staged.set(0);
    }

    pub(crate) fn deliver(&self, event: Event) {
        if let Some(waker) = self.deliver_local(event) {
            waker.wake();
        }
    }

    /// Updates readiness and wakes a local task immediately, returning any
    /// foreign waker so the caller can preserve remaining events before
    /// running user code that might re-enter the engine.
    #[inline]
    pub(crate) fn deliver_local(&self, event: Event) -> Option<Waker> {
        if event.filter == libc::EVFILT_READ {
            self.deliver_read(event)
        } else {
            self.deliver_write(event)
        }
    }

    fn deliver_read(&self, event: Event) -> Option<Waker> {
        // A miss is an event from before a level wait's new key, or for a
        // descriptor since closed.
        let source = self.sources.borrow().get(ticket_slot(event.udata))?;
        let reader = &source.reader;
        if reader.key.get() != event.udata {
            return None;
        }
        let wait = reader.waiter.borrow_mut().take();
        if event.flags & libc::EV_ERROR != 0 {
            if reader.installed.replace(false) {
                self.installed_readers.set(self.installed_readers.get() - 1);
            }
            if let Some(wait) = &wait {
                reader.error.set(Some((wait.ticket, event.data as i32)));
            }
        } else {
            reader.ready.set(true);
            reader.left.set(event.data);
            if event.flags & libc::EV_EOF != 0 {
                reader.eof.set(true);
            }
        }
        if let Some(wait) = wait {
            self.read_waiters.set(self.read_waiters.get() - 1);
            // The slot is free before the waker can poll or install a replacement.
            return self.wake_local(wait.wake);
        }
        None
    }

    fn deliver_write(&self, event: Event) -> Option<Waker> {
        let source = self.sources.borrow().get(ticket_slot(event.udata))?;
        let writer = &source.writer;
        let wait = {
            let mut waiter = writer.waiter.borrow_mut();
            if waiter.as_ref().is_some_and(|w| w.ticket == event.udata) {
                waiter.take()
            } else {
                None
            }
        };
        if let Some(wait) = wait {
            if event.flags & libc::EV_ERROR != 0 {
                writer.error.set(Some((event.udata, event.data as i32)));
            }
            self.write_waiters.set(self.write_waiters.get() - 1);
            // The slot is free before the waker can poll or install a replacement.
            return self.wake_local(wait.wake);
        }
        None
    }
}

impl Drop for Waits {
    fn drop(&mut self) {
        // Handles are weak: a task woken here will see BrokenPipe on repoll.
        let sources: Vec<_> = self
            .sources
            .get_mut()
            .slots
            .drain(..)
            .filter_map(|slot| match slot.entry {
                SlotEntry::Occupied(source) => source.upgrade(),
                SlotEntry::Free { .. } => None,
            })
            .collect();
        for source in sources {
            if let Some(wait) = source.reader.waiter.borrow_mut().take() {
                self.wake(wait.wake);
            }
            if let Some(wait) = source.writer.waiter.borrow_mut().take() {
                self.wake(wait.wake);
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
            let wait = {
                let mut waiter = self.registration.0.reader.waiter.borrow_mut();
                if waiter.as_ref().is_some_and(|wait| wait.ticket == ticket) {
                    waiter.take()
                } else {
                    None
                }
            };
            if let Some(wait) = wait {
                waits.read_waiters.set(waits.read_waiters.get() - 1);
                drop(waits.release(wait.wake));
            } else {
                let _ = take_error(&self.registration.0.reader.error, ticket);
            }
            return;
        }
        let writer = &self.registration.0.writer;
        let wait = {
            let mut waiter = writer.waiter.borrow_mut();
            if waiter.as_ref().is_some_and(|wait| wait.ticket == ticket) {
                waiter.take()
            } else {
                None
            }
        };
        if let Some(wait) = wait {
            waits.write_waiters.set(waits.write_waiters.get() - 1);
            if !waits.unstage(libc::EVFILT_WRITE, ticket) {
                // Delete before releasing the fd or dropping the waker.
                // ENOENT is normal for an already dequeued one-shot.
                let _ = sys::change(engine.queue(), self.event(libc::EV_DELETE, ticket));
            }
            drop(waits.release(wait.wake));
        } else {
            let _ = take_error(&writer.error, ticket);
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
    fn staged_arms_piggyback_onto_the_turn_kevent64_call() -> io::Result<()> {
        let engine = crate::Builder::new().build()?;
        let _entered = engine.enter();
        let handle = engine.handle();
        let (input, _writer) = io::pipe()?;
        for (width, expected_changes, expected_kevents) in [(1, 1, 1), (16, 1, 1), (128, 4, 5)] {
            let mut waits = (0..width)
                .map(|_| Ok(handle.register(input.as_fd())?.readable()))
                .collect::<io::Result<Vec<_>>>()?;
            let before_changes = sys::CHANGE_CALLS.get();
            let before_kevents = sys::KEVENT_CALLS.get();
            for wait in &mut waits {
                assert!(poll(wait).is_pending());
            }
            engine.submit()?;
            assert_eq!(
                sys::CHANGE_CALLS.get() - before_changes,
                expected_changes,
                "{width} arms change calls"
            );
            assert_eq!(
                sys::KEVENT_CALLS.get() - before_kevents,
                expected_kevents,
                "{width} arms total kevent64 calls"
            );
        }
        Ok(())
    }

    #[test]
    fn cancelling_a_staged_arm_before_turn_makes_zero_syscalls() -> io::Result<()> {
        let engine = crate::Builder::new().build()?;
        let _entered = engine.enter();
        let handle = engine.handle();
        let (_input, output) = io::pipe()?;
        let reg = handle.register(output.as_fd())?;
        let before = sys::KEVENT_CALLS.get();
        let mut wait = reg.writable();
        assert!(poll(&mut wait).is_pending());
        drop(wait);
        assert_eq!(sys::KEVENT_CALLS.get() - before, 0);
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
            assert_eq!(reg.is_read_drained(), round > 0);
            let before = sys::CHANGE_CALLS.get();
            let mut wait = reg.ready(Interest::Readable);
            assert!(poll(&mut wait).is_pending());
            assert!(reg.is_read_drained());
            assert_eq!(
                sys::CHANGE_CALLS.get() - before,
                0,
                "polling while entered stages the install until the turn"
            );
            output.write_all(b"x")?;
            complete(&engine, &mut wait)?;
            assert_eq!(
                sys::CHANGE_CALLS.get() - before,
                usize::from(round == 0),
                "only the first wait installs the read filter"
            );
            assert!(reg.is_ready(Interest::Readable));
            assert!(!reg.is_read_drained());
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
        let handle = engine.handle();
        // A kqueue cannot watch itself, even through a different fd number.
        let invalid = handle.register(handle.engine()?.queue().as_fd())?;
        // Polled outside an entered scope, an invalid add fails synchronously.
        let Poll::Ready(Err(expected)) = poll(&mut invalid.readable()) else {
            panic!("an off-engine add must report the kernel's error immediately");
        };
        let _entered = engine.enter();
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
        assert!(engine.has_work()); // Submit mixed changes without delivering.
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
            assert_eq!(adds.len(), 2);
            assert_eq!(Some(adds[1].udata), next.ticket);
        }
        // Leaving an entered scope submits its tail even without a tick.
        assert!(handle.engine()?.waits.adds.borrow().is_empty());
        complete(&engine, &mut next)?;
        assert!(poll(&mut head).is_pending());
        Ok(())
    }
}
