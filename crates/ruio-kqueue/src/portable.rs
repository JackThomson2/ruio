//! Descriptor readiness waits that follow a task to the kqueue polling it.

use std::io;
use std::mem;
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::task::{Context, Poll, Waker};

use crate::Handle;
use crate::engine::Shared;
use crate::sys::{self, Event};

/// The high bit of `udata` distinguishes portable from thread-local tickets.
pub(crate) const PORTABLE: u64 = 1 << 63;

/// Within portable tickets, bit 62 distinguishes persistent [`PortableSource`]
/// registrations from one-shot [`PortableReadiness`] waits.
const PERSISTENT: u64 = 1 << 62;

/// Sentinel for the end of a slab's free-slot list.
const NO_FREE: u32 = u32::MAX;

/// Low 32 bits of a portable `udata` ticket hold the slab slot index.
const SLOT_MASK: u64 = u32::MAX as u64;

/// Maximum 30-bit generation in bits 32..61, keeping bits 62 and 63 for tags.
const MAX_GEN: u32 = (1 << 30) - 1;

/// Low bit of `Counters::seq[0]` (`Readable`) indicates that an installed
/// edge-triggered read filter was drained by a short stream read.
const READ_DRAINED: u64 = 1;

/// Generation increment for `Counters::seq` so bit 0 remains free for
/// [`READ_DRAINED`].
const GEN_STEP: u64 = 2;

#[derive(Debug, Default)]
struct Counters {
    seq: [AtomicU64; 2],
    read_installed: AtomicBool,
    read_eof: AtomicBool,
}

impl Counters {
    #[inline]
    fn bump_read(&self) {
        let mut cur = self.seq[0].load(Ordering::Relaxed);
        loop {
            let next = (cur & !READ_DRAINED).wrapping_add(GEN_STEP);
            match self.seq[0].compare_exchange_weak(cur, next, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }

    #[inline]
    fn bump_write(&self) {
        self.seq[1].fetch_add(GEN_STEP, Ordering::Release);
    }
}

static FOREIGN: Mutex<Weak<Shared>> = Mutex::new(Weak::new());

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn foreign() -> MutexGuard<'static, Weak<Shared>> {
    lock(&FOREIGN)
}

#[inline]
fn encode_ticket(slot: u32, generation: u32, tag: u64) -> u64 {
    tag | (u64::from(generation) << 32) | u64::from(slot)
}

#[inline]
fn ticket_slot(ticket: u64) -> usize {
    (ticket & SLOT_MASK) as usize
}

#[inline]
fn ticket_gen(ticket: u64) -> u32 {
    ((ticket >> 32) & u64::from(MAX_GEN)) as u32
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
    #[inline]
    fn filter(self) -> i16 {
        match self {
            Self::Readable => libc::EVFILT_READ,
            Self::Writable => libc::EVFILT_WRITE,
        }
    }

    #[inline]
    fn index(self) -> usize {
        match self {
            Self::Readable => 0,
            Self::Writable => 1,
        }
    }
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

#[derive(Debug)]
enum OneshotEntry {
    Free { next: u32 },
    Waiting(Waker),
    Delivered(Result<ReadinessEvent, i32>),
}

#[derive(Debug)]
struct OneshotSlot {
    generation: u32,
    entry: OneshotEntry,
}

#[derive(Debug)]
struct OneshotTable {
    closed: bool,
    slots: Vec<OneshotSlot>,
    free: u32,
}

impl Default for OneshotTable {
    fn default() -> Self {
        Self {
            closed: false,
            slots: Vec::new(),
            free: NO_FREE,
        }
    }
}

impl OneshotTable {
    fn alloc(&mut self, waker: Waker) -> io::Result<u64> {
        while self.free != NO_FREE {
            let index = self.free;
            let slot = &mut self.slots[index as usize];
            let OneshotEntry::Free { next } = slot.entry else {
                unreachable!("free list entry must be free");
            };
            self.free = next;
            if slot.generation < MAX_GEN {
                slot.generation += 1;
                slot.entry = OneshotEntry::Waiting(waker);
                return Ok(encode_ticket(index, slot.generation, PORTABLE));
            }
        }
        let index = u32::try_from(self.slots.len())
            .ok()
            .filter(|&n| n != NO_FREE)
            .ok_or_else(|| io::Error::other("kqueue readiness tickets exhausted"))?;
        self.slots.push(OneshotSlot {
            generation: 1,
            entry: OneshotEntry::Waiting(waker),
        });
        Ok(encode_ticket(index, 1, PORTABLE))
    }

    fn slot_mut(&mut self, ticket: u64) -> Option<&mut OneshotSlot> {
        let slot = self.slots.get_mut(ticket_slot(ticket))?;
        if slot.generation == ticket_gen(ticket) {
            Some(slot)
        } else {
            None
        }
    }

    fn remove(&mut self, ticket: u64) -> Option<OneshotEntry> {
        let index = ticket_slot(ticket);
        let generation = ticket_gen(ticket);
        let slot = self.slots.get_mut(index)?;
        if slot.generation != generation || matches!(slot.entry, OneshotEntry::Free { .. }) {
            return None;
        }
        let next_free = if slot.generation < MAX_GEN {
            let prev = self.free;
            self.free = index as u32;
            prev
        } else {
            NO_FREE
        };
        Some(mem::replace(
            &mut slot.entry,
            OneshotEntry::Free { next: next_free },
        ))
    }
}

#[derive(Debug)]
enum SourceSlotEntry {
    Free { next: u32 },
    Occupied(Weak<Attached>),
}

#[derive(Debug)]
struct SourceSlot {
    generation: u32,
    entry: SourceSlotEntry,
}

#[derive(Debug)]
struct PersistentTable {
    closed: bool,
    slots: Vec<SourceSlot>,
    free: u32,
}

impl Default for PersistentTable {
    fn default() -> Self {
        Self {
            closed: false,
            slots: Vec::new(),
            free: NO_FREE,
        }
    }
}

impl PersistentTable {
    fn alloc(&mut self) -> io::Result<(u32, u64)> {
        while self.free != NO_FREE {
            let index = self.free;
            let slot = &mut self.slots[index as usize];
            let SourceSlotEntry::Free { next } = slot.entry else {
                unreachable!("free list entry must be free");
            };
            self.free = next;
            if slot.generation < MAX_GEN {
                slot.generation += 1;
                slot.entry = SourceSlotEntry::Occupied(Weak::new());
                return Ok((
                    index,
                    encode_ticket(index, slot.generation, PORTABLE | PERSISTENT),
                ));
            }
        }
        let index = u32::try_from(self.slots.len())
            .ok()
            .filter(|&n| n != NO_FREE)
            .ok_or_else(|| io::Error::other("kqueue readiness tickets exhausted"))?;
        self.slots.push(SourceSlot {
            generation: 1,
            entry: SourceSlotEntry::Occupied(Weak::new()),
        });
        Ok((index, encode_ticket(index, 1, PORTABLE | PERSISTENT)))
    }

    fn attach(&mut self, index: u32, source: Weak<Attached>) {
        self.slots[index as usize].entry = SourceSlotEntry::Occupied(source);
    }

    fn get(&self, ticket: u64) -> Option<Arc<Attached>> {
        let slot = self.slots.get(ticket_slot(ticket))?;
        if slot.generation != ticket_gen(ticket) {
            return None;
        }
        match &slot.entry {
            SourceSlotEntry::Occupied(source) => source.upgrade(),
            SourceSlotEntry::Free { .. } => None,
        }
    }

    fn remove(&mut self, ticket: u64) {
        let index = ticket_slot(ticket);
        let generation = ticket_gen(ticket);
        let Some(slot) = self.slots.get_mut(index) else {
            return;
        };
        if slot.generation != generation || matches!(slot.entry, SourceSlotEntry::Free { .. }) {
            return;
        }
        let next_free = if slot.generation < MAX_GEN {
            let prev = self.free;
            self.free = index as u32;
            prev
        } else {
            NO_FREE
        };
        slot.entry = SourceSlotEntry::Free { next: next_free };
    }
}

#[derive(Debug, Default)]
pub(crate) struct PortableWaits {
    oneshot: Mutex<OneshotTable>,
    sources: Mutex<PersistentTable>,
    /// Total active waiters across one-shot and persistent registrations.
    /// A busy engine tests this without locking either table.
    waiting: AtomicUsize,
}

impl PortableWaits {
    #[inline]
    pub(crate) fn has_pending(&self) -> bool {
        self.waiting.load(Ordering::Acquire) != 0
    }

    fn live_oneshot(&self) -> io::Result<MutexGuard<'_, OneshotTable>> {
        let table = lock(&self.oneshot);
        if table.closed {
            Err(io::ErrorKind::Unsupported.into())
        } else {
            Ok(table)
        }
    }

    fn remove_oneshot(&self, ticket: u64) -> Option<OneshotEntry> {
        let mut table = lock(&self.oneshot);
        let entry = table.remove(ticket);
        if matches!(entry, Some(OneshotEntry::Waiting(_))) {
            self.waiting.fetch_sub(1, Ordering::Release);
        }
        entry
    }

    pub(crate) fn deliver(&self, event: Event) {
        if event.udata & PERSISTENT != 0 {
            self.deliver_persistent(event);
        } else {
            self.deliver_oneshot(event);
        }
    }

    fn deliver_oneshot(&self, event: Event) {
        let waker = {
            let mut table = lock(&self.oneshot);
            let Some(slot) = table.slot_mut(event.udata) else {
                return; // Cancelled after kevent took the event.
            };
            if !matches!(slot.entry, OneshotEntry::Waiting(_)) {
                return;
            }
            let result = if event.flags & libc::EV_ERROR != 0 {
                Err(event.data as i32)
            } else {
                Ok(ReadinessEvent {
                    eof: event.flags & libc::EV_EOF != 0,
                })
            };
            let old = mem::replace(&mut slot.entry, OneshotEntry::Delivered(result));
            self.waiting.fetch_sub(1, Ordering::Release);
            match old {
                OneshotEntry::Waiting(waker) => waker,
                _ => unreachable!(),
            }
        };
        waker.wake();
    }

    fn deliver_persistent(&self, event: Event) {
        let source = { lock(&self.sources).get(event.udata) };
        let Some(source) = source else {
            return;
        };
        let interest = match event.filter {
            libc::EVFILT_READ => Interest::Readable,
            libc::EVFILT_WRITE => Interest::Writable,
            _ => return,
        };
        source.deliver(
            interest,
            event.flags & libc::EV_ERROR != 0,
            event.flags & libc::EV_EOF != 0,
            &self.waiting,
        );
    }

    // A poll on another thread can still hold the queue fd during engine
    // shutdown. Close admission under the table locks, not at final Arc drop.
    pub(crate) fn close(&self) {
        let oneshot_wakers: Vec<Waker> = {
            let mut table = lock(&self.oneshot);
            table.closed = true;
            table.free = NO_FREE;
            let mut drained = 0usize;
            let mut wakers = Vec::new();
            for slot in table.slots.drain(..) {
                if let OneshotEntry::Waiting(waker) = slot.entry {
                    drained += 1;
                    wakers.push(waker);
                }
            }
            if drained != 0 {
                self.waiting.fetch_sub(drained, Ordering::Release);
            }
            wakers
        };
        let sources: Vec<Arc<Attached>> = {
            let mut table = lock(&self.sources);
            table.closed = true;
            table.free = NO_FREE;
            table
                .slots
                .drain(..)
                .filter_map(|slot| match slot.entry {
                    SourceSlotEntry::Occupied(weak) => weak.upgrade(),
                    SourceSlotEntry::Free { .. } => None,
                })
                .collect()
        };
        for waker in oneshot_wakers {
            waker.wake();
        }
        for source in sources {
            source.close(&self.waiting);
        }
    }
}

#[derive(Debug)]
struct Armed {
    owner: Weak<Shared>,
    foreign: bool,
    original: RawFd,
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
            let entry = shared.portable.remove_oneshot(self.ticket);
            if matches!(entry, Some(OneshotEntry::Waiting(_))) {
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
        if let Some(armed) = &mut self.0
            && armed.matches(fd, interest)
            && armed.owner.as_ptr() == Arc::as_ptr(shared)
        {
            armed.foreign = foreign;
            let update_needed = {
                let mut table = shared.portable.live_oneshot()?;
                let Some(slot) = table.slot_mut(armed.ticket) else {
                    return Poll::Ready(Err(io::Error::other("missing portable kqueue ticket")));
                };
                match &slot.entry {
                    OneshotEntry::Waiting(old) => {
                        if old.will_wake(cx.waker()) {
                            return Poll::Pending;
                        }
                        true
                    }
                    OneshotEntry::Delivered(result) => {
                        let result = *result;
                        table.remove(armed.ticket);
                        // The one-shot fired and its ticket is gone. Drop only
                        // the private fd, without locking the table again.
                        armed.owner = Weak::new();
                        return Poll::Ready(result.map_err(io::Error::from_raw_os_error));
                    }
                    OneshotEntry::Free { .. } => {
                        return Poll::Ready(Err(io::Error::other(
                            "missing portable kqueue ticket",
                        )));
                    }
                }
            };
            if update_needed {
                // Clone and drop arbitrary wakers outside the table lock.
                let waker = cx.waker().clone();
                let old = {
                    let mut table = shared.portable.live_oneshot()?;
                    let Some(slot) = table.slot_mut(armed.ticket) else {
                        return Poll::Ready(Err(io::Error::other(
                            "missing portable kqueue ticket",
                        )));
                    };
                    match &mut slot.entry {
                        OneshotEntry::Waiting(existing) => Some(mem::replace(existing, waker)),
                        OneshotEntry::Delivered(result) => {
                            let result = *result;
                            table.remove(armed.ticket);
                            armed.owner = Weak::new();
                            drop(table);
                            drop(waker);
                            return Poll::Ready(result.map_err(io::Error::from_raw_os_error));
                        }
                        OneshotEntry::Free { .. } => {
                            drop(table);
                            drop(waker);
                            return Poll::Ready(Err(io::Error::other(
                                "missing portable kqueue ticket",
                            )));
                        }
                    }
                };
                drop(old);
                return Poll::Pending;
            }
        }
        self.0 = None;

        // A kqueue admits one filter per (fd, direction). A private fd
        // keeps independent operations from replacing one another's wait,
        // and pins the registered descriptor through cancellation.
        let dup = fd.try_clone_to_owned()?;
        let waker = cx.waker().clone();
        let ticket = {
            let mut table = shared.portable.live_oneshot()?;
            let ticket = table.alloc(waker)?;
            shared.portable.waiting.fetch_add(1, Ordering::Release);
            ticket
        };
        let armed = Armed {
            owner: Arc::downgrade(shared),
            foreign,
            original: fd.as_raw_fd(),
            fd: dup,
            interest,
            ticket,
        };
        if let Err(err) = sys::change(&shared.queue, armed.event(libc::EV_ADD | libc::EV_ONESHOT)) {
            let _ = shared.portable.remove_oneshot(ticket);
            // Avoid a second lock/delete in `Armed::drop`.
            let mut armed = armed;
            armed.owner = Weak::new();
            return Poll::Ready(Err(err));
        }
        self.0 = Some(armed);
        Poll::Pending
    }
}

/// Waiters stored inline for the common single-waiter case, spilling to a
/// vector only when multiple operations wait concurrently in one direction.
#[derive(Debug, Default)]
enum Waiters {
    #[default]
    Empty,
    One(Waiter),
    Many(Vec<Waiter>),
}

#[derive(Debug)]
struct Waiter {
    id: u64,
    waker: Waker,
}

enum Drained {
    Empty,
    One(Waker),
    Many(Vec<Waker>),
}

impl Drained {
    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(wakers) => wakers.len(),
        }
    }

    fn wake_all(self) {
        match self {
            Self::Empty => {}
            Self::One(waker) => waker.wake(),
            Self::Many(wakers) => {
                for waker in wakers {
                    waker.wake();
                }
            }
        }
    }
}

impl Waiters {
    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    fn will_wake(&self, id: u64, waker: &Waker) -> bool {
        match self {
            Self::Empty => false,
            Self::One(entry) => entry.id == id && entry.waker.will_wake(waker),
            Self::Many(entries) => entries
                .iter()
                .find(|entry| entry.id == id)
                .is_some_and(|entry| entry.waker.will_wake(waker)),
        }
    }

    /// Inserts or updates the waiter for `id`. Returns `(inserted_new, old_waker)`.
    fn upsert(&mut self, id: u64, waker: Waker) -> (bool, Option<Waker>) {
        match self {
            Self::Empty => {
                *self = Self::One(Waiter { id, waker });
                (true, None)
            }
            Self::One(existing) if existing.id == id => {
                (false, Some(mem::replace(&mut existing.waker, waker)))
            }
            Self::One(_) => {
                let Self::One(first) = mem::take(self) else {
                    unreachable!();
                };
                *self = Self::Many(vec![first, Waiter { id, waker }]);
                (true, None)
            }
            Self::Many(entries) => {
                if let Some(existing) = entries.iter_mut().find(|entry| entry.id == id) {
                    (false, Some(mem::replace(&mut existing.waker, waker)))
                } else {
                    entries.push(Waiter { id, waker });
                    (true, None)
                }
            }
        }
    }

    fn remove(&mut self, id: u64) -> Option<Waker> {
        match self {
            Self::Empty => None,
            Self::One(existing) if existing.id == id => match mem::take(self) {
                Self::One(entry) => Some(entry.waker),
                _ => unreachable!(),
            },
            Self::One(_) => None,
            Self::Many(entries) => {
                let pos = entries.iter().position(|entry| entry.id == id)?;
                let removed = entries.swap_remove(pos).waker;
                if entries.is_empty() {
                    *self = Self::Empty;
                }
                Some(removed)
            }
        }
    }

    fn take_all(&mut self) -> Drained {
        match mem::take(self) {
            Self::Empty => Drained::Empty,
            Self::One(entry) => Drained::One(entry.waker),
            Self::Many(entries) => Drained::Many(entries.into_iter().map(|e| e.waker).collect()),
        }
    }
}

#[derive(Debug)]
struct AttachedState {
    /// Private duplicate fd kept across waits on this engine, closed on detach.
    dup: Option<OwnedFd>,
    read_installed: bool,
    write_armed: bool,
    detached: bool,
    next_waiter_id: u64,
    read_waiters: Waiters,
    write_waiters: Waiters,
}

impl AttachedState {
    fn has_waiters(&self) -> bool {
        !self.read_waiters.is_empty() || !self.write_waiters.is_empty()
    }

    fn alloc_id(&mut self) -> u64 {
        let id = self.next_waiter_id;
        self.next_waiter_id = id.wrapping_add(1).max(1);
        id
    }
}

#[derive(Debug)]
struct Attached {
    owner: Weak<Shared>,
    ticket: u64,
    /// Shared monotonic counters `[Readable, Writable]`, bumped on every
    /// delivery or close so waiters can observe completion without locking.
    counters: Arc<Counters>,
    closed: AtomicBool,
    detached: AtomicBool,
    state: Mutex<AttachedState>,
}

impl Attached {
    fn new(
        shared: &Arc<Shared>,
        fd: BorrowedFd<'_>,
        counters: Arc<Counters>,
    ) -> io::Result<Arc<Self>> {
        let dup = fd.try_clone_to_owned()?;
        let mut table = lock(&shared.portable.sources);
        if table.closed {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let (slot, ticket) = table.alloc()?;
        let attached = Arc::new(Self {
            owner: Arc::downgrade(shared),
            ticket,
            counters,
            closed: AtomicBool::new(false),
            detached: AtomicBool::new(false),
            state: Mutex::new(AttachedState {
                dup: Some(dup),
                read_installed: false,
                write_armed: false,
                detached: false,
                next_waiter_id: 1,
                read_waiters: Waiters::Empty,
                write_waiters: Waiters::Empty,
            }),
        });
        table.attach(slot, Arc::downgrade(&attached));
        Ok(attached)
    }

    #[inline]
    fn is_on(&self, shared: &Arc<Shared>) -> bool {
        self.owner.as_ptr() == Arc::as_ptr(shared)
    }

    #[inline]
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[inline]
    fn is_detached(&self) -> bool {
        self.detached.load(Ordering::Acquire)
    }

    #[inline]
    fn seq(&self, interest: Interest) -> u64 {
        self.counters.seq[interest.index()].load(Ordering::Acquire)
    }

    fn event(fd: RawFd, interest: Interest, flags: u16, ticket: u64) -> Event {
        Event {
            ident: fd as u64,
            filter: interest.filter(),
            flags,
            udata: ticket,
            ..sys::EMPTY
        }
    }

    fn deliver(&self, interest: Interest, is_error: bool, is_eof: bool, waiting: &AtomicUsize) {
        let drained = {
            let mut state = lock(&self.state);
            if state.detached {
                return;
            }
            match interest {
                Interest::Readable => {
                    if is_error {
                        state.read_installed = false;
                        self.counters.read_installed.store(false, Ordering::Release);
                    }
                    if is_eof {
                        self.counters.read_eof.store(true, Ordering::Release);
                    }
                    self.counters.bump_read();
                    state.read_waiters.take_all()
                }
                Interest::Writable => {
                    state.write_armed = false;
                    self.counters.bump_write();
                    state.write_waiters.take_all()
                }
            }
        };
        let count = drained.len();
        if count != 0 {
            waiting.fetch_sub(count, Ordering::Release);
        }
        drained.wake_all();
    }

    fn close(&self, waiting: &AtomicUsize) {
        self.closed.store(true, Ordering::Release);
        self.detached.store(true, Ordering::Release);
        let (read_drained, write_drained) = {
            let mut state = lock(&self.state);
            state.detached = true;
            state.read_installed = false;
            state.write_armed = false;
            self.counters.read_installed.store(false, Ordering::Release);
            self.counters.bump_read();
            self.counters.bump_write();
            (
                state.read_waiters.take_all(),
                state.write_waiters.take_all(),
            )
        };
        let count = read_drained.len() + write_drained.len();
        if count != 0 {
            waiting.fetch_sub(count, Ordering::Release);
        }
        read_drained.wake_all();
        write_drained.wake_all();
    }

    /// Removes filters from the owning kqueue and synchronously closes the
    /// duplicate descriptor.
    fn detach(&self) {
        let (dup, read_installed, write_armed, read_drained, write_drained) = {
            let mut state = lock(&self.state);
            if state.detached {
                return;
            }
            state.detached = true;
            self.detached.store(true, Ordering::Release);
            let read_installed = mem::replace(&mut state.read_installed, false);
            let write_armed = mem::replace(&mut state.write_armed, false);
            if read_installed {
                self.counters.read_installed.store(false, Ordering::Release);
            }
            self.counters.bump_read();
            self.counters.bump_write();
            (
                state.dup.take(),
                read_installed,
                write_armed,
                state.read_waiters.take_all(),
                state.write_waiters.take_all(),
            )
        };
        if let Some(shared) = self.owner.upgrade() {
            if let Some(fd) = &dup {
                let raw = fd.as_raw_fd();
                if read_installed {
                    let _ = sys::change(
                        &shared.queue,
                        Self::event(raw, Interest::Readable, libc::EV_DELETE, self.ticket),
                    );
                }
                if write_armed {
                    let _ = sys::change(
                        &shared.queue,
                        Self::event(raw, Interest::Writable, libc::EV_DELETE, self.ticket),
                    );
                }
            }
            lock(&shared.portable.sources).remove(self.ticket);
            let count = read_drained.len() + write_drained.len();
            if count != 0 {
                shared.portable.waiting.fetch_sub(count, Ordering::Release);
            }
        }
        drop(dup);
        read_drained.wake_all();
        write_drained.wake_all();
    }

    /// Registers a waiter for `interest` after `WouldBlock` when the readiness
    /// generation is still `snapshot`. Returns `Ok(None)` if the generation
    /// already advanced (caller should retry its syscall), or `Ok(Some(id))`
    /// once parked in the waiter list.
    fn arm(
        &self,
        shared: &Arc<Shared>,
        interest: Interest,
        snapshot: u64,
        cx: &mut Context<'_>,
    ) -> io::Result<Option<u64>> {
        // Fast check without acquiring the lock if an event already arrived.
        if self.seq(interest) != snapshot {
            return Ok(None);
        }
        let waker = cx.waker().clone();
        let mut old_waker = None;
        let result = {
            let mut state = lock(&self.state);
            if self.is_closed() {
                Err(io::ErrorKind::Unsupported.into())
            } else if state.detached || self.seq(interest) != snapshot {
                Ok(None)
            } else {
                let Some(dup) = &state.dup else {
                    return Err(io::ErrorKind::Unsupported.into());
                };
                let raw = dup.as_raw_fd();
                match interest {
                    Interest::Readable => {
                        if !state.read_installed {
                            sys::change(
                                &shared.queue,
                                Self::event(
                                    raw,
                                    Interest::Readable,
                                    libc::EV_ADD | libc::EV_CLEAR,
                                    self.ticket,
                                ),
                            )?;
                            state.read_installed = true;
                            self.counters.read_installed.store(true, Ordering::Release);
                        }
                        let id = state.alloc_id();
                        let (added, old) = state.read_waiters.upsert(id, waker);
                        if added {
                            shared.portable.waiting.fetch_add(1, Ordering::Release);
                        }
                        old_waker = old;
                        Ok(Some(id))
                    }
                    Interest::Writable => {
                        if !state.write_armed {
                            sys::change(
                                &shared.queue,
                                Self::event(
                                    raw,
                                    Interest::Writable,
                                    libc::EV_ADD | libc::EV_ONESHOT,
                                    self.ticket,
                                ),
                            )?;
                            state.write_armed = true;
                        }
                        let id = state.alloc_id();
                        let (added, old) = state.write_waiters.upsert(id, waker);
                        if added {
                            shared.portable.waiting.fetch_add(1, Ordering::Release);
                        }
                        old_waker = old;
                        Ok(Some(id))
                    }
                }
            }
        };
        drop(old_waker);
        result
    }

    fn update_waker(
        &self,
        interest: Interest,
        id: u64,
        snapshot: u64,
        cx: &mut Context<'_>,
    ) -> bool {
        if self.seq(interest) != snapshot {
            return true;
        }
        {
            let state = lock(&self.state);
            if self.seq(interest) != snapshot {
                return true;
            }
            let waiters = match interest {
                Interest::Readable => &state.read_waiters,
                Interest::Writable => &state.write_waiters,
            };
            if waiters.will_wake(id, cx.waker()) {
                return false;
            }
        }
        let waker = cx.waker().clone();
        let (done, old) = {
            let mut state = lock(&self.state);
            if self.seq(interest) != snapshot {
                (true, Some(waker))
            } else {
                let waiters = match interest {
                    Interest::Readable => &mut state.read_waiters,
                    Interest::Writable => &mut state.write_waiters,
                };
                let (added, old) = waiters.upsert(id, waker);
                if added && let Some(shared) = self.owner.upgrade() {
                    shared.portable.waiting.fetch_add(1, Ordering::Release);
                }
                (false, old)
            }
        };
        drop(old);
        done
    }

    fn cancel(&self, interest: Interest, id: u64) {
        let (removed, delete_write) = {
            let mut state = lock(&self.state);
            let waiters = match interest {
                Interest::Readable => &mut state.read_waiters,
                Interest::Writable => &mut state.write_waiters,
            };
            let removed = waiters.remove(id);
            let delete_write = if interest == Interest::Writable
                && state.write_armed
                && state.write_waiters.is_empty()
            {
                state.write_armed = false;
                state.dup.as_ref().map(AsRawFd::as_raw_fd)
            } else {
                None
            };
            (removed, delete_write)
        };
        if let Some(shared) = self.owner.upgrade() {
            if removed.is_some() {
                shared.portable.waiting.fetch_sub(1, Ordering::Release);
            }
            if let Some(raw) = delete_write {
                let _ = sys::change(
                    &shared.queue,
                    Self::event(raw, Interest::Writable, libc::EV_DELETE, self.ticket),
                );
            }
        }
        drop(removed);
    }
}

impl Drop for Attached {
    fn drop(&mut self) {
        self.detach();
    }
}

#[derive(Debug)]
struct SourceInner {
    counters: Arc<Counters>,
    attached: Mutex<Option<Arc<Attached>>>,
}

/// Persistent native kqueue registration owned alongside a portable descriptor.
///
/// Allocates nothing and installs no kernel filter until an operation first
/// blocks on a ruio kqueue. Once attached, reads keep an edge-triggered
/// (`EV_CLEAR`) filter on a single duplicate descriptor so subsequent waits
/// avoid duplicating, adding and closing a descriptor on every `WouldBlock`.
/// Dropping the source deletes its filters and closes the duplicate descriptor
/// synchronously.
#[derive(Debug, Default)]
pub struct PortableSource {
    inner: OnceLock<SourceInner>,
}

impl PortableSource {
    /// Creates an unattached source with no heap allocation or descriptor.
    pub const fn new() -> Self {
        Self {
            inner: OnceLock::new(),
        }
    }

    /// Snapshots the readiness generation for `interest` before attempting a
    /// nonblocking syscall, so an edge-triggered delivery racing `WouldBlock`
    /// is never missed.
    #[inline]
    pub fn snapshot(&self, interest: Interest) -> u64 {
        match self.inner.get() {
            Some(inner) => inner.counters.seq[interest.index()].load(Ordering::Acquire),
            None => 0,
        }
    }

    /// Whether a `Readable` [`snapshot`](Self::snapshot) recorded that an
    /// installed edge-triggered read filter was drained by a prior short
    /// stream read and no subsequent readiness event has arrived.
    #[inline]
    pub const fn is_read_drained(snapshot: u64) -> bool {
        snapshot & READ_DRAINED != 0
    }

    /// Records a stream read of `read` of `requested` bytes taken after
    /// `snapshot`. When `0 < read < requested`, an edge-triggered read filter
    /// is installed, EOF has not been reported, and no readiness event raced
    /// the read, sets the drained hint so the next stream read can park
    /// without issuing a redundant `WouldBlock` syscall.
    #[inline]
    pub fn stream_read(&self, snapshot: u64, read: usize, requested: usize) {
        if read == 0 || read >= requested {
            return;
        }
        let Some(inner) = self.inner.get() else {
            return;
        };
        let counters = &inner.counters;
        if !counters.read_installed.load(Ordering::Acquire)
            || counters.read_eof.load(Ordering::Acquire)
        {
            return;
        }
        let _ = counters.seq[0].compare_exchange(
            snapshot,
            snapshot | READ_DRAINED,
            Ordering::Release,
            Ordering::Relaxed,
        );
    }

    fn inner(&self) -> &SourceInner {
        self.inner.get_or_init(|| SourceInner {
            counters: Arc::new(Counters::default()),
            attached: Mutex::new(None),
        })
    }

    /// Returns an `Attached` bound to `shared`, migrating when no waiters
    /// remain on a previous engine, or `Ok(None)` if another live engine
    /// concurrently has active waiters on this descriptor.
    fn attach_for(
        &self,
        fd: BorrowedFd<'_>,
        shared: &Arc<Shared>,
    ) -> io::Result<Option<Arc<Attached>>> {
        let inner = self.inner();
        let retired = {
            let mut slot = lock(&inner.attached);
            if let Some(current) = slot.as_ref() {
                if current.is_on(shared) && !current.is_closed() {
                    return Ok(Some(Arc::clone(current)));
                }
                if !current.is_closed() && lock(&current.state).has_waiters() {
                    // Another live engine currently has an active waiter on
                    // this descriptor; let this caller use a one-shot fallback.
                    return Ok(None);
                }
            }
            let fresh = Attached::new(shared, fd, Arc::clone(&inner.counters))?;
            let old = slot.replace(Arc::clone(&fresh));
            (old, fresh)
        };
        if let Some(old) = retired.0 {
            old.detach();
        }
        Ok(Some(retired.1))
    }
}

impl Drop for PortableSource {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.get_mut()
            && let Some(attached) = inner
                .attached
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
        {
            attached.detach();
        }
    }
}

#[derive(Debug)]
struct ActiveWait {
    attached: Option<Arc<Attached>>,
    interest: Interest,
    id: u64,
    seq: u64,
    foreign: bool,
}

impl ActiveWait {
    #[inline]
    fn attached(&self) -> &Arc<Attached> {
        self.attached
            .as_ref()
            .expect("active wait always owns its attachment until drop")
    }
}

impl Drop for ActiveWait {
    fn drop(&mut self) {
        if self.id != 0
            && let Some(attached) = self.attached.as_ref()
        {
            attached.cancel(self.interest, self.id);
        }
    }
}

#[derive(Debug, Default)]
enum WaitState {
    #[default]
    Idle,
    /// Retains the last `Attached` handle across waits on the same engine to
    /// skip locking `SourceInner.attached` and cloning/dropping `Arc<Attached>`.
    Cached(Arc<Attached>),
    Attached(ActiveWait),
    Fallback(PortableReadiness),
}

/// Scratch state for a portable descriptor wait backed by a [`PortableSource`]
/// for edge-triggered `WouldBlock` waits and [`PortableReadiness`] for level
/// waits or concurrent cross-engine fallback.
#[derive(Debug, Default)]
pub struct PortableWait(WaitState);

impl PortableWait {
    /// Empty wait state.
    pub const fn new() -> Self {
        Self(WaitState::Idle)
    }

    /// Whether an earlier call returned `Pending`.
    #[inline]
    pub fn is_waiting(&self) -> bool {
        match &self.0 {
            WaitState::Idle | WaitState::Cached(_) => false,
            WaitState::Attached(_) => true,
            WaitState::Fallback(wait) => wait.is_waiting(),
        }
    }

    /// Whether this wait is currently armed on the off-runtime fallback kqueue.
    #[inline]
    pub fn is_foreign(&self) -> bool {
        match &self.0 {
            WaitState::Idle | WaitState::Cached(_) => false,
            WaitState::Attached(wait) => wait.foreign,
            WaitState::Fallback(wait) => wait.is_foreign(),
        }
    }

    /// Resumes a previously pending wait, returning `Ready(Ok(()))` once
    /// readiness arrived (or if no wait is pending).
    #[inline]
    pub fn resume(
        &mut self,
        cx: &mut Context<'_>,
        fd: BorrowedFd<'_>,
        interest: Interest,
    ) -> Poll<io::Result<()>> {
        match &mut self.0 {
            WaitState::Idle | WaitState::Cached(_) => Poll::Ready(Ok(())),
            WaitState::Fallback(wait) => {
                let polled = wait.poll_ready(cx, fd, interest);
                if polled.is_ready() {
                    self.0 = WaitState::Idle;
                }
                polled
            }
            WaitState::Attached(_) => self.resume_attached(cx, fd, interest),
        }
    }

    fn finish_attached_into_cache(&mut self) {
        let prev = mem::replace(&mut self.0, WaitState::Idle);
        if let WaitState::Attached(mut wait) = prev {
            wait.id = 0;
            if let Some(attached) = wait.attached.take() {
                self.0 = WaitState::Cached(attached);
            }
        }
    }

    fn resolve_target(&self) -> Option<(Arc<Shared>, bool)> {
        if let Some(engine) = Handle::current_engine() {
            return Some((Arc::clone(&engine.shared), false));
        }
        if let WaitState::Attached(wait) = &self.0
            && wait.foreign
        {
            return wait.attached().owner.upgrade().map(|s| (s, true));
        }
        foreign().upgrade().map(|s| (s, true))
    }

    fn resume_attached(
        &mut self,
        cx: &mut Context<'_>,
        fd: BorrowedFd<'_>,
        interest: Interest,
    ) -> Poll<io::Result<()>> {
        // Fast path on an entered engine: check pointer identity without cloning
        // `Arc<Shared>`, avoiding two atomic refcount operations per wake.
        if let Some(engine) = Handle::current_engine() {
            let WaitState::Attached(wait) = &mut self.0 else {
                unreachable!();
            };
            if wait.interest == interest && wait.attached().is_on(&engine.shared) {
                wait.foreign = false;
                let attached = wait.attached();
                if attached.is_closed() {
                    wait.id = 0;
                    self.0 = WaitState::Idle;
                    return Poll::Ready(Err(io::ErrorKind::Unsupported.into()));
                }
                if attached.seq(interest) != wait.seq {
                    // Already delivered and removed from the waiter list; skip cancel.
                    self.finish_attached_into_cache();
                    return Poll::Ready(Ok(()));
                }
                if attached.update_waker(interest, wait.id, wait.seq, cx) {
                    self.finish_attached_into_cache();
                    return Poll::Ready(Ok(()));
                }
                return Poll::Pending;
            }
            let _ = fd;
            self.0 = WaitState::Idle;
            return Poll::Ready(Ok(()));
        }
        let Some((target, is_foreign)) = self.resolve_target() else {
            self.0 = WaitState::Idle;
            return Poll::Ready(Err(io::ErrorKind::Unsupported.into()));
        };
        let WaitState::Attached(wait) = &mut self.0 else {
            unreachable!();
        };
        if wait.interest == interest && wait.attached().is_on(&target) {
            wait.foreign = is_foreign;
            let attached = wait.attached();
            if attached.is_closed() {
                wait.id = 0;
                self.0 = WaitState::Idle;
                return Poll::Ready(Err(io::ErrorKind::Unsupported.into()));
            }
            if attached.seq(interest) != wait.seq {
                self.finish_attached_into_cache();
                return Poll::Ready(Ok(()));
            }
            if attached.update_waker(interest, wait.id, wait.seq, cx) {
                self.finish_attached_into_cache();
                return Poll::Ready(Ok(()));
            }
            return Poll::Pending;
        }
        // Polled on a different engine or direction: cancel the old wait and
        // let the caller retry its syscall before arming on the new engine.
        let _ = fd;
        self.0 = WaitState::Idle;
        Poll::Ready(Ok(()))
    }

    fn arm_on(
        &mut self,
        cx: &mut Context<'_>,
        source: &PortableSource,
        fd: BorrowedFd<'_>,
        interest: Interest,
        snapshot: u64,
        (shared, is_foreign): (&Arc<Shared>, bool),
    ) -> Poll<io::Result<()>> {
        let attached = match mem::replace(&mut self.0, WaitState::Idle) {
            WaitState::Cached(attached)
                if attached.is_on(shared) && !attached.is_closed() && !attached.is_detached() =>
            {
                Some(attached)
            }
            _ => source.attach_for(fd, shared)?,
        };
        match attached {
            Some(attached) => {
                let Some(id) = attached.arm(shared, interest, snapshot, cx)? else {
                    self.0 = WaitState::Cached(attached);
                    return Poll::Ready(Ok(()));
                };
                self.0 = WaitState::Attached(ActiveWait {
                    attached: Some(attached),
                    interest,
                    id,
                    seq: snapshot,
                    foreign: is_foreign,
                });
                Poll::Pending
            }
            None => self.poll_level(cx, fd, interest),
        }
    }

    /// Arms a wait after a nonblocking syscall returned `WouldBlock`, using
    /// `snapshot` taken before that syscall. Returns `Ready(Ok(()))` if
    /// readiness arrived concurrently with the syscall so the caller can retry
    /// immediately without parking.
    pub fn poll_after_would_block(
        &mut self,
        cx: &mut Context<'_>,
        source: &PortableSource,
        fd: BorrowedFd<'_>,
        interest: Interest,
        snapshot: u64,
    ) -> Poll<io::Result<()>> {
        if self.is_waiting() {
            let polled = self.resume(cx, fd, interest);
            if polled.is_pending() {
                return Poll::Pending;
            }
            if let Poll::Ready(Err(err)) = polled {
                return Poll::Ready(Err(err));
            }
        }
        // Fast path on an entered engine: borrow `&engine.shared` directly to
        // avoid two atomic refcount updates per `WouldBlock`.
        if let Some(engine) = Handle::current_engine() {
            return self.arm_on(cx, source, fd, interest, snapshot, (&engine.shared, false));
        }
        let Some((shared, is_foreign)) = self.resolve_target() else {
            return Poll::Ready(Err(io::ErrorKind::Unsupported.into()));
        };
        self.arm_on(cx, source, fd, interest, snapshot, (&shared, is_foreign))
    }

    /// Polls a one-shot level readiness wait (for explicit `readable()` /
    /// `writable()` calls where the caller did not first observe `WouldBlock`).
    pub fn poll_level(
        &mut self,
        cx: &mut Context<'_>,
        fd: BorrowedFd<'_>,
        interest: Interest,
    ) -> Poll<io::Result<()>> {
        if !matches!(self.0, WaitState::Fallback(_)) {
            self.0 = WaitState::Fallback(PortableReadiness::new());
        }
        let WaitState::Fallback(wait) = &mut self.0 else {
            unreachable!();
        };
        let polled = wait.poll_ready(cx, fd, interest);
        if polled.is_ready() {
            self.0 = WaitState::Idle;
        }
        polled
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

    #[test]
    fn persistent_source_reuses_its_read_filter_across_waits() -> io::Result<()> {
        use std::io::{Read as _, Write as _};

        let engine = crate::Builder::new().build()?;
        let _entered = engine.enter();
        let (mut reader, mut writer) = io::pipe()?;
        let source = PortableSource::new();
        let mut wait = PortableWait::new();
        let woken = Arc::<Woken>::default();
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);

        for round in 0..4 {
            woken.0.store(false, Ordering::Relaxed);
            let snapshot = source.snapshot(Interest::Readable);
            let before = sys::CHANGE_CALLS.get();
            assert!(
                wait.poll_after_would_block(
                    &mut cx,
                    &source,
                    reader.as_fd(),
                    Interest::Readable,
                    snapshot,
                )
                .is_pending()
            );
            assert_eq!(
                sys::CHANGE_CALLS.get() - before,
                usize::from(round == 0),
                "only the first read wait installs the persistent filter"
            );
            writer.write_all(b"x")?;
            engine.park(Some(std::time::Duration::from_secs(5)))?;
            assert!(woken.0.load(Ordering::Relaxed));
            assert!(matches!(
                wait.resume(&mut cx, reader.as_fd(), Interest::Readable),
                Poll::Ready(Ok(()))
            ));
            let mut byte = [0];
            reader.read_exact(&mut byte)?;
        }
        Ok(())
    }

    #[test]
    fn portable_stream_read_marks_drained_until_next_event_or_eof() -> io::Result<()> {
        use std::io::{Read as _, Write as _};

        let engine = crate::Builder::new().build()?;
        let _entered = engine.enter();
        let (mut reader, mut writer) = io::pipe()?;
        let source = PortableSource::new();
        let mut wait = PortableWait::new();
        let woken = Arc::<Woken>::default();
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);

        // Before the read filter is installed, stream_read does not mark drained.
        let before_install = source.snapshot(Interest::Readable);
        source.stream_read(before_install, 1, 8);
        assert!(!PortableSource::is_read_drained(
            source.snapshot(Interest::Readable)
        ));

        // Arm once to install the persistent EV_CLEAR read filter.
        assert!(
            wait.poll_after_would_block(
                &mut cx,
                &source,
                reader.as_fd(),
                Interest::Readable,
                before_install,
            )
            .is_pending()
        );
        writer.write_all(b"hi")?;
        engine.park(Some(std::time::Duration::from_secs(5)))?;
        assert!(matches!(
            wait.resume(&mut cx, reader.as_fd(), Interest::Readable),
            Poll::Ready(Ok(()))
        ));

        let snap = source.snapshot(Interest::Readable);
        assert!(!PortableSource::is_read_drained(snap));
        let mut buf = [0u8; 8];
        let n = reader.read(&mut buf)?;
        assert_eq!(n, 2);
        source.stream_read(snap, n, buf.len());
        let drained = source.snapshot(Interest::Readable);
        assert!(PortableSource::is_read_drained(drained));

        // Parking with the drained snapshot reuses the cached attachment and
        // wakes when the next event arrives, clearing the drained hint.
        woken.0.store(false, Ordering::Relaxed);
        assert!(
            wait.poll_after_would_block(
                &mut cx,
                &source,
                reader.as_fd(),
                Interest::Readable,
                drained,
            )
            .is_pending()
        );
        writer.write_all(b"!")?;
        drop(writer);
        engine.park(Some(std::time::Duration::from_secs(5)))?;
        assert!(woken.0.load(Ordering::Relaxed));
        assert!(matches!(
            wait.resume(&mut cx, reader.as_fd(), Interest::Readable),
            Poll::Ready(Ok(()))
        ));

        // Once EOF has been delivered, a short read must not mark drained.
        let eof_snap = source.snapshot(Interest::Readable);
        assert!(!PortableSource::is_read_drained(eof_snap));
        let n = reader.read(&mut buf)?;
        assert_eq!(n, 1);
        source.stream_read(eof_snap, n, buf.len());
        assert!(!PortableSource::is_read_drained(
            source.snapshot(Interest::Readable)
        ));
        Ok(())
    }
}
