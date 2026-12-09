//! Asynchronous write-preferring reader-writer lock.
//!
//! Drop-in replacement for `tokio::sync::RwLock` ([`RwLock`],
//! [`RwLockReadGuard`], [`RwLockWriteGuard`], [`RwLockMappedWriteGuard`],
//! [`OwnedRwLockReadGuard`], [`OwnedRwLockWriteGuard`],
//! [`OwnedRwLockMappedWriteGuard`]):
//!
//! - The reader count, writer bit and FIFO queue tag share one atomic word.
//!   Readers count themselves in and out without a CAS loop. Uncontended
//!   writes, releases and downgrades do not touch the queue either.
//! - An unlocked queue advertises what its first waiter needs. A releaser
//!   can reserve that access and lock the queue in the same compare-exchange.
//!   Readers at the front are granted as a group, up to `max_readers`.
//!   Wakes run outside the lock. Admission is FIFO by default; see
//!   [`RwLock::with_adaptive_handoff`] for the throughput-oriented policy.

use std::cell::UnsafeCell;
use std::fmt;
use std::future::Future;
use std::hint::spin_loop;
use std::marker::{PhantomData, PhantomPinned};
use std::mem::{ManuallyDrop, MaybeUninit};
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};

use crate::TryLockError;
use crate::blocking::{assert_not_in_async_context, block_on_sync_future};
use crate::notify::{WakeBatch, waker_eq};
use crate::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use crate::sync::spin_wait;

const DEFAULT_MAX_READERS: u32 = u32::MAX >> 3;

const WRITE_LOCKED: u64 = 1 << 0;
// Zero: open admission (empty, or the head already has a wake in flight).
// One tag bit: the action owed to the head. All bits: exclusive access to
// the list. Only its owner publishes a new head tag.
const HEAD_READ: u64 = 1 << 1;
const HEAD_WRITE: u64 = 1 << 2;
const HEAD_OFFER: u64 = 1 << 3;
const QUEUE_MASK: u64 = HEAD_READ | HEAD_WRITE | HEAD_OFFER;
const QUEUE_LOCKED: u64 = QUEUE_MASK;
const READER_SHIFT: u32 = 4;
const READER_ONE: u64 = 1 << READER_SHIFT;

const KIND_READ: u8 = HEAD_READ as u8;
const KIND_WRITE: u8 = HEAD_WRITE as u8;
const NOTIFIED: u8 = 0;
const GRANTED: u8 = 1;

const STAGE_INIT: u8 = 0;
// Only a parked future owns an initialized waiter; a granted future owns just the reservation.
const STAGE_PARKED: u8 = 1;
const STAGE_GRANTED: u8 = 2;
const STAGE_DONE: u8 = 3;

struct Waiter {
    /// While armed, the tag to publish when this node is at the head.
    /// NOTIFIED is still linked but owns no reservation; GRANTED is
    /// unlinked and owns its slot. Only the queue lock holder changes it.
    status: AtomicU8,
    /// Initialized exactly while armed. Notification and grant both take it.
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<Option<NonNull<Waiter>>>,
    next: UnsafeCell<Option<NonNull<Waiter>>>,
    _pin: PhantomPinned,
}

// SAFETY: `status` is atomic. `waker`, `prev` and `next` are mutated
// exclusively under the queue lock.
unsafe impl Send for Waiter {}
// SAFETY: `status` is atomic; the remaining fields are synchronized by the
// queue lock (and read-only `waker_eq` while armed).
unsafe impl Sync for Waiter {}

struct WaitQueue {
    head: Option<NonNull<Waiter>>,
    tail: Option<NonNull<Waiter>>,
}

// SAFETY: Access to `WaitQueue` and its linked nodes is synchronized by the queue lock.
unsafe impl Send for WaitQueue {}

impl WaitQueue {
    #[inline]
    const fn new() -> Self {
        Self {
            head: None,
            tail: None,
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.head.is_none()
    }

    #[inline]
    fn head_tag(&self) -> u64 {
        self.head.map_or(0, |head| {
            // SAFETY: The queue is locked and the linked head is pinned.
            u64::from(unsafe { head.as_ref() }.status.load(Ordering::Relaxed))
        })
    }

    /// Push `node` onto the back of the FIFO queue.
    ///
    /// # Safety
    /// Caller holds the queue lock and `node` is pinned and unlinked.
    #[inline]
    unsafe fn push_back(&mut self, node: NonNull<Waiter>) {
        // SAFETY: Caller holds the queue lock and `node` is an initialized, pinned `Waiter`.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Caller holds the queue lock, granting exclusive access to `waiter.prev`.
        unsafe { *waiter.prev.get() = self.tail };
        // SAFETY: Caller holds the queue lock, granting exclusive access to `waiter.next`.
        unsafe { *waiter.next.get() = None };
        if let Some(tail) = self.tail {
            // SAFETY: Caller holds the queue lock and `tail` is a linked, initialized `Waiter`.
            let tail_waiter = unsafe { tail.as_ref() };
            // SAFETY: Caller holds the queue lock, granting exclusive access to `tail_waiter.next`.
            unsafe { *tail_waiter.next.get() = Some(node) };
        } else {
            self.head = Some(node);
        }
        self.tail = Some(node);
    }

    /// Pop the front waiter from the FIFO queue.
    ///
    /// # Safety
    /// Caller holds the queue lock.
    #[inline]
    unsafe fn pop_front(&mut self) -> Option<NonNull<Waiter>> {
        let head = self.head?;
        // SAFETY: Caller holds the queue lock and `head` is a linked, initialized `Waiter`.
        let head_waiter = unsafe { head.as_ref() };
        // SAFETY: Caller holds the queue lock, granting exclusive access to `head_waiter.next`.
        let next = unsafe { (*head_waiter.next.get()).take() };
        // SAFETY: Caller holds the queue lock, granting exclusive access to `head_waiter.prev`.
        unsafe { *head_waiter.prev.get() = None };
        self.head = next;
        match next {
            Some(n) => {
                // SAFETY: Caller holds the queue lock and `n` is a linked, initialized `Waiter`.
                let next_waiter = unsafe { n.as_ref() };
                // SAFETY: Caller holds the queue lock, granting exclusive access to `next_waiter.prev`.
                unsafe { *next_waiter.prev.get() = None };
            }
            None => self.tail = None,
        }
        Some(head)
    }

    /// Unlink `node` from anywhere in the queue.
    ///
    /// # Safety
    /// Caller holds the queue lock and `node` is linked in `self`.
    #[inline]
    unsafe fn remove(&mut self, node: NonNull<Waiter>) {
        // SAFETY: Caller holds the queue lock and `node` is a linked, initialized `Waiter`.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Caller holds the queue lock, granting exclusive access to `waiter.prev`.
        let prev = unsafe { (*waiter.prev.get()).take() };
        // SAFETY: Caller holds the queue lock, granting exclusive access to `waiter.next`.
        let next = unsafe { (*waiter.next.get()).take() };
        match prev {
            Some(pr) => {
                // SAFETY: Caller holds the queue lock and `pr` is a linked, initialized `Waiter`.
                let prev_waiter = unsafe { pr.as_ref() };
                // SAFETY: Caller holds the queue lock, granting exclusive access to `prev_waiter.next`.
                unsafe { *prev_waiter.next.get() = next };
            }
            None => self.head = next,
        }
        match next {
            Some(nx) => {
                // SAFETY: Caller holds the queue lock and `nx` is a linked, initialized `Waiter`.
                let next_waiter = unsafe { nx.as_ref() };
                // SAFETY: Caller holds the queue lock, granting exclusive access to `next_waiter.prev`.
                unsafe { *next_waiter.prev.get() = prev };
            }
            None => self.tail = prev,
        }
    }
}

/// Type-erased 32-byte reader-writer synchronization header shared by
/// [`RwLock`], [`RwLockReadGuard`], and [`RwLockMappedWriteGuard`].
struct RwLockCore {
    state: AtomicU64,
    max_readers: u32,
    writer_tag: u8,
    waiters: UnsafeCell<WaitQueue>,
}

// SAFETY: `state` is atomic; the cap and writer policy are immutable once
// shared; `waiters` is guarded by `QUEUE_LOCKED`.
unsafe impl Send for RwLockCore {}
// SAFETY: Shared access relies on the same atomic state and queue lock.
unsafe impl Sync for RwLockCore {}
impl std::panic::UnwindSafe for RwLockCore {}
impl std::panic::RefUnwindSafe for RwLockCore {}

/// Dropping the guard publishes the new front (or the empty queue).
struct QueueGuard<'a>(&'a RwLockCore);

impl Deref for QueueGuard<'_> {
    type Target = WaitQueue;

    #[inline(always)]
    fn deref(&self) -> &WaitQueue {
        // SAFETY: Holding `QueueGuard` grants exclusive access to `waiters`.
        unsafe { &*self.0.waiters.get() }
    }
}

impl DerefMut for QueueGuard<'_> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut WaitQueue {
        // SAFETY: Holding `QueueGuard` grants exclusive access to `waiters`.
        unsafe { &mut *self.0.waiters.get() }
    }
}

impl Drop for QueueGuard<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        // Only the tag is ours. Reader increments and releases can still
        // modify the rest of the word while we're holding the queue lock.
        self.0
            .state
            .fetch_sub(QUEUE_LOCKED - self.head_tag(), Ordering::Release);
    }
}

impl QueueGuard<'_> {
    /// Deliver an already reserved slot to the head.
    #[inline]
    fn grant_front(&mut self) -> Waker {
        // SAFETY: We hold the queue lock.
        let node = unsafe { self.pop_front() }.expect("reserved a slot for the head");
        // SAFETY: The armed head is now unlinked and its slot is reserved.
        unsafe { publish_wake(node, GRANTED) }
    }

    #[inline]
    fn offer_front(&self) -> Waker {
        let head = self.head.expect("selected a queued writer");
        // SAFETY: We own the queue lock and selected its armed HEAD_OFFER.
        unsafe { publish_wake(head, NOTIFIED) }
    }
}

/// # Safety
/// The queue lock holder owns the armed node's waker. For a grant the
/// node must already be unlinked and the slot reserved; the release store
/// is then the last access to it. A notified node stays pinned at the head.
#[inline]
unsafe fn publish_wake(node: NonNull<Waiter>, status: u8) -> Waker {
    // SAFETY: The pinned waiter is alive until we publish the new status.
    let waiter = unsafe { node.as_ref() };
    // SAFETY: The node owns one initialized waker. A concurrent same-waker
    // poll only reads these bytes; leave them unchanged.
    let waker = unsafe { waiter.waker.get().cast::<Waker>().read() };
    waiter.status.store(status, Ordering::Release);
    waker
}

/// Count up to `limit` consecutive `KIND_READ` nodes starting from `head`.
///
/// # Safety
/// Caller holds the queue lock.
#[inline]
unsafe fn count_front_readers(mut cur: Option<NonNull<Waiter>>, limit: u64) -> u64 {
    let mut count = 0u64;
    while count < limit {
        let Some(node) = cur else {
            break;
        };
        // SAFETY: Caller holds the queue lock; linked nodes are initialized and valid.
        let waiter = unsafe { node.as_ref() };
        if waiter.status.load(Ordering::Relaxed) != KIND_READ {
            break;
        }
        count += 1;
        // SAFETY: Caller holds the queue lock, granting exclusive access to `waiter.next`.
        cur = unsafe { *waiter.next.get() };
    }
    count
}

impl RwLockCore {
    crate::sync::const_fn! {
        #[inline]
        const fn new(max_readers: u32) -> Self {
            Self {
                state: AtomicU64::new(0),
                max_readers,
                writer_tag: KIND_WRITE,
                waiters: UnsafeCell::new(WaitQueue::new()),
            }
        }
    }

    /// Lock the queue even if it just emptied: a cancelling or repolling
    /// waiter needs to synchronize with the last thread that unlinked it.
    #[inline]
    fn lock_queue(&self) -> QueueGuard<'_> {
        let mut spins = 0;
        let mut cur = self.state.load(Ordering::Relaxed);
        loop {
            if cur & QUEUE_MASK == QUEUE_LOCKED {
                spin_wait(&mut spins);
                cur = self.state.load(Ordering::Relaxed);
                continue;
            }
            match self.state.compare_exchange_weak(
                cur,
                cur | QUEUE_LOCKED,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => return QueueGuard(self),
                Err(actual) => cur = actual,
            }
        }
    }

    #[inline(always)]
    fn try_read(&self) -> bool {
        let prev = self.state.fetch_add(READER_ONE, Ordering::Acquire);
        if (prev & (WRITE_LOCKED | QUEUE_MASK)) == 0
            && (prev >> READER_SHIFT) < self.max_readers as u64
        {
            return true;
        }
        // Withdraw before calling any user code, including Waker::clone.
        self.withdraw_reader();
        false
    }

    #[cold]
    #[inline(never)]
    fn withdraw_reader(&self) {
        self.unlock_read();
    }

    #[inline(always)]
    fn try_write(&self) -> bool {
        self.state
            .compare_exchange(0, WRITE_LOCKED, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
    }

    #[inline(always)]
    fn unlock_read(&self) {
        let prev = self.state.fetch_sub(READER_ONE, Ordering::Release);
        debug_assert!((prev >> READER_SHIFT) > 0);
        if (prev & QUEUE_MASK) != 0 {
            self.advance(prev - READER_ONE, None);
        }
    }

    #[inline(always)]
    fn unlock_write(&self) {
        self.finish_write(0);
    }

    #[inline(always)]
    fn check_downgrade(&self) {
        assert!(
            self.max_readers >= 1,
            "cannot downgrade RwLock with max_readers == 0"
        );
    }

    // The caller has installed the read guard's destructor. Commit the
    // transition before invoking any reader's waker, which may unwind.
    #[inline(always)]
    fn downgrade(&self) {
        self.finish_write(READER_ONE);
    }

    #[inline(always)]
    fn finish_write(&self, keep: u64) {
        if let Err(cur) =
            self.state
                .compare_exchange(WRITE_LOCKED, keep, Ordering::Release, Ordering::Relaxed)
        {
            self.advance(cur, Some(keep));
        }
    }

    /// Reserve the front waiter's slot and claim its node in the same CAS.
    /// An outgoing writer transfers ownership without an intermediate free
    /// state; `keep` is its retained read slot on downgrade. The head tag is
    /// authoritative only in the word that the CAS actually replaces.
    #[cold]
    #[inline(never)]
    fn advance(&self, mut cur: u64, keep: Option<u64>) {
        let mut spins = 0;
        loop {
            let (released, readers) = match keep {
                // All counts beside an exclusive owner are speculative.
                Some(keep) => (cur - WRITE_LOCKED + keep, keep >> READER_SHIFT),
                None if cur & WRITE_LOCKED == 0 => (cur, cur >> READER_SHIFT),
                None => return,
            };
            // Some(0) selects a waiter but reserves nothing. None releases
            // the departing writer without touching the list.
            let slot = match cur & QUEUE_MASK {
                HEAD_WRITE if readers == 0 => Some(WRITE_LOCKED),
                HEAD_READ if readers < u64::from(self.max_readers) => Some(READER_ONE),
                HEAD_OFFER if readers == 0 => Some(0),
                QUEUE_LOCKED => {
                    spin_wait(&mut spins);
                    cur = self.state.load(Ordering::Relaxed);
                    continue;
                }
                _ if keep.is_some() => None,
                _ => return,
            };
            let next = slot.map_or(released, |slot| (released | QUEUE_LOCKED) + slot);
            if let Err(actual) =
                self.state
                    .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                cur = actual;
                continue;
            }
            let Some(slot) = slot else {
                return;
            };
            let mut queue = QueueGuard(self);
            let first = if slot == 0 {
                queue.offer_front()
            } else {
                queue.grant_front()
            };
            if slot == READER_ONE && queue.head_tag() == HEAD_READ {
                let room = u64::from(self.max_readers) - readers - 1;
                if room != 0 {
                    self.grant_readers(queue, room, first);
                    return;
                }
            }
            drop(queue);
            first.wake();
            return;
        }
    }

    fn grant_readers(&self, mut queue: QueueGuard<'_>, room: u64, first: Waker) {
        // SAFETY: We hold the queue lock. Since we took it the number of
        // real holders can only have fallen: speculative adds cannot succeed.
        let count = unsafe { count_front_readers(queue.head, room) };
        self.state
            .fetch_add(count << READER_SHIFT, Ordering::Relaxed);
        let mut batch = WakeBatch::new();
        batch.push(first);
        for _ in 0..count {
            batch.push(queue.grant_front());
        }
        drop(queue);
        batch.wake_all();
    }

    /// # Safety
    /// `node` belongs to the polling writer, which has observed NOTIFIED.
    #[cold]
    unsafe fn try_claim_offer(&self, node: NonNull<Waiter>) -> bool {
        if self
            .state
            .compare_exchange(
                0,
                QUEUE_LOCKED | WRITE_LOCKED,
                Ordering::Acquire,
                Ordering::Relaxed,
            )
            .is_err()
        {
            return false;
        }
        // SAFETY: The offer stays linked until its owner claims or cancels
        // it. This CAS acquired both the queue and the offered write slot.
        unsafe { QueueGuard(self).remove(node) };
        true
    }
}

#[inline]
fn poll_granted(stage: &mut u8, cx: &mut Context<'_>) -> Poll<()> {
    let coop = ready!(crate::coop::poll_proceed(cx));
    coop.made_progress();
    *stage = STAGE_DONE;
    Poll::Ready(())
}

#[inline(always)]
unsafe fn poll_wait_common(
    core: &RwLockCore,
    kind: u8,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    if *stage == STAGE_INIT {
        // A writer facing a closed gate will queue. Use that observation
        // to seed the enqueue CAS instead of spending a budget probe and a
        // failed exclusive RMW on every writer in a convoy.
        let mut observed = if kind == KIND_WRITE {
            core.state.load(Ordering::Relaxed)
        } else {
            0
        };
        if observed == 0 {
            let coop = ready!(crate::coop::poll_proceed(cx));
            let acquired = if kind == KIND_READ {
                core.try_read()
            } else {
                core.try_write()
            };
            if acquired {
                coop.made_progress();
                *stage = STAGE_DONE;
                return Poll::Ready(());
            }
            observed = core.state.load(Ordering::Relaxed);
        }
        // SAFETY: Caller guarantees `node` points to pinned waiter storage for this future.
        return unsafe { acquire_or_queue(core, kind, stage, node, cx, observed) };
    }

    if *stage >= STAGE_GRANTED {
        assert!(
            *stage == STAGE_GRANTED,
            "RwLock future polled after completion"
        );
        return poll_granted(stage, cx);
    }

    // `STAGE_PARKED`
    // SAFETY: `node` is pinned, initialized while parked, and alive while polled.
    let waiter = unsafe { node.as_ref() };
    let status = waiter.status.load(Ordering::Acquire);
    let claimed = status == NOTIFIED
        // SAFETY: Only the polling writer can withdraw this notified node.
        && unsafe { core.try_claim_offer(node) };
    if status == GRANTED || claimed {
        // SAFETY: Publishing GRANTED was the releaser's last node access,
        // or we unlinked it ourselves. The waker has already been taken.
        unsafe { node.as_ptr().drop_in_place() };
        *stage = STAGE_GRANTED;
        return poll_granted(stage, cx);
    }
    if status != NOTIFIED
        // SAFETY: An armed node has an initialized waker; the notifier only
        // reads its bytes. Only this polling future can replace them.
        && unsafe { waker_eq(waiter.waker.get().cast::<Waker>().cast_const(), cx.waker()) }
    {
        return Poll::Pending;
    }
    // SAFETY: Caller guarantees `node` points to pinned, initialized waiter storage.
    unsafe { repoll_waiter(core, stage, node, cx) }
}

/// Takes the lock for a future whose first try found it busy, or queues it.
#[cold]
#[inline(never)]
unsafe fn acquire_or_queue(
    core: &RwLockCore,
    kind: u8,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
    mut cur: u64,
) -> Poll<()> {
    // Cloning can re-enter the lock: we own neither a reader slot nor
    // the queue lock here.
    let waker = cx.waker().clone();
    let mut spins = 0;
    let mut queue = loop {
        if cur & QUEUE_MASK == QUEUE_LOCKED {
            spin_wait(&mut spins);
            cur = core.state.load(Ordering::Relaxed);
            continue;
        }
        let next = match kind {
            KIND_WRITE if cur == 0 => WRITE_LOCKED,
            KIND_READ
                if cur & (WRITE_LOCKED | QUEUE_MASK) == 0
                    && (cur >> READER_SHIFT) < u64::from(core.max_readers) =>
            {
                cur + READER_ONE
            }
            _ => cur | QUEUE_LOCKED,
        };
        match core
            .state
            .compare_exchange_weak(cur, next, Ordering::Acquire, Ordering::Relaxed)
        {
            Ok(_) if next & QUEUE_MASK == QUEUE_LOCKED => break QueueGuard(core),
            Ok(_) => {
                *stage = STAGE_GRANTED;
                drop(waker);
                return poll_granted(stage, cx);
            }
            Err(actual) => cur = actual,
        }
    };

    // SAFETY: `node` points to pinned, unlinked waiter storage owned by this future.
    unsafe {
        node.as_ptr().write(Waiter {
            status: AtomicU8::new(if kind == KIND_WRITE {
                core.writer_tag
            } else {
                kind
            }),
            waker: UnsafeCell::new(MaybeUninit::new(waker)),
            prev: UnsafeCell::new(None),
            next: UnsafeCell::new(None),
            _pin: PhantomPinned,
        });
    }
    // SAFETY: The queue is locked and `node` is initialized, pinned, and unlinked.
    unsafe { queue.push_back(node) };
    drop(queue);
    *stage = STAGE_PARKED;
    Poll::Pending
}

/// Resolve an outstanding offer or a change of waker against the locked
/// queue. A notified writer always stays at its head until claim or cancel.
#[cold]
#[inline(never)]
unsafe fn repoll_waiter(
    core: &RwLockCore,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    let waker = cx.waker().clone();
    // SAFETY: `node` is pinned, initialized while parked, and alive while polled.
    let waiter = unsafe { node.as_ref() };
    let mut queue = core.lock_queue();
    match waiter.status.load(Ordering::Relaxed) {
        GRANTED => {}
        NOTIFIED => {
            // Arrivals could take the lock right up to our claim on the
            // queue. Acquire the payload if nobody did; otherwise rearm
            // for direct handoff. A racing release sees the locked queue.
            if core
                .state
                .compare_exchange(
                    QUEUE_LOCKED,
                    QUEUE_LOCKED | WRITE_LOCKED,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                )
                .is_err()
            {
                // SAFETY: The notifier took this slot. We are its only
                // writer and hold the queue lock.
                unsafe { (*waiter.waker.get()).write(waker) };
                waiter.status.store(KIND_WRITE, Ordering::Relaxed);
                return Poll::Pending;
            }
            // SAFETY: The notified writer is the pinned queue head.
            unsafe { queue.remove(node) };
        }
        _ => {
            // SAFETY: Still armed under the queue lock, with an initialized waker.
            let old = unsafe { waiter.waker.get().cast::<Waker>().replace(waker) };
            drop(queue);
            drop(old);
            return Poll::Pending;
        }
    }
    drop(queue);
    // The queue lock synchronizes with the granter's last node access.
    // SAFETY: The waker has been taken and the initialized waiter is now ours to drop.
    unsafe { node.as_ptr().drop_in_place() };
    *stage = STAGE_GRANTED;
    drop(waker);
    poll_granted(stage, cx)
}

#[cold]
#[inline(never)]
unsafe fn drop_wait_common(core: &RwLockCore, kind: u8, stage: u8, node: NonNull<Waiter>) {
    if stage == STAGE_PARKED {
        // SAFETY: The future owns the pinned, initialized node while parked.
        if unsafe { cancel_parked_waiter(core, node) } {
            return;
        }
        // SAFETY: The releaser has unlinked the node and taken its waker.
        // No one else can access it after publishing the grant.
        unsafe { node.as_ptr().drop_in_place() };
    }

    if kind == KIND_READ {
        core.unlock_read();
    } else {
        core.unlock_write();
    }
}

/// Unlink and drop a cancelled node, or return false if it has already been granted.
///
/// # Safety
/// `node` is pinned, initialized, and owned by the cancelled future.
unsafe fn cancel_parked_waiter(core: &RwLockCore, node: NonNull<Waiter>) -> bool {
    // SAFETY: `node` is initialized while parked and owned by caller for the duration of drop.
    let waiter = unsafe { node.as_ref() };
    if waiter.status.load(Ordering::Acquire) == GRANTED {
        return false;
    }

    let mut queue = core.lock_queue();
    let status = waiter.status.load(Ordering::Relaxed);
    if status == GRANTED {
        return false;
    }

    let was_head = queue.head == Some(node);
    // SAFETY: The queue is locked and all nodes not yet granted are linked.
    unsafe { queue.remove(node) };
    let waker = (status != NOTIFIED).then(|| {
        // SAFETY: An armed node owns one initialized waker.
        unsafe { waiter.waker.get().cast::<Waker>().read() }
    });
    // SAFETY: We unlinked the node and it no longer owns a waker.
    unsafe { node.as_ptr().drop_in_place() };
    let new_head = was_head && !queue.is_empty();
    drop(queue);
    if new_head {
        core.advance(core.state.load(Ordering::Relaxed), None);
    }
    drop(waker);
    true
}

/// Asynchronous reader-writer lock with FIFO, write-preferring admission
/// unless [`with_adaptive_handoff`](Self::with_adaptive_handoff) is selected.
pub struct RwLock<T: ?Sized> {
    core: RwLockCore,
    value: UnsafeCell<T>,
}

// SAFETY: `RwLock` owns `T`, so transferring `RwLock<T>` across threads requires `T: Send`.
unsafe impl<T: ?Sized + Send> Send for RwLock<T> {}
// SAFETY: `RwLock` allows concurrent `&T` (requiring `T: Sync`) and transfers
// `&mut T` across threads (requiring `T: Send`).
unsafe impl<T: ?Sized + Send + Sync> Sync for RwLock<T> {}

impl<T: Sized> RwLock<T> {
    crate::sync::const_fn! {
        /// Creates a new `RwLock` wrapping `value`.
        #[inline]
        pub const fn new(value: T) -> Self {
            Self::const_new(value)
        }
    }

    /// Creates a new `RwLock` wrapping `value` with at most `max_reads`
    /// concurrent readers.
    ///
    /// # Panics
    ///
    /// Panics if `max_reads > u32::MAX >> 3`.
    #[inline]
    pub fn with_max_readers(value: T, max_reads: u32) -> Self {
        assert!(
            max_reads <= DEFAULT_MAX_READERS,
            "a RwLock may not be created with more than {DEFAULT_MAX_READERS} max readers"
        );
        Self::const_with_max_readers(value, max_reads)
    }

    crate::sync::const_fn! {
        /// Creates a new `RwLock` wrapping `value` in a `const` context.
        #[inline]
        pub const fn const_new(value: T) -> Self {
            Self::const_with_max_readers(value, DEFAULT_MAX_READERS)
        }
    }

    crate::sync::const_fn! {
        /// Creates a new `RwLock` wrapping `value` with at most `max_reads`
        /// concurrent readers in a `const` context.
        ///
        /// # Panics
        ///
        /// Panics if `max_reads > u32::MAX >> 3`.
        #[inline]
        pub const fn const_with_max_readers(value: T, max_reads: u32) -> Self {
            assert!(max_reads <= DEFAULT_MAX_READERS);
            Self {
                core: RwLockCore::new(max_reads),
                value: UnsafeCell::new(value),
            }
        }
    }

    /// Trades strict FIFO ordering for throughput when a queued writer
    /// would otherwise leave a free lock idle waiting for its task to run.
    ///
    /// The front writer is woken without reserving the lock. While that
    /// wake is in flight, arriving readers and writers may acquire it,
    /// including through `try_read` and `try_write`. If the woken writer
    /// finds it busy on repoll, it keeps its place and the next handoff
    /// reserves the lock for it. Reader batches still get direct grants.
    ///
    /// This can increase wait latency; it does not bound how long a task
    /// takes to be scheduled. Leave this disabled if admission order matters.
    #[inline]
    #[must_use]
    pub const fn with_adaptive_handoff(mut self) -> Self {
        self.core.writer_tag = HEAD_OFFER as u8;
        self
    }

    /// Consumes this `RwLock`, returning the underlying data.
    #[inline]
    pub fn into_inner(self) -> T {
        self.value.into_inner()
    }
}

impl<T: ?Sized> RwLock<T> {
    /// Locks this `RwLock` with shared read access. Cancel safe.
    #[inline]
    pub fn read(&self) -> Read<'_, T> {
        Read {
            lock: self,
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        }
    }

    /// Locks this `RwLock` with shared read access from a synchronous context,
    /// blocking the current thread.
    ///
    /// # Panics
    ///
    /// Panics if called from within an asynchronous Tokio runtime context.
    #[track_caller]
    #[inline]
    pub fn blocking_read(&self) -> RwLockReadGuard<'_, T> {
        assert_not_in_async_context("blocking_read");
        if let Ok(guard) = self.try_read() {
            return guard;
        }
        self.blocking_read_slow()
    }

    #[cold]
    #[inline(never)]
    fn blocking_read_slow(&self) -> RwLockReadGuard<'_, T> {
        let max = self.core.max_readers as u64;
        let mut backoff = 1u32;
        for _ in 0..32 {
            let s = self.core.state.load(Ordering::Relaxed);
            if (s & QUEUE_MASK) != 0 {
                break;
            }
            if (s & WRITE_LOCKED) == 0
                && (s >> READER_SHIFT) < max
                && let Ok(guard) = self.try_read()
            {
                return guard;
            }
            for _ in 0..backoff {
                spin_loop();
            }
            if backoff < 8 {
                backoff <<= 1;
            }
        }
        block_on_sync_future(self.read())
    }

    /// Locks this `Arc<RwLock<T>>` with shared read access, returning an owned
    /// read guard. Cancel safe.
    #[inline]
    pub fn read_owned(self: Arc<Self>) -> ReadOwned<T> {
        ReadOwned {
            lock: Some(self),
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        }
    }

    /// Attempts to acquire shared read access without waiting.
    #[inline]
    pub fn try_read(&self) -> Result<RwLockReadGuard<'_, T>, TryLockError> {
        if self.core.try_read() {
            // SAFETY: `self.value.get()` is non-null.
            let data = unsafe { NonNull::new_unchecked(self.value.get()) };
            Ok(RwLockReadGuard {
                core: &self.core,
                data,
                _marker: PhantomData,
            })
        } else {
            Err(TryLockError(()))
        }
    }

    /// Attempts to acquire owned shared read access without waiting.
    #[inline]
    pub fn try_read_owned(self: Arc<Self>) -> Result<OwnedRwLockReadGuard<T>, TryLockError> {
        if self.core.try_read() {
            // SAFETY: `self.value.get()` is non-null.
            let data = unsafe { NonNull::new_unchecked(self.value.get()) };
            Ok(OwnedRwLockReadGuard {
                lock: self,
                data,
                _marker: PhantomData,
            })
        } else {
            Err(TryLockError(()))
        }
    }

    /// Locks this `RwLock` with exclusive write access. Cancel safe.
    #[inline]
    pub fn write(&self) -> Write<'_, T> {
        Write {
            lock: self,
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        }
    }

    /// Locks this `RwLock` with exclusive write access from a synchronous
    /// context, blocking the current thread.
    ///
    /// # Panics
    ///
    /// Panics if called from within an asynchronous Tokio runtime context.
    #[track_caller]
    #[inline]
    pub fn blocking_write(&self) -> RwLockWriteGuard<'_, T> {
        assert_not_in_async_context("blocking_write");
        if let Ok(guard) = self.try_write() {
            return guard;
        }
        self.blocking_write_slow()
    }

    #[cold]
    #[inline(never)]
    fn blocking_write_slow(&self) -> RwLockWriteGuard<'_, T> {
        let mut backoff = 1u32;
        for _ in 0..32 {
            let s = self.core.state.load(Ordering::Relaxed);
            if (s & QUEUE_MASK) != 0 {
                break;
            }
            if s == 0
                && let Ok(guard) = self.try_write()
            {
                return guard;
            }
            for _ in 0..backoff {
                spin_loop();
            }
            if backoff < 8 {
                backoff <<= 1;
            }
        }
        block_on_sync_future(self.write())
    }

    /// Locks this `Arc<RwLock<T>>` with exclusive write access, returning an
    /// owned write guard. Cancel safe.
    #[inline]
    pub fn write_owned(self: Arc<Self>) -> WriteOwned<T> {
        WriteOwned {
            lock: Some(self),
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        }
    }

    /// Attempts to acquire exclusive write access without waiting.
    #[inline]
    pub fn try_write(&self) -> Result<RwLockWriteGuard<'_, T>, TryLockError> {
        if self.core.try_write() {
            Ok(RwLockWriteGuard { lock: self })
        } else {
            Err(TryLockError(()))
        }
    }

    /// Attempts to acquire owned exclusive write access without waiting.
    #[inline]
    pub fn try_write_owned(self: Arc<Self>) -> Result<OwnedRwLockWriteGuard<T>, TryLockError> {
        if self.core.try_write() {
            Ok(OwnedRwLockWriteGuard { lock: self })
        } else {
            Err(TryLockError(()))
        }
    }

    /// Returns a mutable reference to the underlying data without locking.
    #[inline]
    pub fn get_mut(&mut self) -> &mut T {
        self.value.get_mut()
    }
}

impl<T: Default> Default for RwLock<T> {
    #[inline]
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> From<T> for RwLock<T> {
    #[inline]
    fn from(s: T) -> Self {
        Self::new(s)
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for RwLock<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("RwLock");
        match self.try_read() {
            Ok(guard) => d.field("data", &&*guard),
            Err(_) => d.field("data", &format_args!("<locked>")),
        };
        d.finish()
    }
}

/// Future returned by [`RwLock::read`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Read<'a, T: ?Sized> {
    lock: &'a RwLock<T>,
    stage: u8,
    waiter: MaybeUninit<Waiter>,
    _pin: PhantomPinned,
}

impl<T: ?Sized> fmt::Debug for Read<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Read").finish_non_exhaustive()
    }
}

impl<'a, T: ?Sized> Future for Read<'a, T> {
    type Output = RwLockReadGuard<'a, T>;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; we never move `self.waiter` out of `this`.
        let this = unsafe { self.get_unchecked_mut() };
        let lock = this.lock;
        // SAFETY: `&raw mut this.waiter` points to a field of a valid reference, so it is non-null.
        let node = unsafe { NonNull::new_unchecked((&raw mut this.waiter).cast::<Waiter>()) };
        // SAFETY: `self` is pinned and `node` points to `self.waiter`, which stays pinned until drop.
        ready!(unsafe { poll_wait_common(&lock.core, KIND_READ, &mut this.stage, node, cx) });
        // SAFETY: `lock.value.get()` points to valid `RwLock` storage and is non-null.
        let data = unsafe { NonNull::new_unchecked(lock.value.get()) };
        Poll::Ready(RwLockReadGuard {
            core: &lock.core,
            data,
            _marker: PhantomData,
        })
    }
}

impl<T: ?Sized> Drop for Read<'_, T> {
    #[inline]
    fn drop(&mut self) {
        if self.stage == STAGE_INIT || self.stage == STAGE_DONE {
            return;
        }
        // SAFETY: The address of the waiter field cannot be null.
        let node = unsafe { NonNull::new_unchecked((&raw mut self.waiter).cast::<Waiter>()) };
        // SAFETY: `self` was pinned whenever `stage` left `STAGE_INIT`.
        unsafe { drop_wait_common(&self.lock.core, KIND_READ, self.stage, node) };
    }
}

/// Future returned by [`RwLock::read_owned`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct ReadOwned<T: ?Sized> {
    lock: Option<Arc<RwLock<T>>>,
    stage: u8,
    waiter: MaybeUninit<Waiter>,
    _pin: PhantomPinned,
}

impl<T: ?Sized> fmt::Debug for ReadOwned<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadOwned").finish_non_exhaustive()
    }
}

impl<T: ?Sized> Future for ReadOwned<T> {
    type Output = OwnedRwLockReadGuard<T>;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; we never move `self.waiter` out of `this`.
        let this = unsafe { self.get_unchecked_mut() };
        let lock_ref = this
            .lock
            .as_deref()
            .expect("ReadOwned polled after completion");
        // SAFETY: `&raw mut this.waiter` points to a field of a valid reference, so it is non-null.
        let node = unsafe { NonNull::new_unchecked((&raw mut this.waiter).cast::<Waiter>()) };
        // SAFETY: `self` is pinned and `node` points to `self.waiter`, which stays pinned until drop.
        ready!(unsafe { poll_wait_common(&lock_ref.core, KIND_READ, &mut this.stage, node, cx) });
        // SAFETY: `lock_ref.value.get()` points to valid `RwLock` storage and is non-null.
        let data = unsafe { NonNull::new_unchecked(lock_ref.value.get()) };
        // SAFETY: `this.lock` was verified `Some` above and has not been modified since.
        let lock = unsafe { this.lock.take().unwrap_unchecked() };
        Poll::Ready(OwnedRwLockReadGuard {
            lock,
            data,
            _marker: PhantomData,
        })
    }
}

impl<T: ?Sized> Drop for ReadOwned<T> {
    #[inline]
    fn drop(&mut self) {
        if self.stage == STAGE_INIT || self.stage == STAGE_DONE {
            return;
        }
        if let Some(lock) = self.lock.as_deref() {
            // SAFETY: The address of the waiter field cannot be null.
            let node = unsafe { NonNull::new_unchecked((&raw mut self.waiter).cast::<Waiter>()) };
            // SAFETY: `self` was pinned whenever `stage` left `STAGE_INIT`.
            unsafe { drop_wait_common(&lock.core, KIND_READ, self.stage, node) };
        }
    }
}

/// Future returned by [`RwLock::write`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Write<'a, T: ?Sized> {
    lock: &'a RwLock<T>,
    stage: u8,
    waiter: MaybeUninit<Waiter>,
    _pin: PhantomPinned,
}

impl<T: ?Sized> fmt::Debug for Write<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Write").finish_non_exhaustive()
    }
}

impl<'a, T: ?Sized> Future for Write<'a, T> {
    type Output = RwLockWriteGuard<'a, T>;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; we never move `self.waiter` out of `this`.
        let this = unsafe { self.get_unchecked_mut() };
        let lock = this.lock;
        // SAFETY: `&raw mut this.waiter` points to a field of a valid reference, so it is non-null.
        let node = unsafe { NonNull::new_unchecked((&raw mut this.waiter).cast::<Waiter>()) };
        // SAFETY: `self` is pinned and `node` points to `self.waiter`, which stays pinned until drop.
        ready!(unsafe { poll_wait_common(&lock.core, KIND_WRITE, &mut this.stage, node, cx) });
        Poll::Ready(RwLockWriteGuard { lock })
    }
}

impl<T: ?Sized> Drop for Write<'_, T> {
    #[inline]
    fn drop(&mut self) {
        if self.stage == STAGE_INIT || self.stage == STAGE_DONE {
            return;
        }
        // SAFETY: The address of the waiter field cannot be null.
        let node = unsafe { NonNull::new_unchecked((&raw mut self.waiter).cast::<Waiter>()) };
        // SAFETY: `self` was pinned whenever `stage` left `STAGE_INIT`.
        unsafe { drop_wait_common(&self.lock.core, KIND_WRITE, self.stage, node) };
    }
}

/// Future returned by [`RwLock::write_owned`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct WriteOwned<T: ?Sized> {
    lock: Option<Arc<RwLock<T>>>,
    stage: u8,
    waiter: MaybeUninit<Waiter>,
    _pin: PhantomPinned,
}

impl<T: ?Sized> fmt::Debug for WriteOwned<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteOwned").finish_non_exhaustive()
    }
}

impl<T: ?Sized> Future for WriteOwned<T> {
    type Output = OwnedRwLockWriteGuard<T>;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; we never move `self.waiter` out of `this`.
        let this = unsafe { self.get_unchecked_mut() };
        let lock_ref = this
            .lock
            .as_deref()
            .expect("WriteOwned polled after completion");
        // SAFETY: `&raw mut this.waiter` points to a field of a valid reference, so it is non-null.
        let node = unsafe { NonNull::new_unchecked((&raw mut this.waiter).cast::<Waiter>()) };
        // SAFETY: `self` is pinned and `node` points to `self.waiter`, which stays pinned until drop.
        ready!(unsafe { poll_wait_common(&lock_ref.core, KIND_WRITE, &mut this.stage, node, cx) });
        // SAFETY: `this.lock` was verified `Some` above and has not been modified since.
        let lock = unsafe { this.lock.take().unwrap_unchecked() };
        Poll::Ready(OwnedRwLockWriteGuard { lock })
    }
}

impl<T: ?Sized> Drop for WriteOwned<T> {
    #[inline]
    fn drop(&mut self) {
        if self.stage == STAGE_INIT || self.stage == STAGE_DONE {
            return;
        }
        if let Some(lock) = self.lock.as_deref() {
            // SAFETY: The address of the waiter field cannot be null.
            let node = unsafe { NonNull::new_unchecked((&raw mut self.waiter).cast::<Waiter>()) };
            // SAFETY: `self` was pinned whenever `stage` left `STAGE_INIT`.
            unsafe { drop_wait_common(&lock.core, KIND_WRITE, self.stage, node) };
        }
    }
}

/// RAII handle granting shared read access to an [`RwLock`].
#[must_use = "if unused the RwLock will immediately unlock"]
pub struct RwLockReadGuard<'a, T: ?Sized> {
    core: &'a RwLockCore,
    data: NonNull<T>,
    _marker: PhantomData<&'a T>,
}

// SAFETY: Shared read access is synchronized by `core`; transferring `&T` requires `T: Sync`.
unsafe impl<T: ?Sized + Sync> Send for RwLockReadGuard<'_, T> {}
// SAFETY: Shared references to `RwLockReadGuard` only expose `&T`, which is safe when `T: Send + Sync`.
unsafe impl<T: ?Sized + Send + Sync> Sync for RwLockReadGuard<'_, T> {}

impl<'a, T: ?Sized> RwLockReadGuard<'a, T> {
    /// Projects this read guard to a sub-component of the locked data.
    #[inline]
    pub fn map<F, U: ?Sized>(this: Self, f: F) -> RwLockReadGuard<'a, U>
    where
        F: FnOnce(&T) -> &U,
    {
        let data = NonNull::from(f(&*this));
        let core = this.core;
        std::mem::forget(this);
        RwLockReadGuard {
            core,
            data,
            _marker: PhantomData,
        }
    }

    /// Fallibly projects this read guard to a sub-component of the locked data.
    #[inline]
    pub fn try_map<F, U: ?Sized>(this: Self, f: F) -> Result<RwLockReadGuard<'a, U>, Self>
    where
        F: FnOnce(&T) -> Option<&U>,
    {
        let data = match f(&*this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        let core = this.core;
        std::mem::forget(this);
        Ok(RwLockReadGuard {
            core,
            data,
            _marker: PhantomData,
        })
    }
}

impl<T: ?Sized> Deref for RwLockReadGuard<'_, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        // SAFETY: Holding `RwLockReadGuard` guarantees shared read access to `data`.
        unsafe { self.data.as_ref() }
    }
}

impl<T: ?Sized> Drop for RwLockReadGuard<'_, T> {
    #[inline(always)]
    fn drop(&mut self) {
        self.core.unlock_read();
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for RwLockReadGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for RwLockReadGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

/// Owned RAII handle granting shared read access to an `Arc<RwLock<T>>`.
#[must_use = "if unused the RwLock will immediately unlock"]
pub struct OwnedRwLockReadGuard<T: ?Sized, U: ?Sized = T> {
    lock: Arc<RwLock<T>>,
    data: NonNull<U>,
    _marker: PhantomData<*const U>,
}

// SAFETY: Dropping `OwnedRwLockReadGuard` can drop `T` (so `T: Send + Sync`),
// while dereferencing reads `&U` (requiring `U: Sync`).
unsafe impl<T: ?Sized + Send + Sync, U: ?Sized + Sync> Send for OwnedRwLockReadGuard<T, U> {}
// SAFETY: Shared references expose `&U` and `&Arc<RwLock<T>>`, which are safe across
// threads when `T: Send + Sync` and `U: Send + Sync`.
unsafe impl<T: ?Sized + Send + Sync, U: ?Sized + Send + Sync> Sync for OwnedRwLockReadGuard<T, U> {}

impl<T: ?Sized, U: ?Sized> OwnedRwLockReadGuard<T, U> {
    /// Projects this owned read guard to a sub-component of the locked data.
    #[inline]
    pub fn map<F, V: ?Sized>(this: Self, f: F) -> OwnedRwLockReadGuard<T, V>
    where
        F: FnOnce(&U) -> &V,
    {
        let data = NonNull::from(f(&*this));
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        OwnedRwLockReadGuard {
            lock,
            data,
            _marker: PhantomData,
        }
    }

    /// Fallibly projects this owned read guard to a sub-component.
    #[inline]
    pub fn try_map<F, V: ?Sized>(this: Self, f: F) -> Result<OwnedRwLockReadGuard<T, V>, Self>
    where
        F: FnOnce(&U) -> Option<&V>,
    {
        let data = match f(&*this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        Ok(OwnedRwLockReadGuard {
            lock,
            data,
            _marker: PhantomData,
        })
    }

    /// Returns a reference to the owning `Arc<RwLock<T>>`.
    #[inline]
    pub fn rwlock(this: &Self) -> &Arc<RwLock<T>> {
        &this.lock
    }
}

impl<T: ?Sized, U: ?Sized> Deref for OwnedRwLockReadGuard<T, U> {
    type Target = U;

    #[inline(always)]
    fn deref(&self) -> &U {
        // SAFETY: Holding `OwnedRwLockReadGuard` guarantees shared read access.
        unsafe { self.data.as_ref() }
    }
}

impl<T: ?Sized, U: ?Sized> Drop for OwnedRwLockReadGuard<T, U> {
    #[inline(always)]
    fn drop(&mut self) {
        self.lock.core.unlock_read();
    }
}

impl<T: ?Sized, U: ?Sized + fmt::Debug> fmt::Debug for OwnedRwLockReadGuard<T, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized, U: ?Sized + fmt::Display> fmt::Display for OwnedRwLockReadGuard<T, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

/// RAII handle granting exclusive write access to an [`RwLock`].
#[must_use = "if unused the RwLock will immediately unlock"]
pub struct RwLockWriteGuard<'a, T: ?Sized> {
    lock: &'a RwLock<T>,
}

// SAFETY: Exclusive write access is synchronized by `RwLock`; `T: Sync` is
// required because `downgrade` can convert into `RwLockReadGuard`.
unsafe impl<T: ?Sized + Send + Sync> Send for RwLockWriteGuard<'_, T> {}
// SAFETY: Shared references to `RwLockWriteGuard` only expose `&T`, safe when `T: Send + Sync`.
unsafe impl<T: ?Sized + Send + Sync> Sync for RwLockWriteGuard<'_, T> {}

impl<'a, T: ?Sized> RwLockWriteGuard<'a, T> {
    /// Projects this write guard to a sub-component of the locked data.
    #[inline]
    pub fn map<F, U: ?Sized>(mut this: Self, f: F) -> RwLockMappedWriteGuard<'a, U>
    where
        F: FnOnce(&mut T) -> &mut U,
    {
        let data = NonNull::from(f(&mut *this));
        let core = &this.lock.core;
        std::mem::forget(this);
        RwLockMappedWriteGuard {
            core,
            data,
            _marker: PhantomData,
        }
    }

    /// Atomically downgrades this write guard into a mapped read guard.
    #[inline]
    pub fn downgrade_map<F, U: ?Sized>(this: Self, f: F) -> RwLockReadGuard<'a, U>
    where
        F: FnOnce(&T) -> &U,
    {
        let data = NonNull::from(f(&*this));
        this.downgrade_to(data)
    }

    /// Fallibly projects this write guard to a sub-component of the locked data.
    #[inline]
    pub fn try_map<F, U: ?Sized>(
        mut this: Self,
        f: F,
    ) -> Result<RwLockMappedWriteGuard<'a, U>, Self>
    where
        F: FnOnce(&mut T) -> Option<&mut U>,
    {
        let data = match f(&mut *this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        let core = &this.lock.core;
        std::mem::forget(this);
        Ok(RwLockMappedWriteGuard {
            core,
            data,
            _marker: PhantomData,
        })
    }

    /// Fallibly downgrades this write guard into a mapped read guard.
    #[inline]
    pub fn try_downgrade_map<F, U: ?Sized>(this: Self, f: F) -> Result<RwLockReadGuard<'a, U>, Self>
    where
        F: FnOnce(&T) -> Option<&U>,
    {
        let data = match f(&*this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        Ok(this.downgrade_to(data))
    }

    /// Converts this write guard into a [`RwLockMappedWriteGuard`] without
    /// changing the referenced type.
    #[inline]
    pub fn into_mapped(this: Self) -> RwLockMappedWriteGuard<'a, T> {
        // SAFETY: `this.lock.value.get()` is non-null.
        let data = unsafe { NonNull::new_unchecked(this.lock.value.get()) };
        let core = &this.lock.core;
        std::mem::forget(this);
        RwLockMappedWriteGuard {
            core,
            data,
            _marker: PhantomData,
        }
    }

    /// Atomically downgrades this write guard into a read guard, waking any
    /// queued readers at the front of the waitlist.
    #[inline]
    pub fn downgrade(self) -> RwLockReadGuard<'a, T> {
        // SAFETY: `self.lock.value.get()` points to valid `RwLock` storage and is non-null.
        let data = unsafe { NonNull::new_unchecked(self.lock.value.get()) };
        self.downgrade_to(data)
    }

    #[inline]
    fn downgrade_to<U: ?Sized>(self, data: NonNull<U>) -> RwLockReadGuard<'a, U> {
        let core = &self.lock.core;
        core.check_downgrade();
        std::mem::forget(self);
        let guard = RwLockReadGuard {
            core,
            data,
            _marker: PhantomData,
        };
        core.downgrade();
        guard
    }
}

impl<T: ?Sized> Deref for RwLockWriteGuard<'_, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        // SAFETY: Holding `RwLockWriteGuard` guarantees exclusive access.
        unsafe { &*self.lock.value.get() }
    }
}

impl<T: ?Sized> DerefMut for RwLockWriteGuard<'_, T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: Holding `RwLockWriteGuard` guarantees exclusive access.
        unsafe { &mut *self.lock.value.get() }
    }
}

impl<T: ?Sized> Drop for RwLockWriteGuard<'_, T> {
    #[inline(always)]
    fn drop(&mut self) {
        self.lock.core.unlock_write();
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for RwLockWriteGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for RwLockWriteGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

/// Mapped RAII handle returned by [`RwLockWriteGuard::map`] and
/// [`RwLockWriteGuard::try_map`].
#[must_use = "if unused the RwLock will immediately unlock"]
pub struct RwLockMappedWriteGuard<'a, T: ?Sized> {
    core: &'a RwLockCore,
    data: NonNull<T>,
    _marker: PhantomData<&'a mut T>,
}

// SAFETY: Exclusive write access is synchronized by `core`.
unsafe impl<T: ?Sized + Send> Send for RwLockMappedWriteGuard<'_, T> {}
// SAFETY: Shared references to `RwLockMappedWriteGuard` only expose `&T`, safe when `T: Send + Sync`.
unsafe impl<T: ?Sized + Send + Sync> Sync for RwLockMappedWriteGuard<'_, T> {}

impl<'a, T: ?Sized> RwLockMappedWriteGuard<'a, T> {
    /// Projects this mapped write guard to a narrower sub-component.
    #[inline]
    pub fn map<F, U: ?Sized>(mut this: Self, f: F) -> RwLockMappedWriteGuard<'a, U>
    where
        F: FnOnce(&mut T) -> &mut U,
    {
        let data = NonNull::from(f(&mut *this));
        let core = this.core;
        std::mem::forget(this);
        RwLockMappedWriteGuard {
            core,
            data,
            _marker: PhantomData,
        }
    }

    /// Fallibly projects this mapped write guard to a narrower sub-component.
    #[inline]
    pub fn try_map<F, U: ?Sized>(
        mut this: Self,
        f: F,
    ) -> Result<RwLockMappedWriteGuard<'a, U>, Self>
    where
        F: FnOnce(&mut T) -> Option<&mut U>,
    {
        let data = match f(&mut *this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        let core = this.core;
        std::mem::forget(this);
        Ok(RwLockMappedWriteGuard {
            core,
            data,
            _marker: PhantomData,
        })
    }
}

impl<T: ?Sized> Deref for RwLockMappedWriteGuard<'_, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        // SAFETY: Holding `RwLockMappedWriteGuard` guarantees exclusive access.
        unsafe { self.data.as_ref() }
    }
}

impl<T: ?Sized> DerefMut for RwLockMappedWriteGuard<'_, T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: Holding `RwLockMappedWriteGuard` guarantees exclusive access.
        unsafe { self.data.as_mut() }
    }
}

impl<T: ?Sized> Drop for RwLockMappedWriteGuard<'_, T> {
    #[inline(always)]
    fn drop(&mut self) {
        self.core.unlock_write();
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for RwLockMappedWriteGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for RwLockMappedWriteGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

/// Owned RAII handle granting exclusive write access to an `Arc<RwLock<T>>`.
#[must_use = "if unused the RwLock will immediately unlock"]
pub struct OwnedRwLockWriteGuard<T: ?Sized> {
    lock: Arc<RwLock<T>>,
}

// SAFETY: Exclusive write access is synchronized by `RwLock`.
unsafe impl<T: ?Sized + Send + Sync> Send for OwnedRwLockWriteGuard<T> {}
// SAFETY: Shared references expose `&T` and `&Arc<RwLock<T>>`, safe when `T: Send + Sync`.
unsafe impl<T: ?Sized + Send + Sync> Sync for OwnedRwLockWriteGuard<T> {}

impl<T: ?Sized> OwnedRwLockWriteGuard<T> {
    /// Projects this owned write guard to a sub-component of the locked data.
    #[inline]
    pub fn map<F, U: ?Sized>(mut this: Self, f: F) -> OwnedRwLockMappedWriteGuard<T, U>
    where
        F: FnOnce(&mut T) -> &mut U,
    {
        let data = NonNull::from(f(&mut *this));
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        OwnedRwLockMappedWriteGuard {
            lock,
            data,
            _marker: PhantomData,
        }
    }

    /// Atomically downgrades this owned write guard into a mapped owned read guard.
    #[inline]
    pub fn downgrade_map<F, U: ?Sized>(this: Self, f: F) -> OwnedRwLockReadGuard<T, U>
    where
        F: FnOnce(&T) -> &U,
    {
        let data = NonNull::from(f(&*this));
        this.downgrade_to(data)
    }

    /// Fallibly projects this owned write guard to a sub-component.
    #[inline]
    pub fn try_map<F, U: ?Sized>(
        mut this: Self,
        f: F,
    ) -> Result<OwnedRwLockMappedWriteGuard<T, U>, Self>
    where
        F: FnOnce(&mut T) -> Option<&mut U>,
    {
        let data = match f(&mut *this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        Ok(OwnedRwLockMappedWriteGuard {
            lock,
            data,
            _marker: PhantomData,
        })
    }

    /// Fallibly downgrades this owned write guard into a mapped owned read guard.
    #[inline]
    pub fn try_downgrade_map<F, U: ?Sized>(
        this: Self,
        f: F,
    ) -> Result<OwnedRwLockReadGuard<T, U>, Self>
    where
        F: FnOnce(&T) -> Option<&U>,
    {
        let data = match f(&*this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        Ok(this.downgrade_to(data))
    }

    /// Converts this owned write guard into an [`OwnedRwLockMappedWriteGuard`].
    #[inline]
    pub fn into_mapped(this: Self) -> OwnedRwLockMappedWriteGuard<T> {
        // SAFETY: `this.lock.value.get()` points to valid `RwLock` storage and is non-null.
        let data = unsafe { NonNull::new_unchecked(this.lock.value.get()) };
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        OwnedRwLockMappedWriteGuard {
            lock,
            data,
            _marker: PhantomData,
        }
    }

    /// Atomically downgrades this owned write guard into an owned read guard.
    #[inline]
    pub fn downgrade(self) -> OwnedRwLockReadGuard<T> {
        // SAFETY: `self.lock.value.get()` points to valid `RwLock` storage and is non-null.
        let data = unsafe { NonNull::new_unchecked(self.lock.value.get()) };
        self.downgrade_to(data)
    }

    #[inline]
    fn downgrade_to<U: ?Sized>(self, data: NonNull<U>) -> OwnedRwLockReadGuard<T, U> {
        self.lock.core.check_downgrade();
        let this = ManuallyDrop::new(self);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        let guard = OwnedRwLockReadGuard {
            lock,
            data,
            _marker: PhantomData,
        };
        guard.lock.core.downgrade();
        guard
    }

    /// Returns a reference to the owning `Arc<RwLock<T>>`.
    #[inline]
    pub fn rwlock(this: &Self) -> &Arc<RwLock<T>> {
        &this.lock
    }
}

impl<T: ?Sized> Deref for OwnedRwLockWriteGuard<T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        // SAFETY: Holding `OwnedRwLockWriteGuard` guarantees exclusive access.
        unsafe { &*self.lock.value.get() }
    }
}

impl<T: ?Sized> DerefMut for OwnedRwLockWriteGuard<T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: Holding `OwnedRwLockWriteGuard` guarantees exclusive access.
        unsafe { &mut *self.lock.value.get() }
    }
}

impl<T: ?Sized> Drop for OwnedRwLockWriteGuard<T> {
    #[inline(always)]
    fn drop(&mut self) {
        self.lock.core.unlock_write();
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for OwnedRwLockWriteGuard<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for OwnedRwLockWriteGuard<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

/// Owned mapped RAII handle returned by [`OwnedRwLockWriteGuard::map`] and
/// [`OwnedRwLockWriteGuard::try_map`].
#[must_use = "if unused the RwLock will immediately unlock"]
pub struct OwnedRwLockMappedWriteGuard<T: ?Sized, U: ?Sized = T> {
    lock: Arc<RwLock<T>>,
    data: NonNull<U>,
    _marker: PhantomData<*mut U>,
}

// SAFETY: Exclusive write access is synchronized by `lock`.
unsafe impl<T: ?Sized + Send + Sync, U: ?Sized + Send> Send for OwnedRwLockMappedWriteGuard<T, U> {}
// SAFETY: Shared references expose `&U` and `&Arc<RwLock<T>>`, safe when `T: Send + Sync` and `U: Send + Sync`.
unsafe impl<T: ?Sized + Send + Sync, U: ?Sized + Send + Sync> Sync
    for OwnedRwLockMappedWriteGuard<T, U>
{
}

impl<T: ?Sized, U: ?Sized> OwnedRwLockMappedWriteGuard<T, U> {
    /// Projects this owned mapped write guard to a narrower sub-component.
    #[inline]
    pub fn map<F, V: ?Sized>(mut this: Self, f: F) -> OwnedRwLockMappedWriteGuard<T, V>
    where
        F: FnOnce(&mut U) -> &mut V,
    {
        let data = NonNull::from(f(&mut *this));
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        OwnedRwLockMappedWriteGuard {
            lock,
            data,
            _marker: PhantomData,
        }
    }

    /// Fallibly projects this owned mapped write guard to a narrower sub-component.
    #[inline]
    pub fn try_map<F, V: ?Sized>(
        mut this: Self,
        f: F,
    ) -> Result<OwnedRwLockMappedWriteGuard<T, V>, Self>
    where
        F: FnOnce(&mut U) -> Option<&mut V>,
    {
        let data = match f(&mut *this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        Ok(OwnedRwLockMappedWriteGuard {
            lock,
            data,
            _marker: PhantomData,
        })
    }

    /// Returns a reference to the owning `Arc<RwLock<T>>`.
    #[inline]
    pub fn rwlock(this: &Self) -> &Arc<RwLock<T>> {
        &this.lock
    }
}

impl<T: ?Sized, U: ?Sized> Deref for OwnedRwLockMappedWriteGuard<T, U> {
    type Target = U;

    #[inline(always)]
    fn deref(&self) -> &U {
        // SAFETY: Holding `OwnedRwLockMappedWriteGuard` guarantees exclusive access.
        unsafe { self.data.as_ref() }
    }
}

impl<T: ?Sized, U: ?Sized> DerefMut for OwnedRwLockMappedWriteGuard<T, U> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut U {
        // SAFETY: Holding `OwnedRwLockMappedWriteGuard` guarantees exclusive access.
        unsafe { self.data.as_mut() }
    }
}

impl<T: ?Sized, U: ?Sized> Drop for OwnedRwLockMappedWriteGuard<T, U> {
    #[inline(always)]
    fn drop(&mut self) {
        self.lock.core.unlock_write();
    }
}

impl<T: ?Sized, U: ?Sized + fmt::Debug> fmt::Debug for OwnedRwLockMappedWriteGuard<T, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized, U: ?Sized + fmt::Display> fmt::Display for OwnedRwLockMappedWriteGuard<T, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom)))]
mod tests;
