//! Asynchronous fair mutual exclusion lock.
//!
//! Drop-in replacement for `tokio::sync::Mutex` ([`Mutex`], [`MutexGuard`],
//! [`OwnedMutexGuard`], [`MappedMutexGuard`], [`OwnedMappedMutexGuard`]):
//!
//! - Uses one `AtomicU32` for ownership (`UNLOCKED`, `LOCKED`, `CONTENDED`)
//!   and for the lock of its intrusive FIFO: `24` bytes total header on
//!   64-bit targets (`12` on 32-bit), zero heap allocations, `const fn const_new`.
//! - Uncontended `try_lock`, `lock`, and **guard `Drop`** complete with a
//!   single atomic read-modify-write and **zero** waitlist lock acquisitions.
//! - A fresh `lock` poll performs a single `fetch_add(1)` that acquires an
//!   unlocked mutex directly, or acquires the queue lock in the same RMW
//!   when the mutex is already held — so parking the first waiter, parking
//!   additional waiters, handing off ownership, and cancelling a wait each
//!   take a single atomic read-modify-write.
//! - Contended unlocks perform direct FIFO handoff without releasing to
//!   bargers, downgrade `CONTENDED` back to `LOCKED` when the queue empties
//!   so the next unlock takes the lock-free fast path, and keep uncontended
//!   `Lock` futures from touching `Waiter` storage.

use std::cell::UnsafeCell;
use std::fmt;
use std::future::Future;
use std::hint::spin_loop;
use std::marker::{PhantomData, PhantomPinned};
use std::mem::{ManuallyDrop, MaybeUninit};
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::ptr::{NonNull, null_mut};
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};

use crate::TryLockError;
use crate::blocking::{assert_not_in_async_context, block_on_sync_future};
use crate::notify::waker_eq;
use crate::sync::atomic::{AtomicPtr, AtomicU8, AtomicU32, Ordering};
// Loom's models yield to the queue's holder instead of backing off.
#[cfg(all(test, ruio_loom))]
use crate::sync::spin_wait as back_off;

// State word layout (`AtomicU32`):
// - `UNLOCKED`  (`0x0000_0000`): unlocked, queue empty, queue unlocked.
// - `LOCKED`    (`0x0000_0001`): locked, queue empty, queue unlocked.
// - `CONTENDED` (`0x8000_0001`): locked, queue non-empty, queue unlocked.
//
// Any value with `(state & QUEUE_LOCK_MASK) != 0` has the queue locked
// (`0x0000_0002..0x8000_0000` from `LOCKED`, `0x8000_0002..=0xFFFF_FFFF`
// from `CONTENDED`).
//
// `poll_lock_common` uses `fetch_add(1, Acquire)` when `tail` appears null:
// - `UNLOCKED  -> LOCKED`: mutex acquired in one RMW.
// - `LOCKED    -> LOCKED + 1`: queue lock acquired in the same RMW (queue empty).
// - `CONTENDED -> CONTENDED + 1`: queue lock acquired in the same RMW (queue non-empty).
// - any already-locked value: increments the locked count; the caller backs
//   off and retries once the holder publishes the new unlocked state with a
//   `Release` store.
const UNLOCKED: u32 = 0;
const LOCKED: u32 = 1;
const CONTENDED_BIT: u32 = 1 << 31;
const CONTENDED: u32 = CONTENDED_BIT | LOCKED;
const QUEUE_LOCK_MASK: u32 = 0x7FFF_FFFE;

#[inline(always)]
const fn is_queue_locked(state: u32) -> bool {
    state & QUEUE_LOCK_MASK != 0
}

const STAGE_INIT: u8 = 0;
const STAGE_DONE: u8 = 1;
const STAGE_PARKED: u8 = 2;
const STAGE_GRANTED: u8 = 3;

struct Waiter {
    /// `0` while queued, `1` once ownership has been handed off and unlinked.
    granted: AtomicU8,
    /// Initialized while queued: whoever unlinks the waiter takes it out.
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<Option<NonNull<Waiter>>>,
    next: UnsafeCell<Option<NonNull<Waiter>>>,
    _pin: PhantomPinned,
}

// SAFETY: `granted` is atomic; `waker`, `prev`, and `next` are mutated
// exclusively under the queue lock (and `Waker: Send`).
unsafe impl Send for Waiter {}
// SAFETY: `granted` is atomic; `waker`, `prev`, and `next` are synchronized by
// the queue lock (and read-only `waker_eq` while parked).
unsafe impl Sync for Waiter {}

/// Only the guard follows pointers or modifies the queue. Other threads may
/// sample whether the tail is null, but never dereference it.
///
/// `state` is the unlocked ownership state (`UNLOCKED`, `LOCKED`, or
/// `CONTENDED`) the guard publishes as it is dropped, which unlocks the queue.
/// No waker is woken or dropped while a guard is held, so contenders wait only
/// for a list edit.
struct WaitGuard<'a> {
    core: &'a MutexCore,
    state: u32,
}

impl WaitGuard<'_> {
    #[inline]
    fn head(&self) -> Option<NonNull<Waiter>> {
        // SAFETY: Holding the guard excludes changes to the head.
        unsafe { *self.core.head.get() }
    }

    #[inline]
    fn set_head(&mut self, head: Option<NonNull<Waiter>>) {
        // SAFETY: Holding the guard grants exclusive access to the head.
        unsafe { *self.core.head.get() = head };
    }

    #[inline]
    fn set_tail(&mut self, tail: Option<NonNull<Waiter>>) {
        self.core
            .tail
            .store(tail.map_or(null_mut(), NonNull::as_ptr), Ordering::Relaxed);
    }

    /// Initialize `node` and push it onto an empty FIFO queue.
    ///
    /// # Safety
    /// Caller holds the queue lock, the queue is empty, and `node` points to
    /// pinned, unlinked waiter storage.
    #[inline]
    unsafe fn push_empty_init(&mut self, node: NonNull<Waiter>, waker: Waker) {
        // SAFETY: `node` points to pinned, unlinked waiter storage owned by the caller.
        unsafe {
            node.as_ptr().write(Waiter {
                granted: AtomicU8::new(0),
                waker: UnsafeCell::new(MaybeUninit::new(waker)),
                prev: UnsafeCell::new(None),
                next: UnsafeCell::new(None),
                _pin: PhantomPinned,
            });
        }
        self.set_head(Some(node));
        self.set_tail(Some(node));
    }

    /// Initialize the queue-independent fields of `node` (`granted = 0`,
    /// `waker`, `next = None`) before acquiring the queue lock.
    ///
    /// # Safety
    /// `node` points to pinned, unlinked waiter storage owned by the caller.
    #[inline]
    unsafe fn init_waiter_unlinked(node: NonNull<Waiter>, waker: Waker) {
        let p = node.as_ptr();
        // SAFETY: `p` points to aligned, allocated `Waiter` storage.
        let granted = unsafe { &raw mut (*p).granted };
        // SAFETY: `p` is unlinked and owned exclusively by the caller.
        unsafe { granted.write(AtomicU8::new(0)) };
        // SAFETY: `p` points to aligned, allocated `Waiter` storage.
        let waker_slot = unsafe { &raw mut (*p).waker };
        // SAFETY: `p` is unlinked and owned exclusively by the caller.
        unsafe { waker_slot.write(UnsafeCell::new(MaybeUninit::new(waker))) };
        // SAFETY: `p` points to aligned, allocated `Waiter` storage.
        let next = unsafe { &raw mut (*p).next };
        // SAFETY: `p` is unlinked and owned exclusively by the caller.
        unsafe { next.write(UnsafeCell::new(None)) };
    }

    /// Link a waiter initialized with [`Self::init_waiter_unlinked`] onto the
    /// back of the FIFO queue.
    ///
    /// # Safety
    /// Caller holds the queue lock and `node` was initialized via
    /// `init_waiter_unlinked` and is pinned and unlinked.
    #[inline]
    unsafe fn link_back(&mut self, node: NonNull<Waiter>) {
        let p = node.as_ptr();
        let tail = NonNull::new(self.core.tail.load(Ordering::Relaxed));
        // SAFETY: `p` points to aligned, allocated `Waiter` storage.
        let prev = unsafe { &raw mut (*p).prev };
        // SAFETY: Caller holds the queue lock; initializes `prev` in place once.
        unsafe { prev.write(UnsafeCell::new(tail)) };
        if let Some(tail) = tail {
            // SAFETY: Caller holds the queue lock and `tail` is a linked, initialized `Waiter`.
            let tail_waiter = unsafe { tail.as_ref() };
            // SAFETY: Caller holds the queue lock, granting exclusive access to `tail_waiter.next`.
            unsafe { *tail_waiter.next.get() = Some(node) };
        } else {
            self.set_head(Some(node));
        }
        self.set_tail(Some(node));
    }

    /// Pop the front waiter from the FIFO queue, returning the popped node
    /// and whether the queue is now empty.
    #[inline]
    fn pop_front(&mut self) -> Option<(NonNull<Waiter>, bool)> {
        let head = self.head()?;
        // SAFETY: Caller holds the queue lock and `head` is a linked, initialized `Waiter`.
        let head_waiter = unsafe { head.as_ref() };
        // SAFETY: Caller holds the queue lock, granting exclusive access to `head_waiter.next`.
        let next = unsafe { *head_waiter.next.get() };
        self.set_head(next);
        let is_empty = match next {
            Some(n) => {
                // SAFETY: Caller holds the queue lock and `n` is a linked, initialized `Waiter`.
                let next_waiter = unsafe { n.as_ref() };
                // SAFETY: Caller holds the queue lock, granting exclusive access to `next_waiter.prev`.
                unsafe { *next_waiter.prev.get() = None };
                false
            }
            None => {
                self.set_tail(None);
                true
            }
        };
        Some((head, is_empty))
    }

    /// Unlink `node` from anywhere in the queue, returning whether the queue
    /// is now empty.
    ///
    /// # Safety
    /// Caller holds the queue lock and `node` is linked in `self`.
    #[inline]
    unsafe fn remove(&mut self, node: NonNull<Waiter>) -> bool {
        // SAFETY: Caller holds the queue lock and `node` is a linked, initialized `Waiter`.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Caller holds the queue lock, granting exclusive access to `waiter.prev`.
        let prev = unsafe { *waiter.prev.get() };
        // SAFETY: Caller holds the queue lock, granting exclusive access to `waiter.next`.
        let next = unsafe { *waiter.next.get() };
        match prev {
            Some(pr) => {
                // SAFETY: Caller holds the queue lock and `pr` is a linked, initialized `Waiter`.
                let prev_waiter = unsafe { pr.as_ref() };
                // SAFETY: Caller holds the queue lock, granting exclusive access to `prev_waiter.next`.
                unsafe { *prev_waiter.next.get() = next };
            }
            None => self.set_head(next),
        }
        match next {
            Some(nx) => {
                // SAFETY: Caller holds the queue lock and `nx` is a linked, initialized `Waiter`.
                let next_waiter = unsafe { nx.as_ref() };
                // SAFETY: Caller holds the queue lock, granting exclusive access to `next_waiter.prev`.
                unsafe { *next_waiter.prev.get() = prev };
                false
            }
            None => {
                self.set_tail(prev);
                prev.is_none()
            }
        }
    }

    /// Releases ownership while already holding the queue lock: hands off to
    /// the front waiter if any, otherwise transitions the mutex to `UNLOCKED`.
    #[inline]
    fn unlock_held(mut self) {
        if let Some((node, is_empty)) = self.pop_front() {
            // If no further waiters remain behind `node`, downgrade to `LOCKED`
            // so `node`'s eventual unlock takes the fast lock-free path.
            if is_empty {
                self.state = LOCKED;
            }
            // SAFETY: `node` was popped under the queue lock; storing `granted = 1`
            // with `Release` publishes the previous holder's writes and is the
            // final access to `node`.
            let waker = unsafe { finish_waiter(node) };
            drop(self);
            waker.wake();
            return;
        }
        self.state = UNLOCKED;
    }
}

/// Type-erased synchronization header shared by [`Mutex`] and [`MappedMutexGuard`].
struct MutexCore {
    state: AtomicU32,
    head: UnsafeCell<Option<NonNull<Waiter>>>,
    tail: AtomicPtr<Waiter>,
}

// SAFETY: The queue lock in `state` guards the queue links and both endpoints.
// The only unlocked access to either endpoint is an atomic null check on `tail`.
unsafe impl Send for MutexCore {}
// SAFETY: The same synchronization protects access through shared references.
unsafe impl Sync for MutexCore {}
impl std::panic::UnwindSafe for MutexCore {}
impl std::panic::RefUnwindSafe for MutexCore {}

impl Drop for WaitGuard<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        // While the queue is locked, no owner fast unlock (`CAS(LOCKED -> UNLOCKED)`)
        // or other queue locker can succeed, and any racing `fetch_add(1)` from a
        // fresh `Lock` only increments the locked count (never reaching an unlocked
        // state) and backs off to retry. A plain `Release` store publishes the new
        // unlocked state and resets any racing increments without losing an update.
        #[cfg(not(all(test, ruio_loom)))]
        self.core.state.store(self.state, Ordering::Release);
        // Loom orders a plain store only after writes its thread has seen; a
        // `swap` orders it after any racing `fetch_add(1)` on the locked word
        // and lets us assert the state invariant.
        #[cfg(all(test, ruio_loom))]
        {
            let word = self.core.state.swap(self.state, Ordering::Release);
            assert!(is_queue_locked(word), "unexpected mutex state {word:#x}");
            if self.state == UNLOCKED {
                assert_eq!(word & CONTENDED_BIT, 0);
            }
        }
    }
}

/// Waits a round for the edit that has the queue locked: twice as long as
/// the round before, up to sixteen pauses, as every look at the word takes
/// its cache line from the editor, who is writing the queue's ends beside
/// it. The rounds from the seventh on yield as well, in case the editor has
/// lost its processor. They go on until the edit is over: the store that
/// unlocks the queue could not wake a contender that slept.
#[cfg(not(all(test, ruio_loom)))]
#[inline]
fn back_off(round: &mut u32) {
    for _ in 0..1u32 << (*round).min(4) {
        spin_loop();
    }
    if *round < 6 {
        *round += 1;
    } else {
        std::thread::yield_now();
    }
}

impl MutexCore {
    crate::sync::const_fn! {
        #[inline]
        const fn new() -> Self {
            Self {
                state: AtomicU32::new(UNLOCKED),
                head: UnsafeCell::new(None),
                tail: AtomicPtr::new(null_mut()),
            }
        }
    }

    /// Locks the queue with a compare-exchange from an expected unlocked state
    /// (`LOCKED` or `CONTENDED`), falling back to backoff on a miss.
    #[inline(always)]
    fn lock_waiters(&self, state: u32) -> WaitGuard<'_> {
        match self.try_lock_waiters(state) {
            Ok(guard) => guard,
            Err(actual) => self.lock_waiters_slow(actual),
        }
    }

    /// Locks the queue if the word is `state` (`LOCKED` or `CONTENDED`), or
    /// returns the observed word.
    #[inline(always)]
    fn try_lock_waiters(&self, state: u32) -> Result<WaitGuard<'_>, u32> {
        self.state
            .compare_exchange(state, state + 1, Ordering::Acquire, Ordering::Relaxed)
            .map(|_| WaitGuard { core: self, state })
    }

    #[cold]
    #[inline(never)]
    fn lock_waiters_slow(&self, mut state: u32) -> WaitGuard<'_> {
        let mut round = 0;
        loop {
            if is_queue_locked(state) {
                back_off(&mut round);
                // Look before trying again, which leaves the word's cache
                // line with the edit under way. Loom may show a load the
                // locked word forever, so its models guess that the edit is
                // over, and try.
                #[cfg(not(all(test, ruio_loom)))]
                {
                    state = self.state.load(Ordering::Relaxed);
                    continue;
                }
                #[cfg(all(test, ruio_loom))]
                {
                    state = (state & CONTENDED_BIT) | LOCKED;
                }
            }
            match self.try_lock_waiters(state) {
                Ok(guard) => return guard,
                Err(actual) => state = actual,
            }
        }
    }

    /// Locks the queue to enqueue a waiter, or acquires the mutex directly
    /// (returning `None`) if the owner released it in the meantime.
    #[cold]
    #[inline(never)]
    fn lock_waiters_to_park_slow(&self, mut state: u32) -> Option<WaitGuard<'_>> {
        let mut round = 0;
        loop {
            if state == UNLOCKED {
                match self.state.compare_exchange(
                    UNLOCKED,
                    LOCKED,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => return None,
                    Err(actual) => {
                        state = actual;
                        continue;
                    }
                }
            }
            if is_queue_locked(state) {
                back_off(&mut round);
                #[cfg(not(all(test, ruio_loom)))]
                {
                    state = self.state.load(Ordering::Relaxed);
                    continue;
                }
                #[cfg(all(test, ruio_loom))]
                {
                    state = (state & CONTENDED_BIT) | LOCKED;
                }
            }
            match self.try_lock_waiters(state) {
                Ok(guard) => return Some(guard),
                Err(actual) => state = actual,
            }
        }
    }

    /// This is a routing hint. A null tail still requires an atomic state
    /// transition, and a non-null tail still requires checking the locked queue.
    #[inline]
    fn may_have_waiters(&self) -> bool {
        !self.tail.load(Ordering::Relaxed).is_null()
    }

    #[inline(always)]
    fn try_lock(&self) -> bool {
        self.state
            .compare_exchange(UNLOCKED, LOCKED, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
    }

    #[inline(always)]
    fn unlock(&self) {
        let slow = if self.may_have_waiters() {
            CONTENDED
        } else if let Err(actual) =
            self.state
                .compare_exchange(LOCKED, UNLOCKED, Ordering::Release, Ordering::Relaxed)
        {
            actual
        } else {
            return;
        };
        self.unlock_slow(slow);
    }

    #[cold]
    #[inline(never)]
    fn unlock_slow(&self, guess: u32) {
        let q = if !is_queue_locked(guess) {
            self.lock_waiters(guess)
        } else {
            self.lock_waiters_slow(guess)
        };
        q.unlock_held();
    }
}

/// Take the waker out of a popped `node` and mark `granted = 1` with
/// `Release` as the final access to `node`.
///
/// # Safety
/// Caller holds the queue lock and has already unlinked `node`.
#[inline]
unsafe fn finish_waiter(node: NonNull<Waiter>) -> Waker {
    // SAFETY: Caller holds the queue lock and `node` is an initialized, pinned `Waiter`
    // that remains alive until the final `Release` store to `granted`.
    let waiter = unsafe { node.as_ref() };
    // SAFETY: `node` was queued until the caller unlinked it, so `waker` is
    // initialized, and no one else can take it out now.
    let waker = unsafe { waiter.waker.get().cast::<Waker>().read() };
    waiter.granted.store(1, Ordering::Release);
    waker
}

/// The future already owns the lock. Keep that grant if the budget makes
/// it yield; its next poll or its destructor will pick it up.
#[inline]
fn poll_granted(stage: &mut u8, cx: &mut Context<'_>) -> Poll<()> {
    match crate::coop::poll_step(cx) {
        Poll::Ready(coop) => {
            coop.made_progress();
            *stage = STAGE_DONE;
            Poll::Ready(())
        }
        Poll::Pending => {
            *stage = STAGE_GRANTED;
            Poll::Pending
        }
    }
}

#[inline(always)]
unsafe fn poll_lock_common(
    core: &MutexCore,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    if *stage == STAGE_INIT {
        if !core.may_have_waiters() {
            let coop = ready!(crate::coop::poll_step(cx));
            let old = core.state.fetch_add(1, Ordering::Acquire);
            if old == UNLOCKED {
                coop.made_progress();
                *stage = STAGE_DONE;
                return Poll::Ready(());
            }
            drop(coop);
            // SAFETY: `node` is pinned storage owned by this `STAGE_INIT` future.
            return unsafe { poll_lock_park_from_fetch(core, stage, node, cx, old) };
        }
        // SAFETY: `node` is pinned storage owned by this `STAGE_INIT` future.
        return unsafe { poll_lock_park(core, stage, node, cx) };
    }
    // SAFETY: `stage != STAGE_INIT`; `node` is pinned storage initialized while parked.
    unsafe { poll_lock_resumed(core, stage, node, cx) }
}

/// Handles polling a `Lock` / `LockOwned` that is no longer in `STAGE_INIT`.
/// Outlined so `Lock::poll` stays small enough for callers' async state
/// machines to inline the uncontended fast path.
#[inline(never)]
unsafe fn poll_lock_resumed(
    core: &MutexCore,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    match *stage {
        STAGE_PARKED => {
            // SAFETY: The parked future keeps its initialized waiter pinned.
            let waiter = unsafe { node.as_ref() };
            if waiter.granted.load(Ordering::Acquire) != 0 {
                return poll_granted(stage, cx);
            }
            // SAFETY: The poller is the sole writer of the waker slot;
            // a racing handoff reads it without changing its contents.
            if unsafe { waker_eq(waiter.waker.get().cast::<Waker>(), cx.waker()) } {
                return Poll::Pending;
            }
            // SAFETY: `node` is pinned and initialized while `STAGE_PARKED`.
            unsafe { poll_lock_replace_waker(core, stage, node, cx) }
        }
        STAGE_GRANTED => poll_granted(stage, cx),
        _ => panic!("Lock polled after completion"),
    }
}

/// Complete parking after `fetch_add(1, Acquire)` observed a non-`UNLOCKED`
/// state `old`.
#[cold]
#[inline(never)]
unsafe fn poll_lock_park_from_fetch(
    core: &MutexCore,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
    old: u32,
) -> Poll<()> {
    if old == LOCKED {
        // Our `fetch_add(1)` transitioned `LOCKED -> LOCKED + 1`: we already
        // hold the queue lock and the queue is guaranteed empty. Create the
        // guard first so a panic in `waker.clone()` restores `LOCKED`.
        let mut q = WaitGuard {
            core,
            state: LOCKED,
        };
        let cloned = cx.waker().clone();
        // SAFETY: We hold the queue lock, the queue is empty, and `node` is pinned and unlinked.
        unsafe { q.push_empty_init(node, cloned) };
        q.state = CONTENDED;
        drop(q);
        *stage = STAGE_PARKED;
        return Poll::Pending;
    }
    if old == CONTENDED {
        // Our `fetch_add(1)` transitioned `CONTENDED -> CONTENDED + 1`: we
        // already hold the queue lock.
        let mut q = WaitGuard {
            core,
            state: CONTENDED,
        };
        let cloned = cx.waker().clone();
        // SAFETY: `node` points to pinned, unlinked waiter storage owned by this future.
        unsafe { WaitGuard::init_waiter_unlinked(node, cloned) };
        // SAFETY: We hold the queue lock and `node` was initialized above.
        unsafe { q.link_back(node) };
        drop(q);
        *stage = STAGE_PARKED;
        return Poll::Pending;
    }
    // SAFETY: `node` is pinned storage owned by this `STAGE_INIT` future.
    unsafe { poll_lock_park_contended(core, stage, node, cx, old) }
}

/// Complete parking when `fetch_add(1)` observed an already-locked queue.
#[cold]
#[inline(never)]
unsafe fn poll_lock_park_contended(
    core: &MutexCore,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
    old: u32,
) -> Poll<()> {
    let cloned = cx.waker().clone();
    // SAFETY: `node` points to pinned, unlinked waiter storage owned by this future.
    unsafe { WaitGuard::init_waiter_unlinked(node, cloned) };
    let Some(mut q) = core.lock_waiters_to_park_slow(old) else {
        // Acquired directly without queueing; drop the unused waker.
        // SAFETY: `node` was initialized above and never linked into the queue.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: `waker` was written above and is exclusively owned by this future.
        unsafe { std::ptr::drop_in_place(waiter.waker.get().cast::<Waker>()) };
        return poll_granted(stage, cx);
    };
    // SAFETY: We hold the queue lock and `node` was initialized above.
    unsafe { q.link_back(node) };
    q.state = CONTENDED;
    drop(q);
    *stage = STAGE_PARKED;
    Poll::Pending
}

/// Park from `STAGE_INIT` when `may_have_waiters()` was true.
#[cold]
#[inline(never)]
unsafe fn poll_lock_park(
    core: &MutexCore,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    let cloned = cx.waker().clone();
    // SAFETY: `node` points to pinned, unlinked waiter storage owned by this future.
    unsafe { WaitGuard::init_waiter_unlinked(node, cloned) };
    let mut q = match core.try_lock_waiters(CONTENDED) {
        Ok(guard) => guard,
        Err(actual) => {
            let Some(guard) = core.lock_waiters_to_park_slow(actual) else {
                // SAFETY: `node` was initialized above and never linked into the queue.
                let waiter = unsafe { node.as_ref() };
                // SAFETY: `waker` was written above and is exclusively owned by this future.
                unsafe { std::ptr::drop_in_place(waiter.waker.get().cast::<Waker>()) };
                return poll_granted(stage, cx);
            };
            guard
        }
    };
    // SAFETY: We hold the queue lock and `node` was initialized above.
    unsafe { q.link_back(node) };
    q.state = CONTENDED;
    drop(q);
    *stage = STAGE_PARKED;
    Poll::Pending
}

/// Replace the waker of a `STAGE_PARKED` waiter after `waker_eq` returned false.
#[cold]
#[inline(never)]
unsafe fn poll_lock_replace_waker(
    core: &MutexCore,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    let cloned = cx.waker().clone();
    let guard = core.lock_waiters(CONTENDED);
    // SAFETY: `node` is pinned, initialized while parked, and alive while polled.
    let waiter = unsafe { node.as_ref() };
    if waiter.granted.load(Ordering::Relaxed) != 0 {
        drop(guard);
        drop(cloned);
        return poll_granted(stage, cx);
    }
    let waker_ptr = waiter.waker.get().cast::<Waker>();
    // SAFETY: Still queued under the queue lock; `waker` is initialized and exclusively accessed.
    let old = unsafe { waker_ptr.read() };
    // SAFETY: Still queued under the queue lock; write replacement waker into the vacated slot.
    unsafe { waker_ptr.write(cloned) };
    drop(guard);
    drop(old);
    Poll::Pending
}

#[cold]
#[inline(never)]
unsafe fn drop_lock_common(core: &MutexCore, stage: u8, node: NonNull<Waiter>) {
    if stage == STAGE_GRANTED {
        core.unlock();
        return;
    }
    // `STAGE_PARKED`: fast lock-free check first.
    // SAFETY: `node` is initialized while parked and owned by caller for the duration of drop.
    let waiter = unsafe { node.as_ref() };
    if waiter.granted.load(Ordering::Acquire) != 0 {
        core.unlock();
        return;
    }

    let mut q = core.lock_waiters(CONTENDED);
    if waiter.granted.load(Ordering::Relaxed) != 0 {
        q.unlock_held();
        return;
    }
    // Still queued: unlink under the queue lock, then drop the waker outside.
    // SAFETY: We hold the queue lock and `node` is linked in `q` while `granted == 0`.
    let is_empty = unsafe { q.remove(node) };
    if is_empty {
        // Only the queue holder can change `CONTENDED`. An owner that already
        // entered `unlock_slow` will recheck the list under this lock.
        q.state = LOCKED;
    }
    drop(q);
    // SAFETY: `node` was unlinked above while `granted == 0`, so `waker` is
    // initialized and exclusively owned by this destructor.
    unsafe { std::ptr::drop_in_place(waiter.waker.get().cast::<Waker>()) };
}

/// Asynchronous fair mutual exclusion lock.
pub struct Mutex<T: ?Sized> {
    core: MutexCore,
    value: UnsafeCell<T>,
}

// SAFETY: `Mutex` enforces exclusive access to `value`; `T: Send` suffices for
// `Send` because guards transfer exclusive `&mut T` across threads.
unsafe impl<T: ?Sized + Send> Send for Mutex<T> {}
// SAFETY: `Mutex` enforces exclusive access to `value`; `T: Send` suffices for
// `Sync` because guards transfer exclusive `&mut T` across threads.
unsafe impl<T: ?Sized + Send> Sync for Mutex<T> {}

impl<T: Sized> Mutex<T> {
    crate::sync::const_fn! {
        /// Creates a new unlocked mutex wrapping `t`.
        #[inline]
        pub const fn new(t: T) -> Self {
            Self::const_new(t)
        }
    }

    crate::sync::const_fn! {
        /// Creates a new unlocked mutex wrapping `t` in a `const` context.
        #[inline]
        pub const fn const_new(t: T) -> Self {
            Self {
                core: MutexCore::new(),
                value: UnsafeCell::new(t),
            }
        }
    }

    /// Consumes the mutex, returning the underlying data.
    #[inline]
    pub fn into_inner(self) -> T {
        self.value.into_inner()
    }
}

impl<T: ?Sized> Mutex<T> {
    /// Locks this mutex, causing the current task to wait fairly until the lock
    /// is acquired. Cancel safe.
    #[inline]
    pub fn lock(&self) -> Lock<'_, T> {
        Lock {
            mutex: self,
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        }
    }

    /// Locks this mutex from a synchronous context, blocking the current thread
    /// until the lock is acquired.
    ///
    /// # Panics
    ///
    /// Panics if called from within an asynchronous Tokio runtime context.
    #[track_caller]
    #[inline]
    pub fn blocking_lock(&self) -> MutexGuard<'_, T> {
        assert_not_in_async_context("blocking_lock");
        if let Ok(guard) = self.try_lock() {
            return guard;
        }
        self.blocking_lock_slow()
    }

    #[cold]
    #[inline(never)]
    fn blocking_lock_slow(&self) -> MutexGuard<'_, T> {
        // Spin briefly only while no waiters are queued (`LOCKED`); bail
        // immediately on `CONTENDED` to preserve strict FIFO order.
        let mut backoff = 1u32;
        for _ in 0..32 {
            let s = self.core.state.load(Ordering::Relaxed);
            if s == UNLOCKED {
                if self.core.try_lock() {
                    return MutexGuard { lock: self };
                }
            } else if s & CONTENDED_BIT != 0 {
                break;
            }
            for _ in 0..backoff {
                spin_loop();
            }
            if backoff < 8 {
                backoff <<= 1;
            }
        }
        block_on_sync_future(self.lock())
    }

    /// Locks an `Arc<Mutex<T>>` from a synchronous context, returning an owned
    /// guard.
    ///
    /// # Panics
    ///
    /// Panics if called from within an asynchronous Tokio runtime context.
    #[track_caller]
    #[inline]
    pub fn blocking_lock_owned(self: Arc<Self>) -> OwnedMutexGuard<T> {
        assert_not_in_async_context("blocking_lock_owned");
        if self.core.try_lock() {
            return OwnedMutexGuard { lock: self };
        }
        self.blocking_lock_owned_slow()
    }

    #[cold]
    #[inline(never)]
    fn blocking_lock_owned_slow(self: Arc<Self>) -> OwnedMutexGuard<T> {
        let mut backoff = 1u32;
        for _ in 0..32 {
            let s = self.core.state.load(Ordering::Relaxed);
            if s == UNLOCKED {
                if self.core.try_lock() {
                    return OwnedMutexGuard { lock: self };
                }
            } else if s & CONTENDED_BIT != 0 {
                break;
            }
            for _ in 0..backoff {
                spin_loop();
            }
            if backoff < 8 {
                backoff <<= 1;
            }
        }
        block_on_sync_future(self.lock_owned())
    }

    /// Locks this mutex, returning an owned RAII guard. Cancel safe.
    #[inline]
    pub fn lock_owned(self: Arc<Self>) -> LockOwned<T> {
        LockOwned {
            mutex: Some(self),
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        }
    }

    /// Attempts to acquire the lock without waiting.
    #[inline]
    pub fn try_lock(&self) -> Result<MutexGuard<'_, T>, TryLockError> {
        if self.core.try_lock() {
            Ok(MutexGuard { lock: self })
        } else {
            Err(TryLockError(()))
        }
    }

    /// Attempts to acquire the lock without waiting, returning an owned guard.
    #[inline]
    pub fn try_lock_owned(self: Arc<Self>) -> Result<OwnedMutexGuard<T>, TryLockError> {
        if self.core.try_lock() {
            Ok(OwnedMutexGuard { lock: self })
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

impl<T: Default> Default for Mutex<T> {
    #[inline]
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> From<T> for Mutex<T> {
    #[inline]
    fn from(s: T) -> Self {
        Self::new(s)
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for Mutex<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("Mutex");
        match self.try_lock() {
            Ok(guard) => d.field("data", &&*guard),
            Err(_) => d.field("data", &format_args!("<locked>")),
        };
        d.finish()
    }
}

/// Future returned by [`Mutex::lock`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Lock<'a, T: ?Sized> {
    mutex: &'a Mutex<T>,
    stage: u8,
    waiter: MaybeUninit<Waiter>,
    _pin: PhantomPinned,
}

impl<T: ?Sized> fmt::Debug for Lock<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lock").finish_non_exhaustive()
    }
}

impl<'a, T: ?Sized> Future for Lock<'a, T> {
    type Output = MutexGuard<'a, T>;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; we never move `self.waiter` out of `this`.
        let this = unsafe { self.get_unchecked_mut() };
        let mutex = this.mutex;
        // SAFETY: `&raw mut this.waiter` points to a field of a valid reference, so it is non-null.
        let node = unsafe { NonNull::new_unchecked((&raw mut this.waiter).cast::<Waiter>()) };
        // SAFETY: `self` is pinned and `node` points to `self.waiter`, which stays pinned until drop.
        ready!(unsafe { poll_lock_common(&mutex.core, &mut this.stage, node, cx) });
        Poll::Ready(MutexGuard { lock: mutex })
    }
}

impl<T: ?Sized> Drop for Lock<'_, T> {
    #[inline]
    fn drop(&mut self) {
        if self.stage <= STAGE_DONE {
            return;
        }
        let node = NonNull::from(&self.waiter).cast::<Waiter>();
        // SAFETY: `self` was pinned whenever `stage` left `STAGE_INIT`.
        unsafe { drop_lock_common(&self.mutex.core, self.stage, node) };
    }
}

/// Future returned by [`Mutex::lock_owned`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct LockOwned<T: ?Sized> {
    mutex: Option<Arc<Mutex<T>>>,
    stage: u8,
    waiter: MaybeUninit<Waiter>,
    _pin: PhantomPinned,
}

impl<T: ?Sized> fmt::Debug for LockOwned<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LockOwned").finish_non_exhaustive()
    }
}

impl<T: ?Sized> Future for LockOwned<T> {
    type Output = OwnedMutexGuard<T>;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; we never move `self.waiter` out of `this`.
        let this = unsafe { self.get_unchecked_mut() };
        let mutex_ref = this
            .mutex
            .as_deref()
            .expect("LockOwned polled after completion");
        // SAFETY: `&raw mut this.waiter` points to a field of a valid reference, so it is non-null.
        let node = unsafe { NonNull::new_unchecked((&raw mut this.waiter).cast::<Waiter>()) };
        // SAFETY: `self` is pinned and `node` points to `self.waiter`, which stays pinned until drop.
        ready!(unsafe { poll_lock_common(&mutex_ref.core, &mut this.stage, node, cx) });
        // SAFETY: `this.mutex` was verified `Some` above and has not been modified since.
        let lock = unsafe { this.mutex.take().unwrap_unchecked() };
        Poll::Ready(OwnedMutexGuard { lock })
    }
}

impl<T: ?Sized> Drop for LockOwned<T> {
    #[inline]
    fn drop(&mut self) {
        if self.stage <= STAGE_DONE {
            return;
        }
        if let Some(mutex) = self.mutex.as_deref() {
            let node = NonNull::from(&self.waiter).cast::<Waiter>();
            // SAFETY: `self` was pinned whenever `stage` left `STAGE_INIT`.
            unsafe { drop_lock_common(&mutex.core, self.stage, node) };
        }
    }
}

/// RAII handle granting exclusive access to the data protected by a [`Mutex`].
#[must_use = "if unused the Mutex will immediately unlock"]
pub struct MutexGuard<'a, T: ?Sized> {
    lock: &'a Mutex<T>,
}

// SAFETY: Exclusive access to `T` is synchronized by `Mutex`.
unsafe impl<T: ?Sized + Send> Send for MutexGuard<'_, T> {}
// SAFETY: Shared references to `MutexGuard` only expose `&T`, which is safe across threads when `T: Sync`.
unsafe impl<T: ?Sized + Sync> Sync for MutexGuard<'_, T> {}

impl<'a, T: ?Sized> MutexGuard<'a, T> {
    /// Projects this guard to a sub-component of the locked data.
    #[inline]
    pub fn map<U, F>(mut this: Self, f: F) -> MappedMutexGuard<'a, U>
    where
        F: FnOnce(&mut T) -> &mut U,
        U: ?Sized,
    {
        let data = NonNull::from(f(&mut *this));
        let core = &this.lock.core;
        std::mem::forget(this);
        MappedMutexGuard {
            core,
            data,
            _marker: PhantomData,
        }
    }

    /// Fallibly projects this guard to a sub-component of the locked data,
    /// returning the original guard if `f` returns `None`.
    #[inline]
    pub fn try_map<U, F>(mut this: Self, f: F) -> Result<MappedMutexGuard<'a, U>, Self>
    where
        F: FnOnce(&mut T) -> Option<&mut U>,
        U: ?Sized,
    {
        let data = match f(&mut *this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        let core = &this.lock.core;
        std::mem::forget(this);
        Ok(MappedMutexGuard {
            core,
            data,
            _marker: PhantomData,
        })
    }

    /// Returns a reference to the original [`Mutex`].
    #[inline]
    pub fn mutex(this: &Self) -> &'a Mutex<T> {
        this.lock
    }
}

impl<T: ?Sized> Deref for MutexGuard<'_, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        // SAFETY: Holding `MutexGuard` guarantees exclusive access to `value`.
        unsafe { &*self.lock.value.get() }
    }
}

impl<T: ?Sized> DerefMut for MutexGuard<'_, T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: Holding `MutexGuard` guarantees exclusive access to `value`.
        unsafe { &mut *self.lock.value.get() }
    }
}

impl<T: ?Sized> Drop for MutexGuard<'_, T> {
    #[inline(always)]
    fn drop(&mut self) {
        self.lock.core.unlock();
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for MutexGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for MutexGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

/// Owned RAII handle granting exclusive access to an `Arc<Mutex<T>>`.
#[must_use = "if unused the Mutex will immediately unlock"]
pub struct OwnedMutexGuard<T: ?Sized> {
    lock: Arc<Mutex<T>>,
}

// SAFETY: Exclusive access to `T` is synchronized by `Mutex`.
unsafe impl<T: ?Sized + Send> Send for OwnedMutexGuard<T> {}
// SAFETY: Shared references to `OwnedMutexGuard` only expose `&T`, which is safe across threads when `T: Sync`.
unsafe impl<T: ?Sized + Sync> Sync for OwnedMutexGuard<T> {}

impl<T: ?Sized> OwnedMutexGuard<T> {
    /// Projects this owned guard to a sub-component of the locked data.
    #[inline]
    pub fn map<U, F>(mut this: Self, f: F) -> OwnedMappedMutexGuard<T, U>
    where
        F: FnOnce(&mut T) -> &mut U,
        U: ?Sized,
    {
        let data = NonNull::from(f(&mut *this));
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped, so moving `lock` out transfers
        // ownership cleanly without releasing the lock.
        let lock = unsafe { std::ptr::read(&this.lock) };
        OwnedMappedMutexGuard {
            lock,
            data,
            _marker: PhantomData,
        }
    }

    /// Fallibly projects this owned guard to a sub-component of the locked data.
    #[inline]
    pub fn try_map<U, F>(mut this: Self, f: F) -> Result<OwnedMappedMutexGuard<T, U>, Self>
    where
        F: FnOnce(&mut T) -> Option<&mut U>,
        U: ?Sized,
    {
        let data = match f(&mut *this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        Ok(OwnedMappedMutexGuard {
            lock,
            data,
            _marker: PhantomData,
        })
    }

    /// Returns a reference to the owning `Arc<Mutex<T>>`.
    #[inline]
    pub fn mutex(this: &Self) -> &Arc<Mutex<T>> {
        &this.lock
    }
}

impl<T: ?Sized> Deref for OwnedMutexGuard<T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        // SAFETY: Holding `OwnedMutexGuard` guarantees exclusive access to `value`.
        unsafe { &*self.lock.value.get() }
    }
}

impl<T: ?Sized> DerefMut for OwnedMutexGuard<T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: Holding `OwnedMutexGuard` guarantees exclusive access to `value`.
        unsafe { &mut *self.lock.value.get() }
    }
}

impl<T: ?Sized> Drop for OwnedMutexGuard<T> {
    #[inline(always)]
    fn drop(&mut self) {
        self.lock.core.unlock();
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for OwnedMutexGuard<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for OwnedMutexGuard<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

/// Mapped RAII handle returned by [`MutexGuard::map`] and
/// [`MutexGuard::try_map`].
#[must_use = "if unused the Mutex will immediately unlock"]
pub struct MappedMutexGuard<'a, T: ?Sized> {
    core: &'a MutexCore,
    data: NonNull<T>,
    _marker: PhantomData<&'a mut T>,
}

// SAFETY: Exclusive access to `data` is synchronized by `core`.
unsafe impl<T: ?Sized + Send> Send for MappedMutexGuard<'_, T> {}
// SAFETY: Shared references to `MappedMutexGuard` only expose `&T`, which is safe across threads when `T: Sync`.
unsafe impl<T: ?Sized + Sync> Sync for MappedMutexGuard<'_, T> {}

impl<'a, T: ?Sized> MappedMutexGuard<'a, T> {
    /// Projects this mapped guard to a narrower sub-component.
    #[inline]
    pub fn map<U, F>(mut this: Self, f: F) -> MappedMutexGuard<'a, U>
    where
        F: FnOnce(&mut T) -> &mut U,
        U: ?Sized,
    {
        let data = NonNull::from(f(&mut *this));
        let core = this.core;
        std::mem::forget(this);
        MappedMutexGuard {
            core,
            data,
            _marker: PhantomData,
        }
    }

    /// Fallibly projects this mapped guard to a narrower sub-component.
    #[inline]
    pub fn try_map<U, F>(mut this: Self, f: F) -> Result<MappedMutexGuard<'a, U>, Self>
    where
        F: FnOnce(&mut T) -> Option<&mut U>,
        U: ?Sized,
    {
        let data = match f(&mut *this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        let core = this.core;
        std::mem::forget(this);
        Ok(MappedMutexGuard {
            core,
            data,
            _marker: PhantomData,
        })
    }
}

impl<T: ?Sized> Deref for MappedMutexGuard<'_, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        // SAFETY: Holding `MappedMutexGuard` guarantees exclusive access to `data`.
        unsafe { self.data.as_ref() }
    }
}

impl<T: ?Sized> DerefMut for MappedMutexGuard<'_, T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: Holding `MappedMutexGuard` guarantees exclusive access to `data`.
        unsafe { self.data.as_mut() }
    }
}

impl<T: ?Sized> Drop for MappedMutexGuard<'_, T> {
    #[inline(always)]
    fn drop(&mut self) {
        self.core.unlock();
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for MappedMutexGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for MappedMutexGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

/// Owned mapped RAII handle returned by [`OwnedMutexGuard::map`] and
/// [`OwnedMutexGuard::try_map`].
#[must_use = "if unused the Mutex will immediately unlock"]
pub struct OwnedMappedMutexGuard<T: ?Sized, U: ?Sized = T> {
    lock: Arc<Mutex<T>>,
    data: NonNull<U>,
    _marker: PhantomData<*mut U>,
}

// SAFETY: Exclusive access to `data` is synchronized by `lock`, and `lock` keeps
// the backing `Mutex<T>` alive for the lifetime of the guard.
unsafe impl<T: ?Sized + Send, U: ?Sized + Send> Send for OwnedMappedMutexGuard<T, U> {}
// SAFETY: Shared references to `OwnedMappedMutexGuard` only expose `&U` and `&Arc<Mutex<T>>`,
// which are safe across threads when `T: Send + Sync` and `U: Sync`.
unsafe impl<T: ?Sized + Send + Sync, U: ?Sized + Sync> Sync for OwnedMappedMutexGuard<T, U> {}

impl<T: ?Sized, U: ?Sized> OwnedMappedMutexGuard<T, U> {
    /// Projects this owned mapped guard to a narrower sub-component.
    #[inline]
    pub fn map<S, F>(mut this: Self, f: F) -> OwnedMappedMutexGuard<T, S>
    where
        F: FnOnce(&mut U) -> &mut S,
        S: ?Sized,
    {
        let data = NonNull::from(f(&mut *this));
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        OwnedMappedMutexGuard {
            lock,
            data,
            _marker: PhantomData,
        }
    }

    /// Fallibly projects this owned mapped guard to a narrower sub-component.
    #[inline]
    pub fn try_map<S, F>(mut this: Self, f: F) -> Result<OwnedMappedMutexGuard<T, S>, Self>
    where
        F: FnOnce(&mut U) -> Option<&mut S>,
        S: ?Sized,
    {
        let data = match f(&mut *this) {
            Some(d) => NonNull::from(d),
            None => return Err(this),
        };
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        Ok(OwnedMappedMutexGuard {
            lock,
            data,
            _marker: PhantomData,
        })
    }

    /// Returns a reference to the owning `Arc<Mutex<T>>`.
    #[inline]
    pub fn mutex(this: &Self) -> &Arc<Mutex<T>> {
        &this.lock
    }
}

impl<T: ?Sized, U: ?Sized> Deref for OwnedMappedMutexGuard<T, U> {
    type Target = U;

    #[inline(always)]
    fn deref(&self) -> &U {
        // SAFETY: Holding `OwnedMappedMutexGuard` guarantees exclusive access to `data`.
        unsafe { self.data.as_ref() }
    }
}

impl<T: ?Sized, U: ?Sized> DerefMut for OwnedMappedMutexGuard<T, U> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut U {
        // SAFETY: Holding `OwnedMappedMutexGuard` guarantees exclusive access to `data`.
        unsafe { self.data.as_mut() }
    }
}

impl<T: ?Sized, U: ?Sized> Drop for OwnedMappedMutexGuard<T, U> {
    #[inline(always)]
    fn drop(&mut self) {
        self.lock.core.unlock();
    }
}

impl<T: ?Sized, U: ?Sized + fmt::Debug> fmt::Debug for OwnedMappedMutexGuard<T, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized, U: ?Sized + fmt::Display> fmt::Display for OwnedMappedMutexGuard<T, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom)))]
mod tests;
