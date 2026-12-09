//! Asynchronous reusable multi-task barrier.
//!
//! Drop-in replacement for `tokio::sync::Barrier` ([`Barrier`],
//! [`BarrierWaitResult`]):
//!
//! - Uses a compact 40-byte inline-waiter design with **zero heap
//!   allocations** (no embedded `watch` channel or per-wait `Receiver` clone).
//! - `Barrier::new(1)` resolves immediately on the fast path with zero lock or
//!   atomic operations.
//! - The leader task resets the generation under a 1-byte spinlock, drains all
//!   parked waiters in one pass, and wakes them outside the lock (direct single
//!   wake for `n == 2`, inline `WakeBatch` for `n > 2`).

use std::cell::UnsafeCell;
use std::fmt;
use std::future::Future;
use std::marker::PhantomPinned;
use std::mem::MaybeUninit;
use std::ops::{Deref, DerefMut};
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::ptr::NonNull;
use std::task::{Context, Poll, Waker, ready};

use crate::notify::{WakeBatch, waker_eq};
use crate::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use crate::sync::lock::RawWaitLock;

const STAGE_INIT: u8 = 0;
const STAGE_PARKED: u8 = 1;
const STAGE_DONE: u8 = 2;

struct Waiter {
    /// `0` while waiting for the generation to trip, `1` once released and unlinked.
    released: AtomicU8,
    has_waker: UnsafeCell<bool>,
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<Option<NonNull<Waiter>>>,
    next: UnsafeCell<Option<NonNull<Waiter>>>,
    _pin: PhantomPinned,
}

// SAFETY: `released` is atomic; `has_waker`, `waker`, `prev`, and `next` are
// mutated exclusively under `Barrier::lock`.
unsafe impl Send for Waiter {}
// SAFETY: `released` is atomic; non-atomic fields are synchronized by `Barrier::lock`.
unsafe impl Sync for Waiter {}

struct BarrierState {
    head: Option<NonNull<Waiter>>,
    tail: Option<NonNull<Waiter>>,
}

// SAFETY: Access to `BarrierState` and its linked nodes is synchronized by `Barrier::lock`.
unsafe impl Send for BarrierState {}

impl BarrierState {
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

    /// Push `node` onto the back of the waiter list.
    ///
    /// # Safety
    /// Caller holds `Barrier::lock` and `node` is pinned and unlinked.
    #[inline]
    unsafe fn push_back(&mut self, node: NonNull<Waiter>) {
        let p = node.as_ptr();
        // SAFETY: `node` is pinned and initialized per caller contract.
        let prev_cell = unsafe { (*p).prev.get() };
        // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `node.prev`.
        unsafe { *prev_cell = self.tail };
        // SAFETY: `node` is pinned and initialized per caller contract.
        let next_cell = unsafe { (*p).next.get() };
        // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `node.next`.
        unsafe { *next_cell = None };
        if let Some(tail) = self.tail {
            // SAFETY: `tail` is a live, linked node while `Barrier::lock` is held.
            let tail_next = unsafe { (*tail.as_ptr()).next.get() };
            // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `tail.next`.
            unsafe { *tail_next = Some(node) };
        } else {
            self.head = Some(node);
        }
        self.tail = Some(node);
    }

    /// Pop the front waiter from the list.
    ///
    /// # Safety
    /// Caller holds `Barrier::lock`.
    #[inline]
    unsafe fn pop_front(&mut self) -> Option<NonNull<Waiter>> {
        let head = self.head?;
        let p = head.as_ptr();
        // SAFETY: `head` is a live, linked node while `Barrier::lock` is held.
        let next_cell = unsafe { (*p).next.get() };
        // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `head.next`.
        let next = unsafe { (*next_cell).take() };
        // SAFETY: `head` is a live, linked node while `Barrier::lock` is held.
        let prev_cell = unsafe { (*p).prev.get() };
        // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `head.prev`.
        unsafe { *prev_cell = None };
        self.head = next;
        match next {
            Some(n) => {
                // SAFETY: `n` is a live, linked node while `Barrier::lock` is held.
                let n_prev = unsafe { (*n.as_ptr()).prev.get() };
                // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `n.prev`.
                unsafe { *n_prev = None };
            }
            None => self.tail = None,
        }
        Some(head)
    }

    /// Unlink `node` from anywhere in the list.
    ///
    /// # Safety
    /// Caller holds `Barrier::lock` and `node` is linked in `self`.
    #[inline]
    unsafe fn remove(&mut self, node: NonNull<Waiter>) {
        let p = node.as_ptr();
        // SAFETY: `node` is linked in `self` per caller contract.
        let prev_cell = unsafe { (*p).prev.get() };
        // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `node.prev`.
        let prev = unsafe { (*prev_cell).take() };
        // SAFETY: `node` is linked in `self` per caller contract.
        let next_cell = unsafe { (*p).next.get() };
        // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `node.next`.
        let next = unsafe { (*next_cell).take() };
        match prev {
            Some(pr) => {
                // SAFETY: `pr` is a live, linked node while `Barrier::lock` is held.
                let pr_next = unsafe { (*pr.as_ptr()).next.get() };
                // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `pr.next`.
                unsafe { *pr_next = next };
            }
            None => self.head = next,
        }
        match next {
            Some(nx) => {
                // SAFETY: `nx` is a live, linked node while `Barrier::lock` is held.
                let nx_prev = unsafe { (*nx.as_ptr()).prev.get() };
                // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `nx.prev`.
                unsafe { *nx_prev = prev };
            }
            None => self.tail = prev,
        }
    }
}

/// Extract the stored waker from a popped `node` and mark `released = 1` with
/// `Release` as the final access to `node`.
///
/// # Safety
/// Caller holds `Barrier::lock` and has already unlinked `node`.
#[inline]
unsafe fn release_waiter(node: NonNull<Waiter>) -> Option<Waker> {
    let p = node.as_ptr();
    // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
    let prev_cell = unsafe { (*p).prev.get() };
    // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `node.prev`.
    unsafe { *prev_cell = None };
    // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
    let next_cell = unsafe { (*p).next.get() };
    // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `node.next`.
    unsafe { *next_cell = None };
    // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
    let has_waker_cell = unsafe { (*p).has_waker.get() };
    // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `node.has_waker`.
    let has_waker = unsafe { *has_waker_cell };
    let w = if has_waker {
        // SAFETY: Caller holds `Barrier::lock`, granting exclusive access to `node.has_waker`.
        unsafe { *has_waker_cell = false };
        // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
        let waker_cell = unsafe { (*p).waker.get() };
        // SAFETY: `has_waker` was `true`, so `waker` is initialized and clearing `has_waker`
        // prevents duplicate reads or drops.
        Some(unsafe { waker_cell.cast::<Waker>().read() })
    } else {
        None
    };
    // SAFETY: `node` remains live until this final `Release` store publishes completion to its owner.
    unsafe { (*p).released.store(1, Ordering::Release) };
    w
}

/// Result returned by [`Barrier::wait`] indicating whether this task was
/// elected leader for the completed generation.
#[derive(Debug, Clone)]
pub struct BarrierWaitResult(bool);

impl BarrierWaitResult {
    /// Returns `true` for exactly one task per barrier generation.
    #[inline]
    pub fn is_leader(&self) -> bool {
        self.0
    }
}

/// Reusable asynchronous barrier enabling multiple tasks to synchronize the
/// beginning of some computation.
pub struct Barrier {
    n: usize,
    /// Current generation arrival count (mutated exclusively under `lock`,
    /// read relaxed outside `lock` as a hint to avoid cloning a waker on the
    /// leader task).
    arrived: AtomicUsize,
    lock: RawWaitLock,
    state: UnsafeCell<BarrierState>,
}

// SAFETY: `n` is immutable; `arrived` and `lock` are atomic; `state` is guarded by `lock`.
unsafe impl Send for Barrier {}
// SAFETY: `n` is immutable; `arrived` and `lock` are atomic; `state` is guarded by `lock`.
unsafe impl Sync for Barrier {}
impl UnwindSafe for Barrier {}
impl RefUnwindSafe for Barrier {}

impl fmt::Debug for Barrier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Barrier")
            .field("n", &self.n)
            .finish_non_exhaustive()
    }
}

struct StateGuard<'a>(&'a Barrier);

impl Deref for StateGuard<'_> {
    type Target = BarrierState;

    #[inline(always)]
    fn deref(&self) -> &BarrierState {
        // SAFETY: Holding `StateGuard` grants exclusive access to `state`.
        unsafe { &*self.0.state.get() }
    }
}

impl DerefMut for StateGuard<'_> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut BarrierState {
        // SAFETY: Holding `StateGuard` grants exclusive access to `state`.
        unsafe { &mut *self.0.state.get() }
    }
}

impl Drop for StateGuard<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        // SAFETY: `StateGuard` currently holds `lock`.
        unsafe { self.0.lock.unlock() };
    }
}

impl Barrier {
    crate::sync::const_fn! {
        /// Creates a new barrier that can block `n` tasks.
        ///
        /// A barrier created with `n == 0` behaves identically to `n == 1`.
        #[inline]
        pub const fn new(n: usize) -> Self {
            Self {
                n: if n == 0 { 1 } else { n },
                arrived: AtomicUsize::new(0),
                lock: RawWaitLock::new(),
                state: UnsafeCell::new(BarrierState::new()),
            }
        }
    }

    /// Waits until `n` tasks have reached this point.
    ///
    /// Exactly one task per generation receives a [`BarrierWaitResult`] for
    /// which [`BarrierWaitResult::is_leader`] returns `true`.
    #[inline]
    pub fn wait(&self) -> BarrierWait<'_> {
        BarrierWait {
            barrier: self,
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        }
    }

    #[inline(always)]
    fn lock_state(&self) -> StateGuard<'_> {
        self.lock.lock();
        StateGuard(self)
    }

    fn release_generation_locked(&self, mut st: StateGuard<'_>) {
        self.arrived.store(0, Ordering::Relaxed);
        // SAFETY: `st` holds `self.lock`.
        let Some(first) = (unsafe { st.pop_front() }) else {
            return;
        };
        // SAFETY: `st` holds `self.lock` and `first` was just unlinked from `st`.
        let first_waker = unsafe { release_waiter(first) };
        if st.is_empty() {
            drop(st);
            if let Some(w) = first_waker {
                w.wake();
            }
            return;
        }
        let mut batch = WakeBatch::new();
        if let Some(w) = first_waker {
            batch.push(w);
        }
        // SAFETY: `st` holds `self.lock`.
        while let Some(node) = unsafe { st.pop_front() } {
            // SAFETY: `st` holds `self.lock` and `node` was just unlinked from `st`.
            if let Some(w) = unsafe { release_waiter(node) } {
                batch.push(w);
            }
        }
        drop(st);
        batch.wake_all();
    }
}

/// Future returned by [`Barrier::wait`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct BarrierWait<'a> {
    barrier: &'a Barrier,
    stage: u8,
    waiter: MaybeUninit<Waiter>,
    _pin: PhantomPinned,
}

impl fmt::Debug for BarrierWait<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BarrierWait").finish_non_exhaustive()
    }
}

impl Future for BarrierWait<'_> {
    type Output = BarrierWaitResult;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; `waiter` is never moved out of `this`.
        let this = unsafe { self.get_unchecked_mut() };
        let barrier = this.barrier;
        let stage = &mut this.stage;
        if *stage == STAGE_PARKED {
            let waiter_ptr = (&raw mut this.waiter).cast::<Waiter>();
            // SAFETY: `this.waiter` is a live field of `self`, so its pointer is non-null.
            let node = unsafe { NonNull::new_unchecked(waiter_ptr) };
            let p = node.as_ptr();
            // SAFETY: `node` was initialized before entering `STAGE_PARKED` and stays alive while polled.
            if unsafe { (*p).released.load(Ordering::Acquire) } == 0 {
                // SAFETY: `node` was initialized before entering `STAGE_PARKED` and stays alive while polled.
                let waker_ptr = unsafe { (*p).waker.get() }.cast_const().cast::<Waker>();
                // SAFETY: While parked (`released == 0`), `waker` is initialized and
                // releasers only read a copy out under `Barrier::lock`.
                if unsafe { waker_eq(waker_ptr, cx.waker()) } {
                    return Poll::Pending;
                }
                // SAFETY: `node` is pinned, initialized, and currently in `STAGE_PARKED`.
                ready!(unsafe { poll_repoll_slow(barrier, node, cx) });
            }
            *stage = STAGE_DONE;
            // SAFETY: Both ready paths observed the final store to the unlinked waiter.
            unsafe { this.waiter.assume_init_drop() };
            return Poll::Ready(BarrierWaitResult(false));
        }

        // Fast path for single-party barriers (`n <= 1`).
        if barrier.n == 1 {
            let coop = ready!(crate::coop::poll_proceed(cx));
            *stage = STAGE_DONE;
            coop.made_progress();
            return Poll::Ready(BarrierWaitResult(true));
        }

        // Avoid cloning a waker if we look likely to be the leader, while
        // never executing user `Waker::clone`/`Drop` under `barrier.lock`.
        let mut precloned = if barrier.arrived.load(Ordering::Relaxed) + 1 < barrier.n {
            Some(cx.waker().clone())
        } else {
            None
        };

        loop {
            let mut st = barrier.lock_state();
            let next_arrived = barrier.arrived.load(Ordering::Relaxed) + 1;
            if next_arrived == barrier.n {
                let Poll::Ready(coop) = crate::coop::poll_proceed(cx) else {
                    drop(st);
                    drop(precloned);
                    return Poll::Pending;
                };
                barrier.release_generation_locked(st);
                drop(precloned);
                *stage = STAGE_DONE;
                coop.made_progress();
                return Poll::Ready(BarrierWaitResult(true));
            }
            let Some(waker) = precloned.take() else {
                drop(st);
                precloned = Some(cx.waker().clone());
                continue;
            };
            barrier.arrived.store(next_arrived, Ordering::Relaxed);
            this.waiter.write(Waiter {
                released: AtomicU8::new(0),
                has_waker: UnsafeCell::new(true),
                waker: UnsafeCell::new(MaybeUninit::new(waker)),
                prev: UnsafeCell::new(None),
                next: UnsafeCell::new(None),
                _pin: PhantomPinned,
            });
            let waiter_ptr = (&raw mut this.waiter).cast::<Waiter>();
            // SAFETY: `this.waiter` is a live field of `self`, so its pointer is non-null.
            let node = unsafe { NonNull::new_unchecked(waiter_ptr) };
            // SAFETY: `st` holds `barrier.lock` and `node` is pinned, initialized, and unlinked.
            unsafe { st.push_back(node) };
            *stage = STAGE_PARKED;
            return Poll::Pending;
        }
    }
}

#[cold]
#[inline(never)]
unsafe fn poll_repoll_slow(
    barrier: &Barrier,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    let p = node.as_ptr();
    let cloned = cx.waker().clone();
    let guard = barrier.lock_state();
    // SAFETY: Holding `Barrier::lock` synchronizes with `release_generation_locked` and `node` is live.
    if unsafe { (*p).released.load(Ordering::Relaxed) } != 0 {
        drop(guard);
        drop(cloned);
        return Poll::Ready(());
    }
    // SAFETY: `node` is still parked under `Barrier::lock` and alive while polled.
    let waker_cell = unsafe { (*p).waker.get() };
    // SAFETY: Holding `Barrier::lock` grants exclusive access to the initialized `waker`.
    let old = unsafe { waker_cell.cast::<Waker>().read() };
    // SAFETY: Holding `Barrier::lock` grants exclusive write access to `node.waker`.
    unsafe { waker_cell.write(MaybeUninit::new(cloned)) };
    drop(guard);
    drop(old);
    Poll::Pending
}

impl BarrierWait<'_> {
    /// Withdraw an arrival unless the generation already released it.
    ///
    /// # Safety
    /// `self` is pinned and its waiter is initialized.
    #[inline]
    unsafe fn withdraw(&self) -> Option<Waker> {
        let node = NonNull::from(&self.waiter).cast::<Waiter>();
        let p = node.as_ptr();
        // SAFETY: `self.waiter` was initialized before entering `STAGE_PARKED`.
        if unsafe { (*p).released.load(Ordering::Acquire) } != 0 {
            return None;
        }
        let mut st = self.barrier.lock_state();
        // SAFETY: `self.waiter` is initialized and `st` synchronizes with release.
        if unsafe { (*p).released.load(Ordering::Relaxed) } != 0 {
            return None;
        }
        // SAFETY: `st` holds `self.barrier.lock` and `node` is still linked while `released == 0`.
        unsafe { st.remove(node) };
        let cur = self.barrier.arrived.load(Ordering::Relaxed);
        self.barrier.arrived.store(cur - 1, Ordering::Relaxed);
        // SAFETY: `self.waiter` is initialized and owned by `self`.
        let has_waker_cell = unsafe { (*p).has_waker.get() };
        // SAFETY: `st` holds `self.barrier.lock`, granting exclusive access to `has_waker`.
        if !unsafe { *has_waker_cell } {
            return None;
        }
        // SAFETY: `st` holds `self.barrier.lock`, granting exclusive access to `has_waker`.
        unsafe { *has_waker_cell = false };
        // SAFETY: `self.waiter` is initialized and owned by `self`.
        let waker_cell = unsafe { (*p).waker.get() };
        // SAFETY: `has_waker` was set; the waker is initialized and exclusively owned here.
        Some(unsafe { waker_cell.cast::<Waker>().read() })
    }
}

impl Drop for BarrierWait<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.stage != STAGE_PARKED {
            return;
        }
        // SAFETY: The parked waiter is pinned and initialized.
        let waker = unsafe { self.withdraw() };
        // SAFETY: The waiter is now unlinked and inaccessible to other threads.
        unsafe { self.waiter.assume_init_drop() };
        drop(waker);
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom)))]
mod tests;
