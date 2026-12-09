//! Asynchronous fair counting semaphore.
//!
//! Drop-in replacement for `tokio::sync::Semaphore` ([`Semaphore`],
//! [`SemaphorePermit`], [`OwnedSemaphorePermit`], [`AcquireError`],
//! [`TryAcquireError`]):
//!
//! - Packs `CLOSED` (bit `0`), `HAS_WAITERS` (bit `1`), and a signed permit
//!   count (bits `2..`) into a single `AtomicIsize`, so uncontended
//!   `try_acquire` / `acquire` uses a single lock-free `fetch_sub` and
//!   **uncontended `release` / `add_permits` / permit `Drop` uses a single
//!   lock-free `fetch_add`** — zero CAS retry loops and zero waitlist lock
//!   acquisitions even under multi-core contention.
//! - Uses a compact `WaitMutex` FIFO intrusive waiter list
//!   (const-constructible, zero heap allocations), single-waiter direct wakes
//!   without touching the stack `WakeBatch`, zero-lock same-waker re-polls,
//!   and ready-path cooperative scheduling before consuming permits.

use std::cell::UnsafeCell;
use std::fmt;
use std::future::Future;
use std::marker::PhantomPinned;
use std::mem::MaybeUninit;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};

use crate::notify::{WakeBatch, waker_eq};
use crate::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};
use crate::sync::lock::{WaitMutex, WaitMutexGuard};

const CLOSED: isize = 1 << 0;
const HAS_WAITERS: isize = 1 << 1;
const PERMIT_SHIFT: u32 = 2;

/// Maximum `n` eligible for optimistic signed `fetch_sub` without risk of
/// wrapping `isize::MIN` under concurrent callers.
const FAST_SUB_LIMIT: usize = (isize::MAX as usize) >> (PERMIT_SHIFT + 2);

/// Sentinel stored in `Waiter::needed` once the semaphore closes.
const WAIT_CLOSED: usize = usize::MAX;

const STAGE_INIT: u8 = 0;
const STAGE_PARKED: u8 = 1;
const STAGE_GRANTED: u8 = 2;
const STAGE_DONE: u8 = 3;

/// Error returned from [`Semaphore::try_acquire`] and
/// [`Semaphore::try_acquire_many`].
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum TryAcquireError {
    /// The semaphore has been closed and cannot issue new permits.
    Closed,
    /// The semaphore does not currently have enough available permits.
    NoPermits,
}

impl fmt::Display for TryAcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TryAcquireError::Closed => write!(f, "semaphore closed"),
            TryAcquireError::NoPermits => write!(f, "no permits available"),
        }
    }
}

impl std::error::Error for TryAcquireError {}

/// Error returned from [`Semaphore::acquire`] and
/// [`Semaphore::acquire_many`] when the semaphore has been closed.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct AcquireError(());

impl fmt::Display for AcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "semaphore closed")
    }
}

impl std::error::Error for AcquireError {}

struct Waiter {
    /// Remaining permits still needed (`0` = fully granted & unlinked;
    /// `WAIT_CLOSED` = closed & unlinked; `> 0` = queued in `WaitQueue`).
    needed: AtomicUsize,
    has_waker: UnsafeCell<bool>,
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<Option<NonNull<Waiter>>>,
    next: UnsafeCell<Option<NonNull<Waiter>>>,
    _pin: PhantomPinned,
}

// SAFETY: `needed` is atomic; `has_waker`, `waker`, `prev`, and `next` are
// mutated exclusively under `Semaphore::waiters` (and `Waker: Send`).
unsafe impl Send for Waiter {}
// SAFETY: `needed` is atomic; non-atomic fields are synchronized by `Semaphore::waiters`.
unsafe impl Sync for Waiter {}

struct WaitQueue {
    head: Option<NonNull<Waiter>>,
    tail: Option<NonNull<Waiter>>,
}

// SAFETY: Access to `WaitQueue` and its linked nodes is synchronized by `SpinLock`.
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

    /// Push `node` onto the back of the FIFO queue.
    ///
    /// # Safety
    /// Caller holds `Semaphore::waiters` and `node` is pinned and unlinked.
    #[inline]
    unsafe fn push_back(&mut self, node: NonNull<Waiter>) {
        let p = node.as_ptr();
        // SAFETY: `node` is pinned and initialized per caller contract.
        let prev_cell = unsafe { (*p).prev.get() };
        // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `node.prev`.
        unsafe { *prev_cell = self.tail };
        // SAFETY: `node` is pinned and initialized per caller contract.
        let next_cell = unsafe { (*p).next.get() };
        // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `node.next`.
        unsafe { *next_cell = None };
        if let Some(tail) = self.tail {
            // SAFETY: `tail` is a live, linked node while `Semaphore::waiters` is held.
            let tail_next = unsafe { (*tail.as_ptr()).next.get() };
            // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `tail.next`.
            unsafe { *tail_next = Some(node) };
        } else {
            self.head = Some(node);
        }
        self.tail = Some(node);
    }

    /// Pop the front waiter from the FIFO queue.
    ///
    /// # Safety
    /// Caller holds `Semaphore::waiters`.
    #[inline]
    unsafe fn pop_front(&mut self) -> Option<NonNull<Waiter>> {
        let head = self.head?;
        let p = head.as_ptr();
        // SAFETY: `head` is a live, linked node while `Semaphore::waiters` is held.
        let next_cell = unsafe { (*p).next.get() };
        // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `head.next`.
        let next = unsafe { (*next_cell).take() };
        // SAFETY: `head` is a live, linked node while `Semaphore::waiters` is held.
        let prev_cell = unsafe { (*p).prev.get() };
        // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `head.prev`.
        unsafe { *prev_cell = None };
        self.head = next;
        match next {
            Some(n) => {
                // SAFETY: `n` is a live, linked node while `Semaphore::waiters` is held.
                let n_prev = unsafe { (*n.as_ptr()).prev.get() };
                // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `n.prev`.
                unsafe { *n_prev = None };
            }
            None => self.tail = None,
        }
        Some(head)
    }

    /// Unlink `node` from anywhere in the queue.
    ///
    /// # Safety
    /// Caller holds `Semaphore::waiters` and `node` is linked in `self`.
    #[inline]
    unsafe fn remove(&mut self, node: NonNull<Waiter>) {
        let p = node.as_ptr();
        // SAFETY: `node` is linked in `self` per caller contract.
        let prev_cell = unsafe { (*p).prev.get() };
        // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `node.prev`.
        let prev = unsafe { (*prev_cell).take() };
        // SAFETY: `node` is linked in `self` per caller contract.
        let next_cell = unsafe { (*p).next.get() };
        // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `node.next`.
        let next = unsafe { (*next_cell).take() };
        match prev {
            Some(pr) => {
                // SAFETY: `pr` is a live, linked node while `Semaphore::waiters` is held.
                let pr_next = unsafe { (*pr.as_ptr()).next.get() };
                // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `pr.next`.
                unsafe { *pr_next = next };
            }
            None => self.head = next,
        }
        match next {
            Some(nx) => {
                // SAFETY: `nx` is a live, linked node while `Semaphore::waiters` is held.
                let nx_prev = unsafe { (*nx.as_ptr()).prev.get() };
                // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `nx.prev`.
                unsafe { *nx_prev = prev };
            }
            None => self.tail = prev,
        }
    }
}

/// Asynchronous fair counting semaphore.
pub struct Semaphore {
    /// Bit `0` = `CLOSED`, bit `1` = `HAS_WAITERS`, bits `2..` = signed permit count.
    state: AtomicIsize,
    /// FIFO queue of waiting acquisitions.
    waiters: WaitMutex<WaitQueue>,
}

impl UnwindSafe for Semaphore {}
impl RefUnwindSafe for Semaphore {}

impl fmt::Debug for Semaphore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Semaphore")
            .field("permits", &self.available_permits())
            .finish()
    }
}

impl Semaphore {
    /// Maximum number of permits a semaphore may hold (`usize::MAX >> 3`).
    pub const MAX_PERMITS: usize = usize::MAX >> 3;

    crate::sync::const_fn! {
        /// Creates a new semaphore with `permits` initial permits.
        ///
        /// # Panics
        ///
        /// Panics if `permits > Semaphore::MAX_PERMITS`.
        #[inline]
        pub const fn new(permits: usize) -> Self {
            assert!(
                permits <= Self::MAX_PERMITS,
                "a semaphore may not have more than MAX_PERMITS permits"
            );
            Self::const_new(permits)
        }
    }

    crate::sync::const_fn! {
        /// Creates a new semaphore with `permits` initial permits in a `const`
        /// context.
        ///
        /// # Panics
        ///
        /// Panics if `permits > Semaphore::MAX_PERMITS`.
        #[inline]
        pub const fn const_new(permits: usize) -> Self {
            assert!(permits <= Self::MAX_PERMITS);
            Self {
                state: AtomicIsize::new((permits as isize) << PERMIT_SHIFT),
                waiters: WaitMutex::new(WaitQueue::new()),
            }
        }
    }

    /// Returns the current number of available permits.
    #[inline]
    pub fn available_permits(&self) -> usize {
        (self.state.load(Ordering::Acquire) >> PERMIT_SHIFT).max(0) as usize
    }

    /// Adds `n` permits to the semaphore, waking queued waiters in FIFO order.
    ///
    /// # Panics
    ///
    /// Panics if adding `n` permits exceeds `Semaphore::MAX_PERMITS`.
    #[inline]
    pub fn add_permits(&self, n: usize) {
        if n == 0 {
            return;
        }
        assert!(
            n <= Self::MAX_PERMITS,
            "number of added permits ({n}) would overflow MAX_PERMITS ({})",
            Self::MAX_PERMITS
        );
        self.release(n);
    }

    /// Permanently removes up to `n` currently available permits, returning the
    /// number actually removed.
    #[inline]
    pub fn forget_permits(&self, n: usize) -> usize {
        if n == 0 {
            return 0;
        }
        let mut cur = self.state.load(Ordering::Acquire);
        loop {
            if (cur & HAS_WAITERS) != 0 {
                return 0;
            }
            let avail = cur >> PERMIT_SHIFT;
            if avail <= 0 {
                return 0;
            }
            let take = (avail as usize).min(n);
            let next = cur - ((take as isize) << PERMIT_SHIFT);
            match self
                .state
                .compare_exchange_weak(cur, next, Ordering::Acquire, Ordering::Acquire)
            {
                Ok(_) => return take,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Closes the semaphore, preventing further acquisitions and waking all
    /// currently waiting tasks.
    pub fn close(&self) {
        let mut q = self.waiters.lock();
        let mut cur = self.state.load(Ordering::Relaxed);
        loop {
            let next = (cur | CLOSED) & !HAS_WAITERS;
            match self
                .state
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        // SAFETY: We hold `self.waiters`.
        let Some(first) = (unsafe { q.pop_front() }) else {
            return;
        };
        // SAFETY: We hold `self.waiters` and never access a node after storing
        // `WAIT_CLOSED` with `Release`.
        let first_waker = unsafe { finish_waiter(first, WAIT_CLOSED) };
        if q.is_empty() {
            drop(q);
            if let Some(w) = first_waker {
                w.wake();
            }
            return;
        }
        let mut batch = WakeBatch::new();
        if let Some(w) = first_waker {
            batch.push(w);
        }
        // SAFETY: We hold `self.waiters`.
        while let Some(node) = unsafe { q.pop_front() } {
            // SAFETY: We hold `self.waiters` and `node` was just unlinked from `q`.
            if let Some(w) = unsafe { finish_waiter(node, WAIT_CLOSED) } {
                batch.push(w);
            }
        }
        drop(q);
        batch.wake_all();
    }

    /// Returns `true` if the semaphore has been closed.
    #[inline]
    pub fn is_closed(&self) -> bool {
        (self.state.load(Ordering::Acquire) & CLOSED) != 0
    }

    /// Attempts to acquire one permit without waiting.
    #[inline]
    pub fn try_acquire(&self) -> Result<SemaphorePermit<'_>, TryAcquireError> {
        self.try_acquire_raw(1)?;
        Ok(SemaphorePermit {
            sem: self,
            permits: 1,
        })
    }

    /// Attempts to acquire `n` permits without waiting.
    #[inline]
    pub fn try_acquire_many(&self, n: u32) -> Result<SemaphorePermit<'_>, TryAcquireError> {
        let n = n as usize;
        self.try_acquire_raw(n)?;
        Ok(SemaphorePermit {
            sem: self,
            permits: n,
        })
    }

    /// Attempts to acquire one owned permit without waiting.
    #[inline]
    pub fn try_acquire_owned(self: Arc<Self>) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        self.try_acquire_raw(1)?;
        Ok(OwnedSemaphorePermit {
            sem: self,
            permits: 1,
        })
    }

    /// Attempts to acquire `n` owned permits without waiting.
    #[inline]
    pub fn try_acquire_many_owned(
        self: Arc<Self>,
        n: u32,
    ) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        let n = n as usize;
        self.try_acquire_raw(n)?;
        Ok(OwnedSemaphorePermit {
            sem: self,
            permits: n,
        })
    }

    /// Acquires one permit from the semaphore, waiting fairly if none are
    /// available. Cancel safe.
    #[inline]
    pub fn acquire(&self) -> Acquire<'_> {
        Acquire {
            sem: self,
            num_permits: 1,
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        }
    }

    /// Acquires `n` permits from the semaphore, waiting fairly until all `n`
    /// are available. Cancel safe.
    #[inline]
    pub fn acquire_many(&self, n: u32) -> Acquire<'_> {
        let n = n as usize;
        assert!(
            n <= Self::MAX_PERMITS,
            "a semaphore may not have more than MAX_PERMITS permits ({})",
            Self::MAX_PERMITS
        );
        Acquire {
            sem: self,
            num_permits: n,
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        }
    }

    /// Acquires one owned permit from the semaphore. Cancel safe.
    #[inline]
    pub fn acquire_owned(self: Arc<Self>) -> AcquireOwned {
        AcquireOwned {
            sem: Some(self),
            num_permits: 1,
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        }
    }

    /// Acquires `n` owned permits from the semaphore. Cancel safe.
    #[inline]
    pub fn acquire_many_owned(self: Arc<Self>, n: u32) -> AcquireOwned {
        let n = n as usize;
        assert!(
            n <= Self::MAX_PERMITS,
            "a semaphore may not have more than MAX_PERMITS permits ({})",
            Self::MAX_PERMITS
        );
        AcquireOwned {
            sem: Some(self),
            num_permits: n,
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        }
    }

    #[inline(always)]
    fn try_acquire_raw(&self, n: usize) -> Result<(), TryAcquireError> {
        if n == 0 {
            return if (self.state.load(Ordering::Acquire) & CLOSED) != 0 {
                Err(TryAcquireError::Closed)
            } else {
                Ok(())
            };
        }
        if n <= FAST_SUB_LIMIT {
            let need = (n as isize) << PERMIT_SHIFT;
            let prev = self.state.fetch_sub(need, Ordering::Acquire);
            if (prev & (CLOSED | HAS_WAITERS)) == 0 && (prev >> PERMIT_SHIFT) >= n as isize {
                return Ok(());
            }
            return self.try_acquire_rollback(n, prev);
        }
        self.try_acquire_large(n)
    }

    #[cold]
    #[inline(never)]
    fn try_acquire_rollback(&self, n: usize, prev: isize) -> Result<(), TryAcquireError> {
        let after = self
            .state
            .fetch_add((n as isize) << PERMIT_SHIFT, Ordering::Release);
        if (after & HAS_WAITERS) != 0 {
            self.release_slow_from_state();
        }
        if (prev & CLOSED) != 0 {
            Err(TryAcquireError::Closed)
        } else {
            Err(TryAcquireError::NoPermits)
        }
    }

    #[cold]
    #[inline(never)]
    fn try_acquire_large(&self, n: usize) -> Result<(), TryAcquireError> {
        assert!(
            n <= Self::MAX_PERMITS,
            "a semaphore may not have more than MAX_PERMITS permits ({})",
            Self::MAX_PERMITS
        );
        let need = (n as isize) << PERMIT_SHIFT;
        let mut cur = self.state.load(Ordering::Acquire);
        loop {
            if (cur & CLOSED) != 0 {
                return Err(TryAcquireError::Closed);
            }
            if (cur & HAS_WAITERS) != 0 || (cur >> PERMIT_SHIFT) < n as isize {
                return Err(TryAcquireError::NoPermits);
            }
            let next = cur - need;
            match self
                .state
                .compare_exchange_weak(cur, next, Ordering::Acquire, Ordering::Acquire)
            {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    #[inline(always)]
    fn release(&self, added: usize) {
        debug_assert!(added > 0);
        if (self.state.load(Ordering::Relaxed) & HAS_WAITERS) != 0 {
            self.release_slow(added);
            return;
        }
        let add_shifted = (added as isize) << PERMIT_SHIFT;
        let prev = self.state.fetch_add(add_shifted, Ordering::Release);
        if (prev >> PERMIT_SHIFT) > (Self::MAX_PERMITS - added) as isize {
            self.state.fetch_sub(add_shifted, Ordering::Relaxed);
            panic!(
                "number of added permits ({added}) would overflow MAX_PERMITS ({})",
                Self::MAX_PERMITS
            );
        }
        if (prev & HAS_WAITERS) != 0 {
            self.release_slow_from_state();
        }
    }

    #[cold]
    #[inline(never)]
    fn release_slow(&self, added: usize) {
        let q = self.waiters.lock();
        self.release_locked(q, added);
    }

    #[cold]
    #[inline(never)]
    fn release_slow_from_state(&self) {
        let mut q = self.waiters.lock();
        if q.is_empty() {
            return;
        }
        let mut single_waker: Option<Waker> = None;
        let mut batch: Option<WakeBatch> = None;

        loop {
            let cur = self.state.load(Ordering::Acquire);
            let avail = cur >> PERMIT_SHIFT;
            if avail <= 0 {
                break;
            }
            let avail = avail as usize;
            let mut rem = avail;
            while rem > 0 {
                let Some(head) = q.head else {
                    break;
                };
                // SAFETY: We hold `self.waiters`; `head` is live and linked.
                let needed = unsafe { (*head.as_ptr()).needed.load(Ordering::Relaxed) };
                if rem < needed {
                    // SAFETY: We hold `self.waiters`; `head` is live and linked.
                    unsafe {
                        (*head.as_ptr())
                            .needed
                            .store(needed - rem, Ordering::Relaxed)
                    };
                    rem = 0;
                    break;
                }
                rem -= needed;
                // SAFETY: We hold `self.waiters`.
                let popped = unsafe { q.pop_front() };
                // SAFETY: `q.head` was checked `Some` above while holding `self.waiters`.
                let node = unsafe { popped.unwrap_unchecked() };
                // SAFETY: `node` was popped under `self.waiters`; `finish_waiter`
                // marks `needed = 0` (`Release`) as the final access to `node`.
                if let Some(w) = unsafe { finish_waiter(node, 0) } {
                    if let Some(b) = batch.as_mut() {
                        b.push(w);
                    } else if let Some(first) = single_waker.take() {
                        let mut b = WakeBatch::new();
                        b.push(first);
                        b.push(w);
                        batch = Some(b);
                    } else {
                        single_waker = Some(w);
                    }
                }
            }

            let used = avail - rem;
            let used_shifted = (used as isize) << PERMIT_SHIFT;
            if q.is_empty() {
                // Subtract `used` permits and clear `HAS_WAITERS` in one CAS.
                let mut s = cur;
                loop {
                    let next = (s & !HAS_WAITERS).wrapping_sub(used_shifted);
                    match self.state.compare_exchange_weak(
                        s,
                        next,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => break,
                        Err(actual) => s = actual,
                    }
                }
                break;
            }
            let prev = self.state.fetch_sub(used_shifted, Ordering::Relaxed);
            if ((prev >> PERMIT_SHIFT) - (used as isize)) <= 0 {
                break;
            }
        }

        drop(q);
        if let Some(b) = batch {
            b.wake_all();
        } else if let Some(w) = single_waker {
            w.wake();
        }
    }

    fn release_locked(&self, mut q: WaitMutexGuard<'_, WaitQueue>, mut rem: usize) {
        let mut single_waker: Option<Waker> = None;
        let mut batch: Option<WakeBatch> = None;

        while rem > 0 {
            let Some(head) = q.head else {
                break;
            };
            // SAFETY: We hold `self.waiters`; `head` is live and linked.
            let needed = unsafe { (*head.as_ptr()).needed.load(Ordering::Relaxed) };
            if rem < needed {
                // Partially assign `rem` permits to the front waiter to preserve
                // strict FIFO fairness for multi-permit acquisitions.
                // SAFETY: We hold `self.waiters`; `head` is live and linked.
                unsafe {
                    (*head.as_ptr())
                        .needed
                        .store(needed - rem, Ordering::Relaxed)
                };
                rem = 0;
                break;
            }
            rem -= needed;
            // SAFETY: We hold `self.waiters`.
            let popped = unsafe { q.pop_front() };
            // SAFETY: `q.head` was checked `Some` above while holding `self.waiters`.
            let node = unsafe { popped.unwrap_unchecked() };
            // SAFETY: `node` was popped under `self.waiters`; `finish_waiter`
            // marks `needed = 0` (`Release`) as the final access to `node`.
            if let Some(w) = unsafe { finish_waiter(node, 0) } {
                if let Some(b) = batch.as_mut() {
                    b.push(w);
                } else if let Some(first) = single_waker.take() {
                    let mut b = WakeBatch::new();
                    b.push(first);
                    b.push(w);
                    batch = Some(b);
                } else {
                    single_waker = Some(w);
                }
            }
        }

        if q.is_empty() {
            // Clear `HAS_WAITERS` and deposit any remaining permits into `state`
            // atomically while still holding `self.waiters`.
            let rem_shifted = (rem as isize) << PERMIT_SHIFT;
            let mut cur = self.state.load(Ordering::Relaxed);
            loop {
                let avail = cur >> PERMIT_SHIFT;
                assert!(
                    avail <= (Self::MAX_PERMITS - rem) as isize,
                    "number of added permits ({rem}) would overflow MAX_PERMITS ({})",
                    Self::MAX_PERMITS
                );
                let next = (cur & !HAS_WAITERS).wrapping_add(rem_shifted);
                match self.state.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }

        drop(q);
        if let Some(b) = batch {
            b.wake_all();
        } else if let Some(w) = single_waker {
            w.wake();
        }
    }
}

/// Extract the waker (if any) from a popped `node` and publish `final_state`
/// (`0` or `WAIT_CLOSED`) with `Release` as the very last access to `node`.
///
/// # Safety
/// Caller holds `Semaphore::waiters` and has already unlinked `node`.
#[inline]
unsafe fn finish_waiter(node: NonNull<Waiter>, final_state: usize) -> Option<Waker> {
    let p = node.as_ptr();
    // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
    let prev_cell = unsafe { (*p).prev.get() };
    // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `node.prev`.
    unsafe { *prev_cell = None };
    // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
    let next_cell = unsafe { (*p).next.get() };
    // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `node.next`.
    unsafe { *next_cell = None };
    // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
    let has_waker_cell = unsafe { (*p).has_waker.get() };
    // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `node.has_waker`.
    let has_waker = unsafe { *has_waker_cell };
    let w = if has_waker {
        // SAFETY: Caller holds `Semaphore::waiters`, granting exclusive access to `node.has_waker`.
        unsafe { *has_waker_cell = false };
        // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
        let waker_cell = unsafe { (*p).waker.get() };
        // SAFETY: `has_waker` was `true`, so `waker` is initialized and clearing `has_waker`
        // prevents duplicate reads or drops.
        Some(unsafe { waker_cell.cast::<Waker>().read() })
    } else {
        None
    };
    // SAFETY: `node` remains live until this final `Release` store publishes `final_state` to its owner.
    unsafe { (*p).needed.store(final_state, Ordering::Release) };
    w
}

#[inline(always)]
unsafe fn poll_acquire_common(
    sem: &Semaphore,
    num_permits: usize,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<Result<(), AcquireError>> {
    if *stage == STAGE_INIT {
        let s = sem.state.load(Ordering::Relaxed);
        if (s & CLOSED) != 0 {
            *stage = STAGE_DONE;
            return Poll::Ready(Err(AcquireError(())));
        }
        if num_permits == 0
            || ((s & HAS_WAITERS) == 0 && (s >> PERMIT_SHIFT) >= num_permits as isize)
        {
            let coop = ready!(crate::coop::poll_proceed(cx));
            match sem.try_acquire_raw(num_permits) {
                Ok(()) => {
                    coop.made_progress();
                    *stage = STAGE_DONE;
                    return Poll::Ready(Ok(()));
                }
                Err(TryAcquireError::Closed) => {
                    *stage = STAGE_DONE;
                    return Poll::Ready(Err(AcquireError(())));
                }
                Err(TryAcquireError::NoPermits) => {}
            }
        }
        // SAFETY: Caller guarantees `node` is pinned and owned for the duration of polling.
        return unsafe { poll_acquire_slow(sem, num_permits, stage, node, cx) };
    }

    if *stage == STAGE_GRANTED {
        let coop = ready!(crate::coop::poll_proceed(cx));
        coop.made_progress();
        *stage = STAGE_DONE;
        return Poll::Ready(Ok(()));
    }

    // `STAGE_PARKED`
    let p = node.as_ptr();
    // SAFETY: `node` is pinned and alive while polled.
    let rem = unsafe { (*p).needed.load(Ordering::Acquire) };
    if rem == 0 {
        *stage = STAGE_GRANTED;
        let coop = ready!(crate::coop::poll_proceed(cx));
        coop.made_progress();
        *stage = STAGE_DONE;
        return Poll::Ready(Ok(()));
    }
    if rem == WAIT_CLOSED {
        *stage = STAGE_DONE;
        return Poll::Ready(Err(AcquireError(())));
    }
    // Zero-lock same-waker re-poll.
    // SAFETY: `node` is pinned and alive while polled.
    let waker_ptr = unsafe { (*p).waker.get() }.cast_const().cast::<Waker>();
    // SAFETY: While parked (`0 < rem < WAIT_CLOSED`), `waker` is initialized
    // and releasers only perform read-only `ptr::read` under `waiters`.
    if unsafe { waker_eq(waker_ptr, cx.waker()) } {
        return Poll::Pending;
    }
    // SAFETY: Caller guarantees `node` is pinned and owned for the duration of polling.
    unsafe { poll_acquire_slow(sem, num_permits, stage, node, cx) }
}

#[cold]
#[inline(never)]
unsafe fn poll_acquire_slow(
    sem: &Semaphore,
    num_permits: usize,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<Result<(), AcquireError>> {
    let p = node.as_ptr();
    if *stage == STAGE_PARKED {
        // Waker replacement while parked; clone/drop outside `waiters` lock.
        let cloned = cx.waker().clone();
        let guard = sem.waiters.lock();
        // SAFETY: Holding `sem.waiters` synchronizes with `release_locked`/`close`.
        let rem = unsafe { (*p).needed.load(Ordering::Relaxed) };
        if rem == 0 {
            drop(guard);
            drop(cloned);
            *stage = STAGE_GRANTED;
            let coop = ready!(crate::coop::poll_proceed(cx));
            coop.made_progress();
            *stage = STAGE_DONE;
            return Poll::Ready(Ok(()));
        }
        if rem == WAIT_CLOSED {
            drop(guard);
            drop(cloned);
            *stage = STAGE_DONE;
            return Poll::Ready(Err(AcquireError(())));
        }
        // SAFETY: `node` is still parked under `sem.waiters` and alive while polled.
        let waker_cell = unsafe { (*p).waker.get() };
        // SAFETY: Holding `sem.waiters` grants exclusive access to the initialized `waker`.
        let old = unsafe { waker_cell.cast::<Waker>().read() };
        // SAFETY: Holding `sem.waiters` grants exclusive write access to `node.waker`.
        unsafe { waker_cell.write(MaybeUninit::new(cloned)) };
        drop(guard);
        drop(old);
        return Poll::Pending;
    }

    // Park from `STAGE_INIT`: clone waker outside lock.
    let cloned = cx.waker().clone();
    let mut q = sem.waiters.lock();

    let mut remaining = num_permits;
    if q.is_empty() {
        // Establish modification order with lock-free `release()` via `HAS_WAITERS`.
        let prev = sem.state.fetch_or(HAS_WAITERS, Ordering::AcqRel);
        if (prev & CLOSED) != 0 {
            sem.state.fetch_and(!HAS_WAITERS, Ordering::Release);
            drop(q);
            drop(cloned);
            *stage = STAGE_DONE;
            return Poll::Ready(Err(AcquireError(())));
        }

        if (prev >> PERMIT_SHIFT) > 0 {
            // Absorb any available permits from `state` so no smaller waiter can
            // jump ahead of a multi-permit waiter (strict FIFO fairness).
            let mut cur = prev | HAS_WAITERS;
            loop {
                if (cur & CLOSED) != 0 {
                    sem.state.fetch_and(!HAS_WAITERS, Ordering::Release);
                    drop(q);
                    drop(cloned);
                    *stage = STAGE_DONE;
                    return Poll::Ready(Err(AcquireError(())));
                }
                let avail = cur >> PERMIT_SHIFT;
                if avail <= 0 {
                    break;
                }
                let take = (avail as usize).min(remaining);
                let clear_waiters = if take == remaining { HAS_WAITERS } else { 0 };
                let next = (cur - ((take as isize) << PERMIT_SHIFT)) & !clear_waiters;
                match sem.state.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::Acquire,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        remaining -= take;
                        break;
                    }
                    Err(actual) => cur = actual,
                }
            }
            if remaining == 0 {
                drop(q);
                drop(cloned);
                *stage = STAGE_GRANTED;
                let coop = ready!(crate::coop::poll_proceed(cx));
                coop.made_progress();
                *stage = STAGE_DONE;
                return Poll::Ready(Ok(()));
            }
        }
    }

    // Initialize `Waiter` lazily here so the uncontended fast path never
    // touches its storage.
    // SAFETY: `node` is pinned, unlinked, and exclusively owned by caller.
    unsafe {
        p.write(Waiter {
            needed: AtomicUsize::new(remaining),
            has_waker: UnsafeCell::new(true),
            waker: UnsafeCell::new(MaybeUninit::new(cloned)),
            prev: UnsafeCell::new(None),
            next: UnsafeCell::new(None),
            _pin: PhantomPinned,
        });
    }
    // SAFETY: We hold `sem.waiters` and `node` is pinned, initialized, and unlinked.
    unsafe { q.push_back(node) };
    *stage = STAGE_PARKED;
    Poll::Pending
}

#[inline]
unsafe fn drop_acquire_common(
    sem: &Semaphore,
    num_permits: usize,
    stage: u8,
    node: NonNull<Waiter>,
) {
    if stage == STAGE_INIT || stage == STAGE_DONE {
        return;
    }
    if stage == STAGE_GRANTED {
        if num_permits > 0 {
            sem.release(num_permits);
        }
        return;
    }
    // `STAGE_PARKED`: fast lock-free check first.
    let p = node.as_ptr();
    // SAFETY: `node` is owned by caller.
    let rem = unsafe { (*p).needed.load(Ordering::Acquire) };
    if rem == WAIT_CLOSED {
        return;
    }
    if rem == 0 {
        if num_permits > 0 {
            sem.release(num_permits);
        }
        return;
    }

    let mut q = sem.waiters.lock();
    // SAFETY: Holding `sem.waiters` synchronizes with `release_locked`/`close`.
    let rem = unsafe { (*p).needed.load(Ordering::Relaxed) };
    if rem == WAIT_CLOSED {
        return;
    }
    if rem == 0 {
        drop(q);
        if num_permits > 0 {
            sem.release(num_permits);
        }
        return;
    }
    // Still queued: unlink, extract waker, and return any partially assigned permits.
    // SAFETY: We hold `sem.waiters` and `node` is still linked while `0 < rem < WAIT_CLOSED`.
    unsafe { q.remove(node) };
    // SAFETY: `node` is initialized and owned by caller.
    let has_waker_cell = unsafe { (*p).has_waker.get() };
    // SAFETY: Holding `sem.waiters` grants exclusive access to `has_waker`.
    let has_waker = unsafe { *has_waker_cell };
    let waker = if has_waker {
        // SAFETY: Holding `sem.waiters` grants exclusive access to `has_waker`.
        unsafe { *has_waker_cell = false };
        // SAFETY: `node` is initialized and owned by caller.
        let waker_cell = unsafe { (*p).waker.get() };
        // SAFETY: `has_waker` was `true`, so `waker` is initialized and exclusively owned here.
        Some(unsafe { waker_cell.cast::<Waker>().read() })
    } else {
        None
    };
    let assigned = num_permits - rem;
    if assigned > 0 {
        sem.release_locked(q, assigned);
    } else {
        if q.is_empty() {
            sem.state.fetch_and(!HAS_WAITERS, Ordering::Release);
        }
        drop(q);
    }
    drop(waker);
}

/// Future returned by [`Semaphore::acquire`] and [`Semaphore::acquire_many`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Acquire<'a> {
    sem: &'a Semaphore,
    num_permits: usize,
    stage: u8,
    waiter: MaybeUninit<Waiter>,
    _pin: PhantomPinned,
}

impl fmt::Debug for Acquire<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Acquire").finish_non_exhaustive()
    }
}

impl<'a> Future for Acquire<'a> {
    type Output = Result<SemaphorePermit<'a>, AcquireError>;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; `waiter` is never moved out of `this`.
        let this = unsafe { self.get_unchecked_mut() };
        let sem = this.sem;
        let num_permits = this.num_permits;
        let waiter_ptr = (&raw mut this.waiter).cast::<Waiter>();
        // SAFETY: `this.waiter` is a live field of `self`, so its pointer is non-null.
        let node = unsafe { NonNull::new_unchecked(waiter_ptr) };
        // SAFETY: `self` is pinned and `node` points to `self.waiter`.
        let res =
            ready!(unsafe { poll_acquire_common(sem, num_permits, &mut this.stage, node, cx) });
        match res {
            Ok(()) => Poll::Ready(Ok(SemaphorePermit {
                sem,
                permits: num_permits,
            })),
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

impl Drop for Acquire<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.stage == STAGE_INIT || self.stage == STAGE_DONE {
            return;
        }
        let node = NonNull::from(&self.waiter).cast::<Waiter>();
        // SAFETY: `self` was pinned whenever `stage` left `STAGE_INIT`.
        unsafe { drop_acquire_common(self.sem, self.num_permits, self.stage, node) };
    }
}

/// Owned future returned by [`Semaphore::acquire_owned`] and
/// [`Semaphore::acquire_many_owned`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct AcquireOwned {
    sem: Option<Arc<Semaphore>>,
    num_permits: usize,
    stage: u8,
    waiter: MaybeUninit<Waiter>,
    _pin: PhantomPinned,
}

impl fmt::Debug for AcquireOwned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcquireOwned").finish_non_exhaustive()
    }
}

impl Future for AcquireOwned {
    type Output = Result<OwnedSemaphorePermit, AcquireError>;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; `waiter` is never moved out of `this`.
        let this = unsafe { self.get_unchecked_mut() };
        let sem_ref = this
            .sem
            .as_deref()
            .expect("AcquireOwned polled after completion");
        let num_permits = this.num_permits;
        let waiter_ptr = (&raw mut this.waiter).cast::<Waiter>();
        // SAFETY: `this.waiter` is a live field of `self`, so its pointer is non-null.
        let node = unsafe { NonNull::new_unchecked(waiter_ptr) };
        // SAFETY: `self` is pinned and `node` points to `self.waiter`.
        let res =
            ready!(unsafe { poll_acquire_common(sem_ref, num_permits, &mut this.stage, node, cx) });
        match res {
            Ok(()) => {
                // SAFETY: `this.sem` was verified `Some` above and has not been cleared since.
                let sem = unsafe { this.sem.take().unwrap_unchecked() };
                Poll::Ready(Ok(OwnedSemaphorePermit {
                    sem,
                    permits: num_permits,
                }))
            }
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

impl Drop for AcquireOwned {
    #[inline]
    fn drop(&mut self) {
        if self.stage == STAGE_INIT || self.stage == STAGE_DONE {
            return;
        }
        if let Some(sem) = self.sem.as_deref() {
            let node = NonNull::from(&self.waiter).cast::<Waiter>();
            // SAFETY: `self` was pinned whenever `stage` left `STAGE_INIT`.
            unsafe { drop_acquire_common(sem, self.num_permits, self.stage, node) };
        }
    }
}

/// Borrowed permit from a [`Semaphore`]. Returns its permits on drop unless
/// forgotten via [`Self::forget`].
#[must_use = "permits are released immediately if dropped"]
#[derive(Debug)]
pub struct SemaphorePermit<'a> {
    sem: &'a Semaphore,
    permits: usize,
}

impl<'a> SemaphorePermit<'a> {
    /// Forgets the permit without releasing permits back to the semaphore.
    #[inline]
    pub fn forget(mut self) {
        self.permits = 0;
    }

    /// Merges another permit from the same semaphore into `self`.
    ///
    /// # Panics
    ///
    /// Panics if `other` belongs to a different semaphore.
    #[track_caller]
    #[inline]
    pub fn merge(&mut self, mut other: Self) {
        assert!(
            std::ptr::eq(self.sem, other.sem),
            "merging permits from different Semaphore instances"
        );
        self.permits += other.permits;
        other.permits = 0;
    }

    /// Splits `n` permits off into a new [`SemaphorePermit`], returning `None`
    /// if `self` holds fewer than `n` permits.
    #[inline]
    pub fn split(&mut self, n: usize) -> Option<Self> {
        if n > self.permits {
            return None;
        }
        self.permits -= n;
        Some(Self {
            sem: self.sem,
            permits: n,
        })
    }

    /// Returns the number of permits held by this handle.
    #[inline]
    pub fn num_permits(&self) -> usize {
        self.permits
    }
}

impl Drop for SemaphorePermit<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        if self.permits > 0 {
            self.sem.release(self.permits);
        }
    }
}

/// Owned permit from an `Arc<Semaphore>`. Returns its permits on drop unless
/// forgotten via [`Self::forget`].
#[must_use = "permits are released immediately if dropped"]
#[derive(Debug)]
pub struct OwnedSemaphorePermit {
    sem: Arc<Semaphore>,
    permits: usize,
}

impl OwnedSemaphorePermit {
    /// Forgets the permit without releasing permits back to the semaphore.
    #[inline]
    pub fn forget(mut self) {
        self.permits = 0;
    }

    /// Merges another owned permit from the same semaphore into `self`.
    ///
    /// # Panics
    ///
    /// Panics if `other` belongs to a different semaphore.
    #[track_caller]
    #[inline]
    pub fn merge(&mut self, mut other: Self) {
        assert!(
            Arc::ptr_eq(&self.sem, &other.sem),
            "merging permits from different Semaphore instances"
        );
        self.permits += other.permits;
        other.permits = 0;
    }

    /// Splits `n` permits off into a new [`OwnedSemaphorePermit`], returning
    /// `None` if `self` holds fewer than `n` permits.
    #[inline]
    pub fn split(&mut self, n: usize) -> Option<Self> {
        if n > self.permits {
            return None;
        }
        self.permits -= n;
        Some(Self {
            sem: self.sem.clone(),
            permits: n,
        })
    }

    /// Returns a reference to the owning [`Semaphore`].
    #[inline]
    pub fn semaphore(&self) -> &Arc<Semaphore> {
        &self.sem
    }

    /// Returns the number of permits held by this handle.
    #[inline]
    pub fn num_permits(&self) -> usize {
        self.permits
    }
}

impl Drop for OwnedSemaphorePermit {
    #[inline]
    fn drop(&mut self) {
        if self.permits > 0 {
            self.sem.release(self.permits);
        }
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom)))]
mod tests;
