//! Asynchronous task notification primitive.
//!
//! Drop-in replacement for `tokio::sync::Notify` (`Notify`, `Notified`,
//! `OwnedNotified`) using a single `AtomicU64` state/generation word paired
//! with a compact `WaitMutex` intrusive waiter list (`32` bytes total):
//!
//! - `notify_one()` and `notify_last()` use a single atomic OR to store
//!   or republish a permit, taking the list lock only for a handoff.
//! - `notify_waiters()` increments the generation lock-free when no waiters
//!   are parked (no mutex acquisition).
//! - `Notified::poll` checks for `ST_NOTIFIED` before attempting CAS (avoiding
//!   a failed `SeqCst` CAS when parking on `ST_EMPTY`), compares stored waker
//!   `(data, vtable)` words without locking on same-waker re-polls, and drops
//!   lock-free once woken by `notify_waiters()`.
//! - Single-waiter `notify_waiters()` wakes directly without touching the
//!   stack `WakeBatch`; multi-waiter wakes drain once under the lock into an
//!   uninitialized inline `[MaybeUninit<Waker>; 32]` batch (unwind-safe) and
//!   wake all outside the lock.

use std::cell::UnsafeCell;
use std::fmt;
use std::future::Future;
use std::marker::PhantomPinned;
use std::mem::MaybeUninit;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::ptr::{NonNull, addr_of, null_mut};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use crate::sync::atomic::{AtomicPtr, AtomicU8, AtomicU64, Ordering, fence};
use crate::sync::lock::{WaitMutex as Mutex, WaitMutexGuard};

const ST_EMPTY: u64 = 0;
const ST_NOTIFIED: u64 = 1;
const QUEUED: u64 = 1 << 63;
// Setting the permit bit is a no-op on a waiting list. Only the owner of
// the list lock may transition out of ST_WAITING.
const ST_WAITING: u64 = QUEUED | ST_NOTIFIED;
const ST_MASK: u64 = ST_WAITING;

#[inline]
fn next_generation(state: u64) -> u64 {
    // The middle 62 bits wrap without setting QUEUED or consuming a permit.
    state.wrapping_add(2) & !QUEUED
}

/// Set or republish the permit with SeqCst ordering. A false result leaves
/// ST_WAITING unchanged: the caller owes a notification under the list lock.
#[inline]
fn store_permit(state: &AtomicU64) -> bool {
    #[cfg(all(target_arch = "x86_64", not(any(miri, ruio_loom, ruio_no_asm))))]
    {
        // SAFETY: `state` supplies a live, aligned AtomicU64. LOCK OR is a
        // full-width SeqCst RMW, with a compiler memory clobber. SF is the
        // queue bit from that same RMW; setting bit 0 cannot change it.
        unsafe {
            std::arch::asm!(
                "lock or qword ptr [{state}], {permit}",
                "js {queued}",
                state = in(reg) state.as_ptr(),
                permit = const ST_NOTIFIED,
                queued = label { return false },
                options(nostack),
            );
        }
        true
    }
    #[cfg(not(all(target_arch = "x86_64", not(any(miri, ruio_loom, ruio_no_asm)))))]
    {
        state.fetch_or(ST_NOTIFIED, Ordering::SeqCst) & QUEUED == 0
    }
}

const NOTIF_NONE: u8 = 0;
const NOTIF_ONE_FIFO: u8 = 1;
const NOTIF_ONE_LIFO: u8 = 2;
const NOTIF_ALL: u8 = 3;

const STAGE_INIT: u8 = 0;
const STAGE_WAITING_NO_WAKER: u8 = 1;
const STAGE_WAITING_WITH_WAKER: u8 = 2;
const STAGE_DONE: u8 = 3;

/// Unwind-safe inline waker batch that avoids zero-initializing unused slots.
pub(crate) struct WakeBatch {
    inline: [MaybeUninit<Waker>; 32],
    pos: usize,
    len: usize,
    overflow: Vec<Waker>,
}

impl WakeBatch {
    #[inline]
    pub(crate) fn new() -> Self {
        Self {
            inline: [const { MaybeUninit::uninit() }; 32],
            pos: 0,
            len: 0,
            overflow: Vec::new(),
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, waker: Waker) {
        if self.len < self.inline.len() {
            self.inline[self.len].write(waker);
            self.len += 1;
        } else {
            self.overflow.push(waker);
        }
    }

    #[inline]
    pub(crate) fn wake_all(mut self) {
        // These waiters are already unlinked. Discarding the rest on
        // unwind can strand a task with an exclusive reservation.
        let mut first_panic = None;
        let mut wake = |w: Waker| {
            if let Err(payload) = std::panic::catch_unwind(|| w.wake()) {
                first_panic.get_or_insert(payload);
            }
        };
        while self.pos < self.len {
            let idx = self.pos;
            self.pos += 1;
            // SAFETY: `self.inline[idx]` was initialized in `push` and advancing
            // `self.pos` guarantees `Drop` will not double-drop it on unwind.
            let w = unsafe { self.inline[idx].assume_init_read() };
            wake(w);
        }
        for w in self.overflow.drain(..) {
            wake(w);
        }
        if let Some(payload) = first_panic {
            std::panic::resume_unwind(payload);
        }
    }
}

impl Drop for WakeBatch {
    fn drop(&mut self) {
        while self.pos < self.len {
            let idx = self.pos;
            self.pos += 1;
            // SAFETY: Remaining elements in `pos..len` were initialized by `push`.
            unsafe { self.inline[idx].assume_init_drop() };
        }
    }
}

/// Compare raw `(data, vtable)` pointer words of a stored `Waker` against
/// `current` without taking the waitlist mutex or dereferencing task memory.
///
/// # Safety
/// The caller must own the pinned waiter node (keeping it alive for the call),
/// be the sole writer of `stored`, and ensure notifier paths only perform
/// `ptr::read` without modifying `stored`.
#[inline(always)]
pub(crate) unsafe fn waker_eq(stored: *const Waker, current: &Waker) -> bool {
    // SAFETY: Caller initialized `stored` and keeps its containing node alive;
    // `Waker` stores `*const ()` and `&'static RawWakerVTable`, both valid to
    // read even if a notifier concurrently read a copy out by value.
    let stored = unsafe { &*stored };
    std::ptr::eq(stored.data(), current.data()) && std::ptr::eq(stored.vtable(), current.vtable())
}

struct Waiter {
    notif: AtomicU8,
    has_waker: UnsafeCell<bool>,
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<Option<NonNull<Waiter>>>,
    next: UnsafeCell<Option<NonNull<Waiter>>>,
    _pin: PhantomPinned,
}

// SAFETY: `notif` is atomic; `has_waker`, `waker`, `prev`, and `next` are
// mutated exclusively under the owning `Notify`'s waiter mutex (and `Waker: Send`).
unsafe impl Send for Waiter {}
// SAFETY: Shared references to `Waiter` only access atomic `notif` or fields
// synchronized by the owning `Notify`'s waiter mutex.
unsafe impl Sync for Waiter {}

impl Waiter {
    #[inline]
    fn new() -> Self {
        Self {
            notif: AtomicU8::new(NOTIF_NONE),
            has_waker: UnsafeCell::new(false),
            waker: UnsafeCell::new(MaybeUninit::uninit()),
            prev: UnsafeCell::new(None),
            next: UnsafeCell::new(None),
            _pin: PhantomPinned,
        }
    }
}

struct Waiters {
    head: Mutex<Head>,
    // Mutated only under the lock. A notifier can test for null without
    // acquiring it, but must never dereference that sample.
    tail: AtomicPtr<Waiter>,
}

struct Head(Option<NonNull<Waiter>>);

// SAFETY: The head points to a pinned future that unlinks itself under
// the same mutex before dropping.
unsafe impl Send for Head {}

impl Waiters {
    crate::sync::const_fn! {
        const fn new() -> Self {
            Self {
                head: Mutex::new(Head(None)),
                tail: AtomicPtr::new(null_mut()),
            }
        }
    }

    #[inline]
    fn lock(&self) -> WaitList<'_> {
        WaitList {
            head: self.head.lock(),
            tail: &self.tail,
        }
    }

    #[inline]
    fn may_have_waiters(&self) -> bool {
        !self.tail.load(Ordering::Relaxed).is_null()
    }
}

/// A locked list of pinned nodes. Only this guard follows links or changes
/// either end; unlocked callers can only sample whether the tail is null.
struct WaitList<'a> {
    head: WaitMutexGuard<'a, Head>,
    tail: &'a AtomicPtr<Waiter>,
}

impl WaitList<'_> {
    #[inline]
    fn is_empty(&self) -> bool {
        self.head.0.is_none()
    }

    #[inline]
    fn tail(&self) -> Option<NonNull<Waiter>> {
        NonNull::new(self.tail.load(Ordering::Relaxed))
    }

    #[inline]
    fn set_tail(&mut self, node: Option<NonNull<Waiter>>) {
        self.tail
            .store(node.map_or(null_mut(), NonNull::as_ptr), Ordering::Relaxed);
    }

    /// # Safety
    /// Caller holds `Notify::waiters`; `node` is pinned and currently unlinked.
    #[inline]
    unsafe fn push_back(&mut self, node: NonNull<Waiter>) {
        let ptr = node.as_ptr();
        let tail = self.tail();
        // SAFETY: `node` is a live pinned `Waiter` owned by a waiting future.
        let prev = unsafe { (*ptr).prev.get() };
        // SAFETY: Exclusive access via `Notify::waiters`.
        unsafe { *prev = tail };
        // SAFETY: `node` is a live pinned `Waiter` owned by a waiting future.
        let next = unsafe { (*ptr).next.get() };
        // SAFETY: Exclusive access via `Notify::waiters`.
        unsafe { *next = None };
        if let Some(tail) = tail {
            // SAFETY: `tail` is linked in this list under `Notify::waiters`.
            let tail_next = unsafe { (*tail.as_ptr()).next.get() };
            // SAFETY: Exclusive access via `Notify::waiters`.
            unsafe { *tail_next = Some(node) };
        } else {
            self.head.0 = Some(node);
        }
        self.set_tail(Some(node));
    }

    #[inline]
    fn pop_front(&mut self) -> Option<NonNull<Waiter>> {
        let node = self.head.0?;
        let ptr = node.as_ptr();
        // SAFETY: `node` is linked at `head` under `Notify::waiters`.
        let next_slot = unsafe { (*ptr).next.get() };
        // SAFETY: Exclusive access via `Notify::waiters`.
        let next = unsafe { (*next_slot).take() };
        // SAFETY: `node` is linked at `head` under `Notify::waiters`.
        let prev_slot = unsafe { (*ptr).prev.get() };
        // SAFETY: Exclusive access via `Notify::waiters`.
        unsafe { *prev_slot = None };
        self.head.0 = next;
        if let Some(n) = next {
            // SAFETY: `n` is linked in this list under `Notify::waiters`.
            let n_prev = unsafe { (*n.as_ptr()).prev.get() };
            // SAFETY: Exclusive access via `Notify::waiters`.
            unsafe { *n_prev = None };
        } else {
            self.set_tail(None);
        }
        Some(node)
    }

    #[inline]
    fn pop_back(&mut self) -> Option<NonNull<Waiter>> {
        let node = self.tail()?;
        let ptr = node.as_ptr();
        // SAFETY: `node` is linked at `tail` under `Notify::waiters`.
        let prev_slot = unsafe { (*ptr).prev.get() };
        // SAFETY: Exclusive access via `Notify::waiters`.
        let prev = unsafe { (*prev_slot).take() };
        // SAFETY: `node` is linked at `tail` under `Notify::waiters`.
        let next_slot = unsafe { (*ptr).next.get() };
        // SAFETY: Exclusive access via `Notify::waiters`.
        unsafe { *next_slot = None };
        self.set_tail(prev);
        if let Some(p) = prev {
            // SAFETY: `p` is linked in this list under `Notify::waiters`.
            let p_next = unsafe { (*p.as_ptr()).next.get() };
            // SAFETY: Exclusive access via `Notify::waiters`.
            unsafe { *p_next = None };
        } else {
            self.head.0 = None;
        }
        Some(node)
    }

    /// # Safety
    /// Caller holds `Notify::waiters` and verified `node` is currently linked.
    #[inline]
    unsafe fn remove(&mut self, node: NonNull<Waiter>) {
        let ptr = node.as_ptr();
        // SAFETY: `node` is linked in this list under `Notify::waiters`.
        let prev_slot = unsafe { (*ptr).prev.get() };
        // SAFETY: Exclusive access via `Notify::waiters`.
        let prev = unsafe { (*prev_slot).take() };
        // SAFETY: `node` is linked in this list under `Notify::waiters`.
        let next_slot = unsafe { (*ptr).next.get() };
        // SAFETY: Exclusive access via `Notify::waiters`.
        let next = unsafe { (*next_slot).take() };
        if let Some(p) = prev {
            // SAFETY: `p` is linked in this list under `Notify::waiters`.
            let p_next = unsafe { (*p.as_ptr()).next.get() };
            // SAFETY: Exclusive access via `Notify::waiters`.
            unsafe { *p_next = next };
        } else {
            self.head.0 = next;
        }
        if let Some(n) = next {
            // SAFETY: `n` is linked in this list under `Notify::waiters`.
            let n_prev = unsafe { (*n.as_ptr()).prev.get() };
            // SAFETY: Exclusive access via `Notify::waiters`.
            unsafe { *n_prev = prev };
        } else {
            self.set_tail(prev);
        }
    }

    #[inline]
    fn take_head(&mut self) -> Option<NonNull<Waiter>> {
        self.set_tail(None);
        self.head.0.take()
    }
}

/// Notify a single task or all waiting tasks of an event.
pub struct Notify {
    state: AtomicU64,
    waiters: Waiters,
}

impl Default for Notify {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl UnwindSafe for Notify {}
impl RefUnwindSafe for Notify {}

impl fmt::Debug for Notify {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Notify").finish_non_exhaustive()
    }
}

impl Notify {
    crate::sync::const_fn! {
        /// Create a new `Notify`, initialized without a stored permit.
        #[inline]
        pub const fn new() -> Self {
            Self::const_new()
        }
    }

    crate::sync::const_fn! {
        /// Create a new `Notify` in a `const` context.
        #[inline]
        pub const fn const_new() -> Self {
            Self {
                state: AtomicU64::new(ST_EMPTY),
                waiters: Waiters::new(),
            }
        }
    }

    /// Wait for a notification.
    ///
    /// Returns a fused future that receives any `notify_waiters()` issued after
    /// creation, or consumes a stored/future `notify_one()` permit once polled
    /// or registered via [`Notified::enable`].
    #[inline]
    pub fn notified(&self) -> Notified<'_> {
        let s = self.state.load(Ordering::SeqCst);
        Notified {
            notify: self,
            epoch: s & !ST_MASK,
            stage: STAGE_INIT,
            waiter: Waiter::new(),
        }
    }

    /// Wait for a notification with an owned `'static` future.
    #[inline]
    pub fn notified_owned(self: Arc<Self>) -> OwnedNotified {
        let s = self.state.load(Ordering::SeqCst);
        OwnedNotified {
            notify: self,
            epoch: s & !ST_MASK,
            stage: STAGE_INIT,
            waiter: Waiter::new(),
        }
    }

    /// Wake the oldest waiting task, or store a single permit if none is waiting.
    #[inline]
    pub fn notify_one(&self) {
        self.notify_with_strategy(false);
    }

    /// Wake the most recently registered waiting task, or store a single permit
    /// if none is waiting.
    #[inline]
    pub fn notify_last(&self) {
        self.notify_with_strategy(true);
    }

    #[inline]
    fn notify_with_strategy(&self, lifo: bool) {
        // Skip the permit RMW for an apparent handoff. A stale null is
        // caught by the RMW's queue bit, a stale pointer by the locked pop.
        if self.waiters.may_have_waiters() || !store_permit(&self.state) {
            self.notify_one_locked(lifo);
        }
    }

    #[inline]
    fn notify_one_locked(&self, lifo: bool) {
        let waker = {
            let mut list = self.waiters.lock();
            notify_locked_inner(&mut list, &self.state, lifo)
        };
        if let Some(w) = waker {
            w.wake();
        }
    }

    /// Wake all currently waiting tasks and all `Notified` futures created prior
    /// to this call. Does not store a permit for future callers.
    #[inline]
    pub fn notify_waiters(&self) {
        let mut curr = self.state.load(Ordering::Relaxed);
        while (curr & ST_MASK) != ST_WAITING {
            // Preserve `ST_EMPTY` / `ST_NOTIFIED` while bumping the generation.
            let next = next_generation(curr);
            match self
                .state
                .compare_exchange_weak(curr, next, Ordering::SeqCst, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(actual) => curr = actual,
            }
        }
        self.notify_waiters_locked();
    }

    #[inline]
    fn notify_waiters_locked(&self) {
        let mut list = self.waiters.lock();
        let queued = !list.is_empty();
        let mut curr = self.state.load(Ordering::SeqCst);
        loop {
            // Preserve a stored permit, but remove both tag bits when
            // draining the list. Single notifiers can OR the word meanwhile.
            let next = next_generation(if queued { curr & !ST_MASK } else { curr });
            match self
                .state
                .compare_exchange_weak(curr, next, Ordering::SeqCst, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => curr = actual,
            }
        }

        let Some(first) = list.take_head() else {
            return;
        };
        let first_ptr = first.as_ptr();
        // SAFETY: We hold `self.waiters` and took sole ownership of `first`.
        let next_slot = unsafe { (*first_ptr).next.get() };
        // SAFETY: Exclusive access to `first.next` under `self.waiters`.
        let second = unsafe { (*next_slot).take() };
        // SAFETY: We hold `self.waiters`; `first` is alive until `NOTIF_ALL` store.
        let prev_slot = unsafe { (*first_ptr).prev.get() };
        // SAFETY: Exclusive access to `first.prev` under `self.waiters`.
        unsafe { *prev_slot = None };
        // SAFETY: We hold `self.waiters`; `first` is alive until `NOTIF_ALL` store.
        let has_waker_slot = unsafe { (*first_ptr).has_waker.get() };
        // SAFETY: Exclusive access to `first.has_waker` under `self.waiters`.
        let has_waker = unsafe { *has_waker_slot };
        let first_waker = if has_waker {
            // SAFETY: We hold `self.waiters`; `first` is alive until `NOTIF_ALL` store.
            let waker_slot = unsafe { (*first_ptr).waker.get() };
            // SAFETY: `has_waker` is true and we hold `self.waiters`.
            Some(unsafe { waker_slot.cast::<Waker>().read() })
        } else {
            None
        };
        // SAFETY: Final access to `first` under `self.waiters`; `Release` publishes wake.
        unsafe { (*first_ptr).notif.store(NOTIF_ALL, Ordering::Release) };
        if second.is_none() {
            drop(list);
            if let Some(w) = first_waker {
                w.wake();
            }
            return;
        }
        let mut batch = WakeBatch::new();
        if let Some(w) = first_waker {
            batch.push(w);
        }
        let mut cur = second;
        while let Some(node) = cur {
            let ptr = node.as_ptr();
            // SAFETY: We hold `self.waiters`; `node` is alive until `NOTIF_ALL` store.
            let next_slot = unsafe { (*ptr).next.get() };
            // SAFETY: Exclusive access to `node.next` under `self.waiters`.
            cur = unsafe { (*next_slot).take() };
            // SAFETY: We hold `self.waiters`; `node` is alive until `NOTIF_ALL` store.
            let prev_slot = unsafe { (*ptr).prev.get() };
            // SAFETY: Exclusive access to `node.prev` under `self.waiters`.
            unsafe { *prev_slot = None };
            // SAFETY: We hold `self.waiters`; `node` is alive until `NOTIF_ALL` store.
            let has_waker_slot = unsafe { (*ptr).has_waker.get() };
            // SAFETY: Exclusive access to `node.has_waker` under `self.waiters`.
            let has_waker = unsafe { *has_waker_slot };
            if has_waker {
                // SAFETY: We hold `self.waiters`; `node` is alive until `NOTIF_ALL` store.
                let waker_slot = unsafe { (*ptr).waker.get() };
                // SAFETY: `has_waker` is true and we hold `self.waiters`.
                let w = unsafe { waker_slot.cast::<Waker>().read() };
                batch.push(w);
            }
            // SAFETY: Final access to `node` under `self.waiters`; `Release` publishes wake.
            unsafe { (*ptr).notif.store(NOTIF_ALL, Ordering::Release) };
        }
        drop(list);
        batch.wake_all();
    }
}

fn notify_locked_inner(list: &mut WaitList<'_>, state: &AtomicU64, lifo: bool) -> Option<Waker> {
    let popped = if lifo {
        list.pop_back()
    } else {
        list.pop_front()
    };
    let Some(node) = popped else {
        // The last waiter left before we took the lock. No new waiter
        // can link here, but another sender can concurrently republish.
        state.fetch_or(ST_NOTIFIED, Ordering::SeqCst);
        return None;
    };
    let kind = if lifo { NOTIF_ONE_LIFO } else { NOTIF_ONE_FIFO };
    let ptr = node.as_ptr();
    // SAFETY: Caller holds `waiters`; `node` is alive until `notif.store` below.
    let has_waker_slot = unsafe { (*ptr).has_waker.get() };
    // SAFETY: Exclusive access to `node.has_waker` under `waiters`.
    let has_waker = unsafe { *has_waker_slot };
    let waker = if has_waker {
        // SAFETY: Caller holds `waiters`; `node` is alive until `notif.store` below.
        let waker_slot = unsafe { (*ptr).waker.get() };
        // SAFETY: `has_waker` is true and caller holds `waiters`.
        Some(unsafe { waker_slot.cast::<Waker>().read() })
    } else {
        None
    };
    // SAFETY: Final access to `node` under `waiters`; `Release` publishes `kind`.
    unsafe { (*ptr).notif.store(kind, Ordering::Release) };
    if list.is_empty() {
        // Order the clear with concurrent single-notification RMWs.
        // One seeing the old marker must take the lock; one following
        // this clear leaves its permit in the word.
        state.fetch_and(!ST_MASK, Ordering::SeqCst);
    }
    waker
}

/// Shared polling logic for [`Notified`] and [`OwnedNotified`].
///
/// # Safety
/// `node` points to a pinned `Waiter` owned by the caller, which unlinks it via
/// `drop_notified` before deallocation.
#[inline]
unsafe fn poll_notified(
    notify: &Notify,
    epoch: u64,
    stage: &mut u8,
    node: NonNull<Waiter>,
    waker: Option<&Waker>,
) -> Poll<()> {
    if *stage == STAGE_DONE {
        return Poll::Ready(());
    }

    if *stage == STAGE_INIT {
        let mut curr = notify.state.load(Ordering::Relaxed);
        loop {
            if (curr & !ST_MASK) != epoch {
                fence(Ordering::Acquire);
                *stage = STAGE_DONE;
                return Poll::Ready(());
            }
            if (curr & ST_MASK) == ST_NOTIFIED {
                let next = (curr & !ST_MASK) | ST_EMPTY;
                match notify.state.compare_exchange_weak(
                    curr,
                    next,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        *stage = STAGE_DONE;
                        return Poll::Ready(());
                    }
                    Err(actual) => curr = actual,
                }
            } else {
                break;
            }
        }

        // Clone outside the lock so arbitrary waker code never runs under it.
        let cloned = waker.cloned();
        let mut list = notify.waiters.lock();
        let mut curr = notify.state.load(Ordering::SeqCst);
        loop {
            if (curr & !ST_MASK) != epoch {
                drop(list);
                drop(cloned);
                *stage = STAGE_DONE;
                return Poll::Ready(());
            }
            match curr & ST_MASK {
                ST_WAITING => break,
                ST_EMPTY => {
                    let next = (curr & !ST_MASK) | ST_WAITING;
                    match notify.state.compare_exchange_weak(
                        curr,
                        next,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => break,
                        Err(actual) => curr = actual,
                    }
                }
                ST_NOTIFIED => {
                    let next = (curr & !ST_MASK) | ST_EMPTY;
                    match notify.state.compare_exchange_weak(
                        curr,
                        next,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => {
                            drop(list);
                            drop(cloned);
                            *stage = STAGE_DONE;
                            return Poll::Ready(());
                        }
                        Err(actual) => curr = actual,
                    }
                }
                _ => unreachable!("invalid notify state"),
            }
        }
        let ptr = node.as_ptr();
        // SAFETY: `node` is pinned and alive under `notify.waiters`.
        let has_waker_slot = unsafe { (*ptr).has_waker.get() };
        if let Some(w) = cloned {
            // SAFETY: `node` is pinned and alive under `notify.waiters`.
            let waker_slot = unsafe { (*ptr).waker.get() };
            // SAFETY: Exclusive access to `node.waker` under `notify.waiters`.
            unsafe { (*waker_slot).write(w) };
            // SAFETY: Exclusive access to `node.has_waker` under `notify.waiters`.
            unsafe { *has_waker_slot = true };
            *stage = STAGE_WAITING_WITH_WAKER;
        } else {
            // SAFETY: Exclusive access to `node.has_waker` under `notify.waiters`.
            unsafe { *has_waker_slot = false };
            *stage = STAGE_WAITING_NO_WAKER;
        }
        // SAFETY: We hold `notify.waiters` and `node` is pinned and unlinked.
        unsafe { list.push_back(node) };
        return Poll::Pending;
    }

    // Waiting (`STAGE_WAITING_NO_WAKER` or `STAGE_WAITING_WITH_WAKER`).
    // SAFETY: `node` is pinned and alive for this poll; atomic load.
    if unsafe { (*node.as_ptr()).notif.load(Ordering::Acquire) } != NOTIF_NONE {
        *stage = STAGE_DONE;
        return Poll::Ready(());
    }
    if *stage == STAGE_WAITING_WITH_WAKER
        && let Some(w) = waker
    {
        // SAFETY: `node` is pinned and alive for this poll.
        let stored = unsafe { (*node.as_ptr()).waker.get() }.cast::<Waker>();
        // SAFETY: We wrote `waker`, keep `node` alive, and notifiers only read it.
        if unsafe { waker_eq(stored, w) } {
            return Poll::Pending;
        }
    }
    let Some(w) = waker else {
        return Poll::Pending;
    };
    let fresh = w.clone();
    let old = {
        let _list = notify.waiters.lock();
        // SAFETY: Holding `notify.waiters` synchronizes with `notify_*`.
        if unsafe { (*node.as_ptr()).notif.load(Ordering::Relaxed) } != NOTIF_NONE {
            drop(_list);
            drop(fresh);
            *stage = STAGE_DONE;
            return Poll::Ready(());
        }
        let ptr = node.as_ptr();
        // SAFETY: `node` is pinned and alive under `notify.waiters`.
        let has_waker_slot = unsafe { (*ptr).has_waker.get() };
        // SAFETY: `node` is pinned and alive under `notify.waiters`.
        let waker_slot = unsafe { (*ptr).waker.get() };
        // SAFETY: Holding `notify.waiters` and verified `notif == NOTIF_NONE`.
        let has_waker = unsafe { *has_waker_slot };
        let prev = if has_waker {
            // SAFETY: `has_waker` is true and we hold `notify.waiters`.
            Some(unsafe { waker_slot.cast::<Waker>().read() })
        } else {
            // SAFETY: Exclusive access to `has_waker` under `notify.waiters`.
            unsafe { *has_waker_slot = true };
            None
        };
        // SAFETY: Exclusive access to `waker` under `notify.waiters`.
        unsafe { (*waker_slot).write(fresh) };
        *stage = STAGE_WAITING_WITH_WAKER;
        prev
    };
    drop(old);
    Poll::Pending
}

/// Shared cancellation/cleanup logic for [`Notified`] and [`OwnedNotified`].
///
/// # Safety
/// `node` points to the pinned `Waiter` owned by the dropping future.
#[inline]
unsafe fn drop_notified(notify: &Notify, stage: u8, node: NonNull<Waiter>) {
    if stage == STAGE_INIT || stage == STAGE_DONE {
        return;
    }
    // SAFETY: `node` is alive inside its owner's `Drop`.
    let notif = unsafe { (*node.as_ptr()).notif.load(Ordering::Acquire) };
    if notif == NOTIF_ALL {
        // Already unlinked by `notify_waiters()`; no permit to forward.
        return;
    }
    // SAFETY: The future owns the pinned node and entered a waiting stage.
    unsafe { cancel_waiter(notify, node) };
}

/// Withdraw the waiter or forward its unconsumed single notification.
///
/// # Safety
/// `node` is the dropping future's pinned waiter. It was linked under
/// `notify.waiters` and may since have been removed by a notifier.
#[inline(never)]
unsafe fn cancel_waiter(notify: &Notify, node: NonNull<Waiter>) {
    let (old_waker, next_waker) = {
        let mut list = notify.waiters.lock();
        // SAFETY: Holding `notify.waiters`.
        let notif = unsafe { (*node.as_ptr()).notif.load(Ordering::Relaxed) };
        match notif {
            NOTIF_NONE => {
                // SAFETY: Still linked in `list`.
                unsafe { list.remove(node) };
                if list.is_empty() {
                    notify.state.fetch_and(!ST_MASK, Ordering::SeqCst);
                }
                let ptr = node.as_ptr();
                // SAFETY: `node` is alive inside its owner's `Drop` under `notify.waiters`.
                let has_waker_slot = unsafe { (*ptr).has_waker.get() };
                // SAFETY: Exclusive access after unlinking `node` under `notify.waiters`.
                let has_waker = unsafe { *has_waker_slot };
                let old = if has_waker {
                    // SAFETY: `node` is alive inside its owner's `Drop`.
                    let waker_slot = unsafe { (*ptr).waker.get() };
                    // SAFETY: `has_waker` is true and no notifier popped `node`.
                    Some(unsafe { waker_slot.cast::<Waker>().read() })
                } else {
                    None
                };
                (old, None)
            }
            NOTIF_ONE_FIFO | NOTIF_ONE_LIFO => {
                // Forward the unconsumed single-task permit to the next waiter
                // (or store it back in `state`) to preserve cancel safety.
                let nw = notify_locked_inner(&mut list, &notify.state, notif == NOTIF_ONE_LIFO);
                (None, nw)
            }
            _ => (None, None),
        }
    };
    drop(old_waker);
    if let Some(w) = next_waker {
        w.wake();
    }
}

/// Future returned by [`Notify::notified`].
///
/// Fused: once completed, further polls return `Poll::Ready(())` immediately.
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Notified<'a> {
    notify: &'a Notify,
    epoch: u64,
    stage: u8,
    waiter: Waiter,
}

// SAFETY: `Notified` accesses `waiter` only through pinned synchronization.
unsafe impl Send for Notified<'_> {}
// SAFETY: `&Notified` exposes no unsynchronized mutation of `waiter`.
unsafe impl Sync for Notified<'_> {}

impl fmt::Debug for Notified<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Notified").finish_non_exhaustive()
    }
}

impl Notified<'_> {
    /// Register this future in the waiter queue before its first poll so
    /// subsequent `notify_one()` calls wake it. Returns `true` if already ready.
    #[inline]
    pub fn enable(self: Pin<&mut Self>) -> bool {
        // SAFETY: `self` is pinned; we never move out of `this` and only project
        // `waiter` through a raw pointer.
        let this = unsafe { self.get_unchecked_mut() };
        let notify = this.notify;
        let epoch = this.epoch;
        let stage = &mut this.stage;
        let waiter_ptr = addr_of!(this.waiter).cast_mut();
        // SAFETY: `waiter_ptr` points to a field of a live `&mut Self`.
        let node = unsafe { NonNull::new_unchecked(waiter_ptr) };
        // SAFETY: `self` is pinned and `Drop` unlinks `waiter` before deallocation.
        unsafe { poll_notified(notify, epoch, stage, node, None) }.is_ready()
    }
}

impl Future for Notified<'_> {
    type Output = ();

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: `self` is pinned; we never move out of `this` and only project
        // `waiter` through a raw pointer.
        let this = unsafe { self.get_unchecked_mut() };
        let notify = this.notify;
        let epoch = this.epoch;
        let stage = &mut this.stage;
        let waiter_ptr = addr_of!(this.waiter).cast_mut();
        // SAFETY: `waiter_ptr` points to a field of a live `&mut Self`.
        let node = unsafe { NonNull::new_unchecked(waiter_ptr) };
        // SAFETY: `self` is pinned and `Drop` unlinks `waiter` before deallocation.
        unsafe { poll_notified(notify, epoch, stage, node, Some(cx.waker())) }
    }
}

impl Drop for Notified<'_> {
    #[inline]
    fn drop(&mut self) {
        let node = NonNull::from(&self.waiter);
        // SAFETY: `self` was pinned whenever `stage` left `STAGE_INIT`.
        unsafe { drop_notified(self.notify, self.stage, node) };
    }
}

/// Owned future returned by [`Notify::notified_owned`].
///
/// Fused: once completed, further polls return `Poll::Ready(())` immediately.
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct OwnedNotified {
    notify: Arc<Notify>,
    epoch: u64,
    stage: u8,
    waiter: Waiter,
}

// SAFETY: `OwnedNotified` owns `Arc<Notify>` and accesses `waiter` only through
// pinned synchronization.
unsafe impl Send for OwnedNotified {}
// SAFETY: `&OwnedNotified` exposes no unsynchronized mutation of `waiter`.
unsafe impl Sync for OwnedNotified {}

impl fmt::Debug for OwnedNotified {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedNotified").finish_non_exhaustive()
    }
}

impl OwnedNotified {
    /// Register this future in the waiter queue before its first poll so
    /// subsequent `notify_one()` calls wake it. Returns `true` if already ready.
    #[inline]
    pub fn enable(self: Pin<&mut Self>) -> bool {
        // SAFETY: `self` is pinned; we never move out of `this` and only project
        // `waiter` through a raw pointer.
        let this = unsafe { self.get_unchecked_mut() };
        let notify = &this.notify;
        let epoch = this.epoch;
        let stage = &mut this.stage;
        let waiter_ptr = addr_of!(this.waiter).cast_mut();
        // SAFETY: `waiter_ptr` points to a field of a live `&mut Self`.
        let node = unsafe { NonNull::new_unchecked(waiter_ptr) };
        // SAFETY: `self` is pinned and `Drop` unlinks `waiter` before deallocation.
        unsafe { poll_notified(notify, epoch, stage, node, None) }.is_ready()
    }
}

impl Future for OwnedNotified {
    type Output = ();

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: `self` is pinned; we never move out of `this` and only project
        // `waiter` through a raw pointer.
        let this = unsafe { self.get_unchecked_mut() };
        let notify = &this.notify;
        let epoch = this.epoch;
        let stage = &mut this.stage;
        let waiter_ptr = addr_of!(this.waiter).cast_mut();
        // SAFETY: `waiter_ptr` points to a field of a live `&mut Self`.
        let node = unsafe { NonNull::new_unchecked(waiter_ptr) };
        // SAFETY: `self` is pinned and `Drop` unlinks `waiter` before deallocation.
        unsafe { poll_notified(notify, epoch, stage, node, Some(cx.waker())) }
    }
}

impl Drop for OwnedNotified {
    #[inline]
    fn drop(&mut self) {
        let node = NonNull::from(&self.waiter);
        // SAFETY: `self` was pinned whenever `stage` left `STAGE_INIT`.
        unsafe { drop_notified(&self.notify, self.stage, node) };
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom)))]
mod tests;
