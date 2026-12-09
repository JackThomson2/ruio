//! A task tracker used for waiting until tracked tasks exit.
//!
//! Runtime-agnostic drop-in core for `tokio_util::task::TaskTracker`
//! ([`TaskTracker`], [`TaskTrackerToken`], [`TrackedFuture`],
//! [`TaskTrackerWaitFuture`]):
//!
//! - Single 40-byte `TaskTrackerInner` allocation (fits in one cache line, no
//!   `Arc` header and no lazy OS mutex box), recycled through an 8-slot
//!   per-thread freelist (`<= 320 B` per thread, freed on thread exit) for zero
//!   steady-state heap allocations.
//! - Split `refs: AtomicUsize` and `state: AtomicU64` (`CLOSED_BIT` + 63-bit
//!   active task count) with a collective task-group reference held while
//!   `tasks >= 1`: steady-state `token()`, `track_future()`,
//!   `TaskTrackerToken::clone()`, and `Drop` each touch only `state` (one
//!   atomic RMW instead of two), cutting contended multi-thread RMWs in half
//!   while `0 <-> 1` transitions issue `state` and `refs` updates on
//!   independent offsets with no CAS loop.
//! - Fused `wait_state: AtomicU64` (`HAS_WAITERS` bit + 63-bit ABA epoch)
//!   eliminates all `SeqCst` barriers: `notify_now()` bumps the epoch and tests
//!   `HAS_WAITERS` in a single `AcqRel` `fetch_add`.
//! - Embedded intrusive doubly-linked waiter list guarded by a 1-byte
//!   `RawWaitLock`: `TaskTrackerWaitFuture` is 64
//!   bytes (vs 72 B), leaves waiter storage uninitialized until parking, skips
//!   epoch reads when already closed and empty, skips the lock on same-waker
//!   re-polls via `waker_eq`, and drops lock-free once woken.

use std::cell::UnsafeCell;
use std::fmt;
use std::future::Future;
use std::marker::PhantomPinned;
use std::mem::{ManuallyDrop, MaybeUninit};
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::ptr::{NonNull, addr_of};
use std::task::{Context, Poll, Waker};

use crate::notify::{WakeBatch, waker_eq};
use crate::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering, fence};
use crate::sync::lock::RawWaitLock;

/// Bit 0 of `state`: set while the tracker is closed.
const CLOSED_BIT: u64 = 1;
/// Bits 1..64 of `state`: active task count.
const TASK_ONE: u64 = 2;
const TASK_MASK: u64 = !CLOSED_BIT;

/// Bit 0 of `wait_state`: set while one or more waiters are parked.
const HAS_WAITERS: u64 = 1;
/// Bits 1..64 of `wait_state`: monotonic ABA-resistance epoch.
const EPOCH_STEP: u64 = 2;

const MAX_REFS: usize = isize::MAX as usize;
#[cfg(not(all(test, ruio_loom)))]
const LOCAL_POOL_CAP: usize = 8;

const STAGE_INIT: u8 = 0;
const STAGE_PARKED: u8 = 1;
const STAGE_DONE: u8 = 2;

#[cfg(not(all(test, ruio_loom)))]
struct LocalPool {
    buf: [Option<NonNull<TaskTrackerInner>>; LOCAL_POOL_CAP],
    len: usize,
}

#[cfg(not(all(test, ruio_loom)))]
impl LocalPool {
    const fn new() -> Self {
        Self {
            buf: [None; LOCAL_POOL_CAP],
            len: 0,
        }
    }

    #[inline]
    fn pop(&mut self) -> Option<NonNull<TaskTrackerInner>> {
        if self.len == 0 {
            return None;
        }
        self.len -= 1;
        self.buf[self.len].take()
    }

    #[inline]
    fn push(&mut self, ptr: NonNull<TaskTrackerInner>) -> Result<(), NonNull<TaskTrackerInner>> {
        if self.len < LOCAL_POOL_CAP {
            self.buf[self.len] = Some(ptr);
            self.len += 1;
            Ok(())
        } else {
            Err(ptr)
        }
    }
}

#[cfg(not(all(test, ruio_loom)))]
impl Drop for LocalPool {
    fn drop(&mut self) {
        for slot in &mut self.buf[..self.len] {
            if let Some(ptr) = slot.take() {
                // SAFETY: Every pooled pointer was allocated via `Box::new`
                // and is uniquely owned by this thread-local pool.
                unsafe { drop(Box::from_raw(ptr.as_ptr())) };
            }
        }
    }
}

#[cfg(not(all(test, ruio_loom)))]
thread_local! {
    /// Bounded per-thread freelist of 40-byte `TaskTrackerInner` blocks.
    static TRACKER_POOL: UnsafeCell<LocalPool> = const { UnsafeCell::new(LocalPool::new()) };
}

struct Waiter {
    /// `0` while parked, `1` once unlinked and woken by `notify_now()`.
    woken: AtomicU8,
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<MaybeUninit<Option<NonNull<Waiter>>>>,
    next: UnsafeCell<MaybeUninit<Option<NonNull<Waiter>>>>,
    _pin: PhantomPinned,
}

impl Waiter {
    #[inline]
    fn new() -> Self {
        Self {
            woken: AtomicU8::new(0),
            waker: UnsafeCell::new(MaybeUninit::uninit()),
            prev: UnsafeCell::new(MaybeUninit::uninit()),
            next: UnsafeCell::new(MaybeUninit::uninit()),
            _pin: PhantomPinned,
        }
    }
}

// SAFETY: `woken` is atomic; `waker`, `prev`, and `next` are mutated
// exclusively under `TaskTrackerInner::lock` (and `Waker: Send`).
unsafe impl Send for Waiter {}
// SAFETY: `woken` is atomic and all interior-mutable fields are accessed
// exclusively under `TaskTrackerInner::lock`.
unsafe impl Sync for Waiter {}

struct TaskTrackerInner {
    /// Owning references: `1` per `TaskTracker` handle plus `1` collective
    /// reference held while `tasks >= 1`.
    refs: AtomicUsize,
    /// Bit 0 = `CLOSED_BIT`, bits 1..64 = active task count (`TASK_ONE = 2`).
    state: AtomicU64,
    /// Bit 0 = `HAS_WAITERS`, bits 1..64 = epoch (`EPOCH_STEP = 2`).
    wait_state: AtomicU64,
    waiters_head: UnsafeCell<Option<NonNull<Waiter>>>,
    lock: RawWaitLock,
    #[cfg(all(test, ruio_loom))]
    _allocation: loom::alloc::Track<()>,
}

// SAFETY: `refs`, `lock`, `state`, and `wait_state` are atomic; `waiters_head`
// and linked `Waiter` nodes are accessed exclusively under `lock`.
unsafe impl Send for TaskTrackerInner {}
// SAFETY: `refs`, `lock`, `state`, and `wait_state` are atomic; `waiters_head`
// and linked `Waiter` nodes are synchronized by `lock`.
unsafe impl Sync for TaskTrackerInner {}

struct WaitGuard<'a>(&'a TaskTrackerInner);

impl Drop for WaitGuard<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        // SAFETY: `WaitGuard` currently holds `self.0.lock`.
        unsafe { self.0.lock.unlock() };
    }
}

impl TaskTrackerInner {
    #[inline]
    fn alloc() -> NonNull<Self> {
        // Modeled atomics and the lock belong to a single Loom execution.
        #[cfg(not(all(test, ruio_loom)))]
        {
            // SAFETY: `LocalPool::pop` is non-reentrant and touches only TLS state.
            let pooled = TRACKER_POOL
                .try_with(|pool| unsafe { (*pool.get()).pop() })
                .ok()
                .flatten();
            if let Some(ptr) = pooled {
                // SAFETY: Uniquely owned pooled block from thread-local freelist.
                let inner = unsafe { ptr.as_ref() };
                inner.refs.store(1, Ordering::Relaxed);
                inner.state.store(0, Ordering::Relaxed);
                inner.wait_state.store(0, Ordering::Relaxed);
                // SAFETY: Uniquely owned pooled block; reset `waiters_head` before publication.
                unsafe { *inner.waiters_head.get() = None };
                return ptr;
            }
        }
        NonNull::from(Box::leak(Box::new(Self {
            refs: AtomicUsize::new(1),
            state: AtomicU64::new(0),
            wait_state: AtomicU64::new(0),
            waiters_head: UnsafeCell::new(None),
            lock: RawWaitLock::new(),
            #[cfg(all(test, ruio_loom))]
            _allocation: loom::alloc::Track::new(()),
        })))
    }

    #[inline(always)]
    fn lock(&self) -> WaitGuard<'_> {
        self.lock.lock();
        WaitGuard(self)
    }

    #[inline(always)]
    fn is_closed_and_empty(&self) -> bool {
        self.state.load(Ordering::Acquire) == CLOSED_BIT
    }

    #[inline]
    fn set_closed(&self) -> bool {
        let prev = self.state.fetch_or(CLOSED_BIT, Ordering::AcqRel);
        if prev == 0 {
            self.notify_now();
        }
        (prev & CLOSED_BIT) == 0
    }

    #[inline]
    fn set_open(&self) -> bool {
        let prev = self.state.fetch_and(!CLOSED_BIT, Ordering::AcqRel);
        (prev & CLOSED_BIT) != 0
    }

    #[cold]
    #[inline(never)]
    fn notify_now(&self) {
        // Synchronize with every prior `Release` task drop before bumping
        // `wait_state`'s epoch and checking `HAS_WAITERS` in a single `AcqRel`
        // atomic operation.
        let _ = self.state.load(Ordering::Acquire);
        let prev = self.wait_state.fetch_add(EPOCH_STEP, Ordering::AcqRel);
        if (prev & HAS_WAITERS) == 0 {
            return;
        }
        self.wake_waiters_locked();
    }

    #[cold]
    #[inline(never)]
    fn wake_waiters_locked(&self) {
        let guard = self.lock();
        // SAFETY: Holding `self.lock`.
        let head = unsafe { (*self.waiters_head.get()).take() };
        let Some(first) = head else {
            return;
        };
        self.wait_state.fetch_and(!HAS_WAITERS, Ordering::Relaxed);
        // SAFETY: Holding `self.lock`; sole owner of detached waiter chain,
        // and `first` stays live until its final `woken.store(1, Release)`.
        let first_waiter = unsafe { first.as_ref() };
        // SAFETY: `next` was initialized when parked; exclusive access under `self.lock`.
        let second = unsafe {
            first_waiter
                .next
                .get()
                .cast::<Option<NonNull<Waiter>>>()
                .read()
        };
        // SAFETY: `waker` was initialized when parked; moved out once before setting `woken = 1`.
        let first_waker = unsafe { first_waiter.waker.get().cast::<Waker>().read() };
        first_waiter.woken.store(1, Ordering::Release);
        if second.is_none() {
            drop(guard);
            first_waker.wake();
            return;
        }
        let mut batch = WakeBatch::new();
        batch.push(first_waker);
        let mut cur = second;
        while let Some(node) = cur {
            // SAFETY: Holding `self.lock`; sole owner of remaining detached
            // nodes, live until `woken.store(1, Release)`.
            let waiter = unsafe { node.as_ref() };
            // SAFETY: `next` was initialized when parked; exclusive access under `self.lock`.
            cur = unsafe { waiter.next.get().cast::<Option<NonNull<Waiter>>>().read() };
            // SAFETY: `waker` was initialized when parked; moved out once before setting `woken = 1`.
            let w = unsafe { waiter.waker.get().cast::<Waker>().read() };
            waiter.woken.store(1, Ordering::Release);
            batch.push(w);
        }
        drop(guard);
        batch.wake_all();
    }

    /// Push `node` onto the front of `waiters_head`.
    ///
    /// # Safety
    /// Caller holds `self.lock`; `node` is pinned and currently unlinked.
    #[inline]
    unsafe fn push_waiter_front(&self, node: NonNull<Waiter>) {
        // SAFETY: Exclusive access to `waiters_head` under `self.lock`.
        let head_slot = unsafe { &mut *self.waiters_head.get() };
        let head = *head_slot;
        // SAFETY: Caller guarantees `node` is pinned, initialized, and unlinked under `self.lock`.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Exclusive access to `waiter.prev` under `self.lock`.
        unsafe { (*waiter.prev.get()).write(None) };
        // SAFETY: Exclusive access to `waiter.next` under `self.lock`.
        unsafe { (*waiter.next.get()).write(head) };
        if let Some(h) = head {
            // SAFETY: `h` is linked in `waiters_head` and live while holding `self.lock`.
            let head_waiter = unsafe { h.as_ref() };
            // SAFETY: Exclusive access to `head_waiter.prev` under `self.lock`.
            unsafe { (*head_waiter.prev.get()).write(Some(node)) };
        }
        *head_slot = Some(node);
    }

    /// Remove `node` from `waiters_head` in O(1).
    ///
    /// # Safety
    /// Caller holds `self.lock` and verified `node` is currently linked.
    #[inline]
    unsafe fn remove_waiter(&self, node: NonNull<Waiter>) {
        // SAFETY: Caller guarantees `node` is live and linked under `self.lock`.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Exclusive access under `self.lock`; `prev` was initialized by `push_waiter_front`.
        let prev = unsafe { waiter.prev.get().cast::<Option<NonNull<Waiter>>>().read() };
        // SAFETY: Exclusive access under `self.lock`; `next` was initialized by `push_waiter_front`.
        let next = unsafe { waiter.next.get().cast::<Option<NonNull<Waiter>>>().read() };
        match prev {
            Some(pr) => {
                // SAFETY: `pr` is linked and live while holding `self.lock`.
                let prev_waiter = unsafe { pr.as_ref() };
                // SAFETY: Exclusive access to `prev_waiter.next` under `self.lock`.
                unsafe { (*prev_waiter.next.get()).write(next) };
            }
            None => {
                // SAFETY: Exclusive access to `waiters_head` under `self.lock`.
                unsafe { *self.waiters_head.get() = next };
            }
        }
        if let Some(nx) = next {
            // SAFETY: `nx` is linked and live while holding `self.lock`.
            let next_waiter = unsafe { nx.as_ref() };
            // SAFETY: Exclusive access to `next_waiter.prev` under `self.lock`.
            unsafe { (*next_waiter.prev.get()).write(prev) };
        }
    }
}

#[cold]
#[inline(never)]
fn abort_overflow() -> ! {
    std::process::abort();
}

#[cold]
#[inline(never)]
fn drop_inner_slow(ptr: NonNull<TaskTrackerInner>) {
    fence(Ordering::Acquire);
    #[cfg(not(all(test, ruio_loom)))]
    if let Ok(Ok(())) = TRACKER_POOL.try_with(|pool| {
        // SAFETY: Caller verified `refs` reached 0 and the acquire fence pairs
        // with the prior release decrements. `LocalPool::push` is non-reentrant.
        unsafe { (*pool.get()).push(ptr) }
    }) {
        return;
    }
    // SAFETY: The final reference owns the allocation, not retained by a pool.
    unsafe { drop(Box::from_raw(ptr.as_ptr())) };
}

/// Tracks spawned tasks or futures and waits until the tracker is both closed
/// and empty.
///
/// Dropping a `TaskTracker` does not abort tracked tasks, completed tasks free
/// their memory immediately without calling `join_next`, and insertion takes
/// `&self` rather than `&mut self`.
#[repr(transparent)]
pub struct TaskTracker {
    inner: NonNull<TaskTrackerInner>,
}

// SAFETY: `TaskTrackerInner` is `Send + Sync` and every `TaskTracker` owns one
// `refs` count keeping `inner` alive.
unsafe impl Send for TaskTracker {}
// SAFETY: `TaskTrackerInner` is `Send + Sync` and every `TaskTracker` owns one
// `refs` count keeping `inner` alive.
unsafe impl Sync for TaskTracker {}
impl UnwindSafe for TaskTracker {}
impl RefUnwindSafe for TaskTracker {}

impl TaskTracker {
    #[inline(always)]
    fn inner(&self) -> &TaskTrackerInner {
        // SAFETY: Owning handle (or live token) keeps `self.inner` alive.
        unsafe { self.inner.as_ref() }
    }

    /// Creates a new open `TaskTracker`.
    #[inline]
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: TaskTrackerInner::alloc(),
        }
    }

    /// Waits until this `TaskTracker` is both closed and empty.
    ///
    /// Completes immediately if already closed and empty. Creating the future
    /// captures the tracker's epoch prior to checking state, so brief
    /// closed-and-empty transitions before the first poll still resolve this
    /// future (ABA-resistant). Cancel safe.
    #[inline]
    pub fn wait(&self) -> TaskTrackerWaitFuture<'_> {
        let inner = self.inner();
        // Capture `epoch` before testing `state`: any closed-and-empty
        // transition after `is_closed_and_empty()` returns false bumps
        // `wait_state`'s epoch, so `poll()` never needs to touch `state` again.
        let epoch = inner.wait_state.load(Ordering::Acquire) & !HAS_WAITERS;
        let stage = if inner.is_closed_and_empty() {
            STAGE_DONE
        } else {
            STAGE_INIT
        };
        TaskTrackerWaitFuture {
            inner,
            epoch,
            stage,
            #[cfg(not(all(test, ruio_loom)))]
            waiter: MaybeUninit::uninit(),
            #[cfg(all(test, ruio_loom))]
            waiter: Waiter::new(),
        }
    }

    /// Closes this `TaskTracker`, allowing [`wait`](Self::wait) futures to
    /// complete once empty. Returns `true` if this call transitioned the
    /// tracker from open to closed.
    #[inline]
    pub fn close(&self) -> bool {
        self.inner().set_closed()
    }

    /// Reopens this `TaskTracker`, preventing [`wait`](Self::wait) futures from
    /// completing even when empty. Returns `true` if this call transitioned the
    /// tracker from closed to open.
    #[inline]
    pub fn reopen(&self) -> bool {
        self.inner().set_open()
    }

    /// Returns `true` if this `TaskTracker` is currently closed.
    #[inline]
    #[must_use]
    pub fn is_closed(&self) -> bool {
        (self.inner().state.load(Ordering::Acquire) & CLOSED_BIT) != 0
    }

    /// Returns the number of active tasks currently tracked.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        (self.inner().state.load(Ordering::Acquire) >> 1) as usize
    }

    /// Returns `true` if no tasks are currently tracked.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner().state.load(Ordering::Acquire) <= CLOSED_BIT
    }

    /// Wraps `future` so it counts as a tracked task until dropped.
    #[inline]
    pub fn track_future<F: Future>(&self, future: F) -> TrackedFuture<F> {
        TrackedFuture {
            future,
            token: self.token(),
        }
    }

    /// Creates a [`TaskTrackerToken`] representing one tracked task.
    #[inline]
    pub fn token(&self) -> TaskTrackerToken {
        let inner = self.inner();
        let prev = inner.state.fetch_add(TASK_ONE, Ordering::Relaxed);
        // `prev <= CLOSED_BIT` iff `tasks == 0` (single compare, no bitmask).
        if prev <= CLOSED_BIT {
            // Transitioned `tasks: 0 -> 1`; acquire the task-group ref before
            // returning the token (`&self` guarantees `refs >= 1` throughout).
            inner.refs.fetch_add(1, Ordering::Relaxed);
        }
        TaskTrackerToken {
            task_tracker: ManuallyDrop::new(TaskTracker { inner: self.inner }),
        }
    }

    /// Returns `true` if both trackers share the same underlying state.
    #[inline]
    #[must_use]
    pub fn ptr_eq(left: &Self, right: &Self) -> bool {
        left.inner == right.inner
    }
}

impl Default for TaskTracker {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for TaskTracker {
    #[inline]
    fn clone(&self) -> Self {
        let prev = self.inner().refs.fetch_add(1, Ordering::Relaxed);
        if prev >= MAX_REFS {
            abort_overflow();
        }
        Self { inner: self.inner }
    }
}

impl Drop for TaskTracker {
    #[inline]
    fn drop(&mut self) {
        if self.inner().refs.fetch_sub(1, Ordering::Release) == 1 {
            drop_inner_slow(self.inner);
        }
    }
}

fn debug_inner(inner: &TaskTrackerInner, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let state = inner.state.load(Ordering::Acquire);
    let is_closed = (state & CLOSED_BIT) != 0;
    let len = state >> 1;

    f.debug_struct("TaskTracker")
        .field("len", &len)
        .field("is_closed", &is_closed)
        .field("inner", &(inner as *const TaskTrackerInner))
        .finish()
}

impl fmt::Debug for TaskTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        debug_inner(self.inner(), f)
    }
}

/// Represents a task tracked by a [`TaskTracker`]. Dropping the token decrements
/// the active count and wakes [`TaskTracker::wait`] if the tracker is closed and
/// empty.
#[must_use]
#[repr(transparent)]
pub struct TaskTrackerToken {
    task_tracker: ManuallyDrop<TaskTracker>,
}

impl fmt::Debug for TaskTrackerToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskTrackerToken")
            .field("task_tracker", &*self.task_tracker)
            .finish()
    }
}

impl TaskTrackerToken {
    /// Returns the [`TaskTracker`] associated with this token.
    #[inline]
    #[must_use]
    pub fn task_tracker(&self) -> &TaskTracker {
        &self.task_tracker
    }
}

impl Clone for TaskTrackerToken {
    #[inline]
    fn clone(&self) -> Self {
        // `&self` guarantees `tasks >= 1`, so the task-group ref is already
        // held and cloning only increments `state`.
        let prev = self
            .task_tracker
            .inner()
            .state
            .fetch_add(TASK_ONE, Ordering::Relaxed);
        debug_assert!((prev & TASK_MASK) >= TASK_ONE);
        Self {
            task_tracker: ManuallyDrop::new(TaskTracker {
                inner: self.task_tracker.inner,
            }),
        }
    }
}

impl Drop for TaskTrackerToken {
    #[inline]
    fn drop(&mut self) {
        let inner = self.task_tracker.inner();
        let prev = inner.state.fetch_sub(TASK_ONE, Ordering::Release);
        // Since `self` held a task count (`prev >= TASK_ONE`), `prev <= 3` iff
        // this was the last active task (`1 -> 0`).
        if prev <= (TASK_ONE | CLOSED_BIT) {
            if (prev & CLOSED_BIT) != 0 {
                inner.notify_now();
            }
            if inner.refs.fetch_sub(1, Ordering::Release) == 1 {
                drop_inner_slow(self.task_tracker.inner);
            }
        }
    }
}

/// A future tracked as a task by a [`TaskTracker`].
///
/// The task remains tracked until this future is dropped, not merely when
/// `poll` returns `Poll::Ready`.
#[must_use = "futures do nothing unless polled"]
pub struct TrackedFuture<F> {
    future: F,
    token: TaskTrackerToken,
}

impl<F: Future> Future for TrackedFuture<F> {
    type Output = F::Output;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        // SAFETY: `TrackedFuture` never moves `future` after pinning and has
        // no custom `Drop` that could invalidate pin invariants.
        let future = unsafe { self.map_unchecked_mut(|this| &mut this.future) };
        future.poll(cx)
    }
}

impl<F: fmt::Debug> fmt::Debug for TrackedFuture<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrackedFuture")
            .field("future", &self.future)
            .field("task_tracker", self.token.task_tracker())
            .finish()
    }
}

/// A future returned by [`TaskTracker::wait`] that completes once the tracker
/// is both closed and empty.
#[must_use = "futures do nothing unless polled"]
pub struct TaskTrackerWaitFuture<'a> {
    inner: &'a TaskTrackerInner,
    epoch: u64,
    stage: u8,
    #[cfg(not(all(test, ruio_loom)))]
    waiter: MaybeUninit<Waiter>,
    // Let Rust drop the modeled atomic even if the waiter was never linked.
    #[cfg(all(test, ruio_loom))]
    waiter: Waiter,
}

impl Future for TaskTrackerWaitFuture<'_> {
    type Output = ();

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: `self` is pinned; `waiter` is projected via raw pointer only.
        let this = unsafe { Pin::into_inner_unchecked(self) as *mut Self };
        // SAFETY: `stage` is not pinned and disjoint from all other fields of `this`.
        let stage = unsafe { &mut (*this).stage };
        if *stage == STAGE_DONE {
            return Poll::Ready(());
        }

        // SAFETY: `inner` is not pinned and disjoint from `stage` and `waiter`.
        let inner = unsafe { (*this).inner };
        // SAFETY: `this` is valid for the duration of `poll`.
        let waiter_ptr = unsafe { addr_of!((*this).waiter) }
            .cast::<Waiter>()
            .cast_mut();
        // SAFETY: `waiter_ptr` points to the `waiter` field of live `this`.
        let waiter = unsafe { NonNull::new_unchecked(waiter_ptr) };
        if *stage == STAGE_INIT {
            // SAFETY: `epoch` is not pinned and disjoint from `stage` and `waiter`.
            let epoch = unsafe { (*this).epoch };
            if (inner.wait_state.load(Ordering::Acquire) & !HAS_WAITERS) != epoch {
                *stage = STAGE_DONE;
                return Poll::Ready(());
            }

            // Clone outside `inner.lock` so arbitrary waker code never runs
            // while holding the wait lock.
            let cloned = cx.waker().clone();
            let guard = inner.lock();
            // SAFETY: Holding `inner.lock` grants exclusive access to `waiters_head`.
            let head_empty = unsafe { (*inner.waiters_head.get()).is_none() };
            let ws_prev = if head_empty {
                // Single `AcqRel` RMW on `wait_state` establishes a total
                // order with `notify_now()`'s `fetch_add(EPOCH_STEP, AcqRel)`.
                inner.wait_state.fetch_or(HAS_WAITERS, Ordering::AcqRel)
            } else {
                inner.wait_state.load(Ordering::Acquire)
            };
            if (ws_prev & !HAS_WAITERS) != epoch {
                if head_empty {
                    inner.wait_state.fetch_and(!HAS_WAITERS, Ordering::Relaxed);
                }
                drop(guard);
                drop(cloned);
                *stage = STAGE_DONE;
                return Poll::Ready(());
            }
            // SAFETY: In the native path the waiter slot is still uninitialized.
            #[cfg(not(all(test, ruio_loom)))]
            unsafe {
                waiter_ptr.write(Waiter::new());
            }
            // SAFETY: The waiter is initialized and pinned for this poll.
            let waiter_ref = unsafe { waiter.as_ref() };
            // SAFETY: Holding `inner.lock` and `waiter` is unlinked; exclusive access to `waker`.
            unsafe { (*waiter_ref.waker.get()).write(cloned) };
            // SAFETY: Holding `inner.lock`; `waiter` is pinned, initialized, and unlinked.
            unsafe { inner.push_waiter_front(waiter) };
            *stage = STAGE_PARKED;
            return Poll::Pending;
        }

        // `STAGE_PARKED`: lock-free check for wake or unchanged waker.
        // SAFETY: `stage == STAGE_PARKED` guarantees `waiter` is initialized
        // and pinned for this poll.
        let waiter_ref = unsafe { waiter.as_ref() };
        if waiter_ref.woken.load(Ordering::Acquire) != 0 {
            *stage = STAGE_DONE;
            return Poll::Ready(());
        }
        let waker_ptr = waiter_ref.waker.get().cast::<Waker>().cast_const();
        // SAFETY: We initialized `waker`, keep `waiter` alive, and `notify_now()`
        // only reads `waker` by value without mutating its memory.
        if unsafe { waker_eq(waker_ptr, cx.waker()) } {
            return Poll::Pending;
        }

        // Waker changed while parked: swap under `inner.lock`.
        let fresh = cx.waker().clone();
        let old = {
            let _guard = inner.lock();
            if waiter_ref.woken.load(Ordering::Relaxed) != 0 {
                drop(_guard);
                drop(fresh);
                *stage = STAGE_DONE;
                return Poll::Ready(());
            }
            let slot = waiter_ref.waker.get();
            // SAFETY: Holding `inner.lock` with `woken == 0`; `waker` is initialized.
            let prev = unsafe { slot.cast::<Waker>().read() };
            // SAFETY: Holding `inner.lock` with `woken == 0`; exclusive access to `waker`.
            unsafe { (*slot).write(fresh) };
            prev
        };
        drop(old);
        Poll::Pending
    }
}

impl Drop for TaskTrackerWaitFuture<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.stage != STAGE_PARKED {
            return;
        }
        // SAFETY: `stage == STAGE_PARKED` guarantees `self.waiter` was
        // initialized during `STAGE_INIT -> STAGE_PARKED`.
        #[cfg(not(all(test, ruio_loom)))]
        let waiter_ref = unsafe { self.waiter.assume_init_ref() };
        #[cfg(all(test, ruio_loom))]
        let waiter_ref = &self.waiter;
        // Lock-free drop when `notify_now()` already unlinked and woke us.
        if waiter_ref.woken.load(Ordering::Acquire) != 0 {
            return;
        }
        let waiter = NonNull::from(waiter_ref);
        let inner = self.inner;
        let old_waker = {
            let _guard = inner.lock();
            if waiter_ref.woken.load(Ordering::Relaxed) != 0 {
                None
            } else {
                // SAFETY: Holding `inner.lock` with `woken == 0`; `waiter` is still linked.
                unsafe { inner.remove_waiter(waiter) };
                // SAFETY: Holding `inner.lock` grants exclusive access to `waiters_head`.
                let head_empty = unsafe { (*inner.waiters_head.get()).is_none() };
                if head_empty {
                    inner.wait_state.fetch_and(!HAS_WAITERS, Ordering::Release);
                }
                // SAFETY: Holding `inner.lock` with `woken == 0`; `waiter` is
                // unlinked and owns its initialized `waker`.
                Some(unsafe { waiter_ref.waker.get().cast::<Waker>().read() })
            }
        };
        drop(old_waker);
    }
}

impl fmt::Debug for TaskTrackerWaitFuture<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct Helper<'a>(&'a TaskTrackerInner);

        impl fmt::Debug for Helper<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                debug_inner(self.0, f)
            }
        }

        let inner = (self.stage != STAGE_DONE).then_some(Helper(self.inner));
        f.debug_struct("TaskTrackerWaitFuture")
            .field("task_tracker", &inner)
            .finish_non_exhaustive()
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom)))]
mod tests;
