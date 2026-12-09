//! Asynchronous write-preferring reader-writer lock.
//!
//! Drop-in replacement for `tokio::sync::RwLock` ([`RwLock`],
//! [`RwLockReadGuard`], [`RwLockWriteGuard`], [`RwLockMappedWriteGuard`],
//! [`OwnedRwLockReadGuard`], [`OwnedRwLockWriteGuard`],
//! [`OwnedRwLockMappedWriteGuard`]):
//!
//! - Uses a dedicated 32-byte header packing `WRITE_LOCKED` (bit `0`),
//!   `HAS_WAITERS` (bit `1`), and active reader count (bits `2..`) into a
//!   single `AtomicU64` alongside `max_readers` and a 1-byte spinlock FIFO
//!   waitlist (zero heap allocations, `const fn const_new`).
//! - Concurrent readers acquire via a single lock-free `fetch_add(READER_ONE,
//!   Acquire)` and **drop via a single lock-free `fetch_sub(READER_ONE,
//!   Release)`** without CAS retry loops or touching the waitlist lock unless
//!   a queued writer or `max_readers` cap awaits.
//! - Uncontended `write`, write-guard `Drop`, and `downgrade` each complete
//!   with a single atomic CAS and zero waitlist lock acquisitions.
//! - Queued writers block new readers via `HAS_WAITERS` (writer fairness),
//!   while write releases and downgrades wake consecutive front readers in one
//!   batched lock acquisition outside the spinlock.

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
use crate::sync::lock::RawWaitLock;

const DEFAULT_MAX_READERS: u32 = u32::MAX >> 3;

const WRITE_LOCKED: u64 = 1 << 0;
const HAS_WAITERS: u64 = 1 << 1;
const READER_SHIFT: u32 = 2;
const READER_ONE: u64 = 1 << READER_SHIFT;

const KIND_READ: u8 = 0;
const KIND_WRITE: u8 = 1;

const STAGE_INIT: u8 = 0;
// Only a parked future owns an initialized waiter; a granted future owns just the reservation.
const STAGE_PARKED: u8 = 1;
const STAGE_GRANTED: u8 = 2;
const STAGE_DONE: u8 = 3;

struct Waiter {
    kind: u8,
    /// `0` while queued, `1` once access has been granted and unlinked.
    granted: AtomicU8,
    has_waker: UnsafeCell<bool>,
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<Option<NonNull<Waiter>>>,
    next: UnsafeCell<Option<NonNull<Waiter>>>,
    _pin: PhantomPinned,
}

// SAFETY: `granted` is atomic; `kind` is immutable while linked; `has_waker`,
// `waker`, `prev`, and `next` are mutated exclusively under `wait_lock`.
unsafe impl Send for Waiter {}
// SAFETY: `granted` is atomic; `kind` is immutable while linked; all other fields
// are synchronized by `wait_lock` (and read-only `waker_eq` while parked).
unsafe impl Sync for Waiter {}

struct WaitQueue {
    head: Option<NonNull<Waiter>>,
    tail: Option<NonNull<Waiter>>,
}

// SAFETY: Access to `WaitQueue` and its linked nodes is synchronized by `wait_lock`.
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
    /// Caller holds `wait_lock` and `node` is pinned and unlinked.
    #[inline]
    unsafe fn push_back(&mut self, node: NonNull<Waiter>) {
        // SAFETY: Caller holds `wait_lock` and `node` is an initialized, pinned `Waiter`.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `waiter.prev`.
        unsafe { *waiter.prev.get() = self.tail };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `waiter.next`.
        unsafe { *waiter.next.get() = None };
        if let Some(tail) = self.tail {
            // SAFETY: Caller holds `wait_lock` and `tail` is a linked, initialized `Waiter`.
            let tail_waiter = unsafe { tail.as_ref() };
            // SAFETY: Caller holds `wait_lock`, granting exclusive access to `tail_waiter.next`.
            unsafe { *tail_waiter.next.get() = Some(node) };
        } else {
            self.head = Some(node);
        }
        self.tail = Some(node);
    }

    /// Pop the front waiter from the FIFO queue.
    ///
    /// # Safety
    /// Caller holds `wait_lock`.
    #[inline]
    unsafe fn pop_front(&mut self) -> Option<NonNull<Waiter>> {
        let head = self.head?;
        // SAFETY: Caller holds `wait_lock` and `head` is a linked, initialized `Waiter`.
        let head_waiter = unsafe { head.as_ref() };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `head_waiter.next`.
        let next = unsafe { (*head_waiter.next.get()).take() };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `head_waiter.prev`.
        unsafe { *head_waiter.prev.get() = None };
        self.head = next;
        match next {
            Some(n) => {
                // SAFETY: Caller holds `wait_lock` and `n` is a linked, initialized `Waiter`.
                let next_waiter = unsafe { n.as_ref() };
                // SAFETY: Caller holds `wait_lock`, granting exclusive access to `next_waiter.prev`.
                unsafe { *next_waiter.prev.get() = None };
            }
            None => self.tail = None,
        }
        Some(head)
    }

    /// Unlink `node` from anywhere in the queue.
    ///
    /// # Safety
    /// Caller holds `wait_lock` and `node` is linked in `self`.
    #[inline]
    unsafe fn remove(&mut self, node: NonNull<Waiter>) {
        // SAFETY: Caller holds `wait_lock` and `node` is a linked, initialized `Waiter`.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `waiter.prev`.
        let prev = unsafe { (*waiter.prev.get()).take() };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `waiter.next`.
        let next = unsafe { (*waiter.next.get()).take() };
        match prev {
            Some(pr) => {
                // SAFETY: Caller holds `wait_lock` and `pr` is a linked, initialized `Waiter`.
                let prev_waiter = unsafe { pr.as_ref() };
                // SAFETY: Caller holds `wait_lock`, granting exclusive access to `prev_waiter.next`.
                unsafe { *prev_waiter.next.get() = next };
            }
            None => self.head = next,
        }
        match next {
            Some(nx) => {
                // SAFETY: Caller holds `wait_lock` and `nx` is a linked, initialized `Waiter`.
                let next_waiter = unsafe { nx.as_ref() };
                // SAFETY: Caller holds `wait_lock`, granting exclusive access to `next_waiter.prev`.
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
    wait_lock: RawWaitLock,
    waiters: UnsafeCell<WaitQueue>,
}

// SAFETY: `state` and `wait_lock` are atomic; `max_readers` is immutable;
// `waiters` is guarded by `wait_lock`.
unsafe impl Send for RwLockCore {}
// SAFETY: `state` and `wait_lock` are atomic; `max_readers` is immutable;
// `waiters` is synchronized by `wait_lock`.
unsafe impl Sync for RwLockCore {}
impl std::panic::UnwindSafe for RwLockCore {}
impl std::panic::RefUnwindSafe for RwLockCore {}

struct WaitGuard<'a>(&'a RwLockCore);

impl Deref for WaitGuard<'_> {
    type Target = WaitQueue;

    #[inline(always)]
    fn deref(&self) -> &WaitQueue {
        // SAFETY: Holding `WaitGuard` grants exclusive access to `waiters`.
        unsafe { &*self.0.waiters.get() }
    }
}

impl DerefMut for WaitGuard<'_> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut WaitQueue {
        // SAFETY: Holding `WaitGuard` grants exclusive access to `waiters`.
        unsafe { &mut *self.0.waiters.get() }
    }
}

impl Drop for WaitGuard<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        // SAFETY: `WaitGuard` currently holds `wait_lock`.
        unsafe { self.0.wait_lock.unlock() };
    }
}

#[inline]
fn push_waker(single: &mut Option<Waker>, batch: &mut Option<WakeBatch>, waker: Waker) {
    if let Some(b) = batch.as_mut() {
        b.push(waker);
    } else if let Some(first) = single.take() {
        let mut b = WakeBatch::new();
        b.push(first);
        b.push(waker);
        *batch = Some(b);
    } else {
        *single = Some(waker);
    }
}

#[inline]
fn wake_collected(single: Option<Waker>, batch: Option<WakeBatch>) {
    if let Some(b) = batch {
        b.wake_all();
    } else if let Some(w) = single {
        w.wake();
    }
}

/// Extract the stored waker from a popped `node` and mark `granted = 1` with
/// `Release` as the final access to `node`.
///
/// # Safety
/// Caller holds `wait_lock` and has already unlinked `node`.
#[inline]
unsafe fn finish_waiter(node: NonNull<Waiter>) -> Option<Waker> {
    // SAFETY: Caller holds `wait_lock` and `node` is an initialized, pinned `Waiter`
    // that remains alive until the final `Release` store to `granted`.
    let waiter = unsafe { node.as_ref() };
    // SAFETY: Exclusive access to unlinked `node` under `wait_lock`.
    unsafe { *waiter.prev.get() = None };
    // SAFETY: Exclusive access to unlinked `node` under `wait_lock`.
    unsafe { *waiter.next.get() = None };
    // SAFETY: Exclusive access to unlinked `node` under `wait_lock`.
    let has_waker = unsafe { *waiter.has_waker.get() };
    let w = if has_waker {
        // SAFETY: Exclusive access to unlinked `node` under `wait_lock`.
        unsafe { *waiter.has_waker.get() = false };
        // SAFETY: `has_waker` was `true`, so `waker` holds an initialized `Waker`
        // and we have cleared `has_waker` under `wait_lock`.
        Some(unsafe { waiter.waker.get().cast::<Waker>().read() })
    } else {
        None
    };
    waiter.granted.store(1, Ordering::Release);
    w
}

/// Count up to `limit` consecutive `KIND_READ` nodes starting from `head`,
/// returning `(count, has_more_waiters_after_count)`.
///
/// # Safety
/// Caller holds `wait_lock`.
#[inline]
unsafe fn count_front_readers(mut cur: Option<NonNull<Waiter>>, limit: u64) -> (u64, bool) {
    let mut count = 0u64;
    while count < limit {
        let Some(node) = cur else {
            return (count, false);
        };
        // SAFETY: Caller holds `wait_lock`; linked nodes are initialized and valid.
        let waiter = unsafe { node.as_ref() };
        if waiter.kind != KIND_READ {
            return (count, true);
        }
        count += 1;
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `waiter.next`.
        cur = unsafe { *waiter.next.get() };
    }
    (count, cur.is_some())
}

impl RwLockCore {
    crate::sync::const_fn! {
        #[inline]
        const fn new(max_readers: u32) -> Self {
            Self {
                state: AtomicU64::new(0),
                max_readers,
                wait_lock: RawWaitLock::new(),
                waiters: UnsafeCell::new(WaitQueue::new()),
            }
        }
    }

    #[inline(always)]
    fn lock_waiters(&self) -> WaitGuard<'_> {
        self.wait_lock.lock();
        WaitGuard(self)
    }

    #[inline(always)]
    fn try_read(&self) -> bool {
        let prev = self.state.fetch_add(READER_ONE, Ordering::Acquire);
        if (prev & (WRITE_LOCKED | HAS_WAITERS)) == 0
            && (prev >> READER_SHIFT) < self.max_readers as u64
        {
            return true;
        }
        self.unlock_read_rollback();
        false
    }

    #[cold]
    #[inline(never)]
    fn unlock_read_rollback(&self) {
        let prev = self.state.fetch_sub(READER_ONE, Ordering::Release);
        if (prev & WRITE_LOCKED) == 0 && (prev & HAS_WAITERS) != 0 {
            let remaining = (prev >> READER_SHIFT) - 1;
            if remaining == 0 || remaining == (self.max_readers as u64).saturating_sub(1) {
                self.unlock_read_slow();
            }
        }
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
        if (prev & HAS_WAITERS) != 0 {
            let remaining = (prev >> READER_SHIFT) - 1;
            if remaining == 0 || remaining == (self.max_readers as u64).saturating_sub(1) {
                self.unlock_read_slow();
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn unlock_read_slow(&self) {
        let q = self.lock_waiters();
        self.wake_waiters_locked(q);
    }

    #[inline(always)]
    fn unlock_write(&self) {
        if self
            .state
            .compare_exchange(WRITE_LOCKED, 0, Ordering::Release, Ordering::Relaxed)
            .is_ok()
        {
            return;
        }
        self.unlock_write_slow();
    }

    #[cold]
    #[inline(never)]
    fn unlock_write_slow(&self) {
        let mut q = self.lock_waiters();
        let Some(head) = q.head else {
            // Preserve any transient speculative reader increment currently rolling back.
            self.state
                .fetch_and(!(WRITE_LOCKED | HAS_WAITERS), Ordering::Release);
            return;
        };

        // SAFETY: We hold `wait_lock`; `head` is valid.
        let head_kind = unsafe { (*head.as_ptr()).kind };
        if head_kind == KIND_WRITE {
            // Direct writer-to-writer handoff.
            // SAFETY: We hold `wait_lock`.
            let popped = unsafe { q.pop_front() };
            // SAFETY: `q.head` was `Some(head)` above while holding `wait_lock`.
            let node = unsafe { popped.unwrap_unchecked() };
            if q.is_empty() {
                self.state.fetch_and(!HAS_WAITERS, Ordering::Relaxed);
            }
            // SAFETY: We hold `wait_lock` and `node` was just unlinked from `q`.
            let waker = unsafe { finish_waiter(node) };
            drop(q);
            if let Some(w) = waker {
                w.wake();
            }
            return;
        }

        // Front waiter is a reader: wake up to `max_readers` consecutive front readers.
        // SAFETY: We hold `wait_lock`.
        let (count, more_waiters) = unsafe { count_front_readers(q.head, self.max_readers as u64) };
        let clear_mask = WRITE_LOCKED | if more_waiters { 0 } else { HAS_WAITERS };
        let mut cur = self.state.load(Ordering::Relaxed);
        loop {
            let next = (cur & !clear_mask) + (count << READER_SHIFT);
            match self
                .state
                .compare_exchange_weak(cur, next, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }

        let mut single_waker = None;
        let mut batch = None;
        for _ in 0..count {
            // SAFETY: We hold `wait_lock`.
            let popped = unsafe { q.pop_front() };
            // SAFETY: `count` consecutive front readers exist in `q`.
            let node = unsafe { popped.unwrap_unchecked() };
            // SAFETY: We hold `wait_lock` and `node` was just unlinked from `q`.
            if let Some(w) = unsafe { finish_waiter(node) } {
                push_waker(&mut single_waker, &mut batch, w);
            }
        }
        drop(q);
        wake_collected(single_waker, batch);
    }

    #[inline(always)]
    fn downgrade(&self) {
        assert!(
            self.max_readers >= 1,
            "cannot downgrade RwLock with max_readers == 0"
        );
        if self
            .state
            .compare_exchange(
                WRITE_LOCKED,
                READER_ONE,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok()
        {
            return;
        }
        self.downgrade_slow();
    }

    #[cold]
    #[inline(never)]
    fn downgrade_slow(&self) {
        let mut q = self.lock_waiters();
        let avail = (self.max_readers as u64) - 1;
        // SAFETY: We hold `wait_lock`.
        let (count, more_waiters) = unsafe { count_front_readers(q.head, avail) };
        let total_readers = 1 + count;
        let clear_mask = WRITE_LOCKED | if more_waiters { 0 } else { HAS_WAITERS };
        let mut cur = self.state.load(Ordering::Relaxed);
        loop {
            let next = (cur & !clear_mask) + (total_readers << READER_SHIFT);
            match self
                .state
                .compare_exchange_weak(cur, next, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }

        let mut single_waker = None;
        let mut batch = None;
        for _ in 0..count {
            // SAFETY: We hold `wait_lock`.
            let popped = unsafe { q.pop_front() };
            // SAFETY: `count` consecutive front readers exist in `q`.
            let node = unsafe { popped.unwrap_unchecked() };
            // SAFETY: We hold `wait_lock` and `node` was just unlinked from `q`.
            if let Some(w) = unsafe { finish_waiter(node) } {
                push_waker(&mut single_waker, &mut batch, w);
            }
        }
        drop(q);
        wake_collected(single_waker, batch);
    }

    fn wake_waiters_locked(&self, mut q: WaitGuard<'_>) {
        let mut single_waker = None;
        let mut batch = None;

        loop {
            let Some(head) = q.head else {
                self.state.fetch_and(!HAS_WAITERS, Ordering::Release);
                break;
            };
            // SAFETY: We hold `wait_lock`; `head` is a linked, initialized `Waiter`.
            let head_waiter = unsafe { head.as_ref() };
            if head_waiter.kind == KIND_WRITE {
                let cur = self.state.load(Ordering::Acquire);
                if (cur & !HAS_WAITERS) != 0 {
                    break;
                }
                // SAFETY: We hold `wait_lock`, granting exclusive access to `head_waiter.next`.
                let more_waiters = unsafe { (*head_waiter.next.get()).is_some() };
                let next_state = WRITE_LOCKED | if more_waiters { HAS_WAITERS } else { 0 };
                if self
                    .state
                    .compare_exchange(cur, next_state, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    continue;
                }
                // SAFETY: We hold `wait_lock`.
                let popped = unsafe { q.pop_front() };
                // SAFETY: `q.head` was `Some(head)` above while holding `wait_lock`.
                let node = unsafe { popped.unwrap_unchecked() };
                // SAFETY: We hold `wait_lock` and `node` was just unlinked from `q`.
                if let Some(w) = unsafe { finish_waiter(node) } {
                    push_waker(&mut single_waker, &mut batch, w);
                }
                break;
            }

            // Front waiter is `KIND_READ`.
            let cur = self.state.load(Ordering::Acquire);
            if (cur & WRITE_LOCKED) != 0 {
                break;
            }
            let active = cur >> READER_SHIFT;
            let avail = (self.max_readers as u64).saturating_sub(active);
            if avail == 0 {
                break;
            }
            // SAFETY: We hold `wait_lock`.
            let (count, more_waiters) = unsafe { count_front_readers(q.head, avail) };
            debug_assert!(count > 0);
            let mut next_state = cur + (count << READER_SHIFT);
            if !more_waiters {
                next_state &= !HAS_WAITERS;
            }
            if self
                .state
                .compare_exchange(cur, next_state, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                continue;
            }
            for _ in 0..count {
                // SAFETY: We hold `wait_lock`.
                let popped = unsafe { q.pop_front() };
                // SAFETY: `count` consecutive front readers exist in `q`.
                let node = unsafe { popped.unwrap_unchecked() };
                // SAFETY: We hold `wait_lock` and `node` was just unlinked from `q`.
                if let Some(w) = unsafe { finish_waiter(node) } {
                    push_waker(&mut single_waker, &mut batch, w);
                }
            }
            if !more_waiters {
                break;
            }
        }

        drop(q);
        wake_collected(single_waker, batch);
    }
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
        if kind == KIND_READ {
            let coop = ready!(crate::coop::poll_proceed(cx));
            if core.try_read() {
                coop.made_progress();
                *stage = STAGE_DONE;
                return Poll::Ready(());
            }
        } else if core.state.load(Ordering::Relaxed) == 0 {
            let coop = ready!(crate::coop::poll_proceed(cx));
            if core.try_write() {
                coop.made_progress();
                *stage = STAGE_DONE;
                return Poll::Ready(());
            }
        }
        // SAFETY: Caller guarantees `node` points to pinned waiter storage for this future.
        return unsafe { poll_wait_slow(core, kind, stage, node, cx) };
    }

    if *stage >= STAGE_GRANTED {
        assert!(
            *stage == STAGE_GRANTED,
            "RwLock future polled after completion"
        );
        let coop = ready!(crate::coop::poll_proceed(cx));
        coop.made_progress();
        *stage = STAGE_DONE;
        return Poll::Ready(());
    }

    // `STAGE_PARKED`
    // SAFETY: `node` is pinned, initialized while parked, and alive while polled.
    let waiter = unsafe { node.as_ref() };
    if waiter.granted.load(Ordering::Acquire) != 0 {
        // SAFETY: The release store to `granted` was the last access by the releaser.
        // The waker has been taken and the initialized waiter is now ours to drop.
        unsafe { node.as_ptr().drop_in_place() };
        *stage = STAGE_GRANTED;
        let coop = ready!(crate::coop::poll_proceed(cx));
        coop.made_progress();
        *stage = STAGE_DONE;
        return Poll::Ready(());
    }
    // Zero-lock same-waker re-poll.
    // SAFETY: While parked (`granted == 0`), `waker` is initialized and
    // releasers only perform read-only `ptr::read` under `wait_lock`.
    if unsafe { waker_eq(waiter.waker.get().cast::<Waker>().cast_const(), cx.waker()) } {
        return Poll::Pending;
    }
    // SAFETY: Caller guarantees `node` points to pinned, initialized waiter storage.
    unsafe { poll_wait_slow(core, kind, stage, node, cx) }
}

#[cold]
#[inline(never)]
unsafe fn poll_wait_slow(
    core: &RwLockCore,
    kind: u8,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    let p = node.as_ptr();
    if *stage == STAGE_PARKED {
        let cloned = cx.waker().clone();
        let guard = core.lock_waiters();
        // SAFETY: `node` is pinned, initialized while parked, and alive while polled.
        let waiter = unsafe { node.as_ref() };
        if waiter.granted.load(Ordering::Relaxed) != 0 {
            drop(guard);
            // SAFETY: The queue lock synchronizes with the releaser's last node access.
            // The waker has been taken and the initialized waiter is now ours to drop.
            unsafe { node.as_ptr().drop_in_place() };
            *stage = STAGE_GRANTED;
            drop(cloned);
            let coop = ready!(crate::coop::poll_proceed(cx));
            coop.made_progress();
            *stage = STAGE_DONE;
            return Poll::Ready(());
        }
        let waker_ptr = waiter.waker.get().cast::<Waker>();
        // SAFETY: Still queued under `wait_lock`; `waker` is initialized and exclusively accessed.
        let old = unsafe { waker_ptr.read() };
        // SAFETY: Still queued under `wait_lock`; write replacement waker into the vacated slot.
        unsafe { waker_ptr.write(cloned) };
        drop(guard);
        drop(old);
        return Poll::Pending;
    }

    // Park from `STAGE_INIT`: clone waker outside `wait_lock`.
    let cloned = cx.waker().clone();
    let mut q = core.lock_waiters();

    if q.is_empty() {
        let max = core.max_readers as u64;
        let mut cur = core.state.load(Ordering::Acquire);
        loop {
            if kind == KIND_READ {
                if (cur & WRITE_LOCKED) == 0 && (cur >> READER_SHIFT) < max {
                    let next = (cur + READER_ONE) & !HAS_WAITERS;
                    match core.state.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::Acquire,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            drop(q);
                            drop(cloned);
                            *stage = STAGE_GRANTED;
                            let coop = ready!(crate::coop::poll_proceed(cx));
                            coop.made_progress();
                            *stage = STAGE_DONE;
                            return Poll::Ready(());
                        }
                        Err(actual) => cur = actual,
                    }
                } else if (cur & HAS_WAITERS) != 0 {
                    break;
                } else {
                    match core.state.compare_exchange_weak(
                        cur,
                        cur | HAS_WAITERS,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => break,
                        Err(actual) => cur = actual,
                    }
                }
            } else if (cur & !HAS_WAITERS) == 0 {
                match core.state.compare_exchange_weak(
                    cur,
                    WRITE_LOCKED,
                    Ordering::Acquire,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        drop(q);
                        drop(cloned);
                        *stage = STAGE_GRANTED;
                        let coop = ready!(crate::coop::poll_proceed(cx));
                        coop.made_progress();
                        *stage = STAGE_DONE;
                        return Poll::Ready(());
                    }
                    Err(actual) => cur = actual,
                }
            } else if (cur & HAS_WAITERS) != 0 {
                break;
            } else {
                match core.state.compare_exchange_weak(
                    cur,
                    cur | HAS_WAITERS,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }
    }

    // SAFETY: `p` points to pinned, unlinked waiter storage owned by this future.
    unsafe {
        p.write(Waiter {
            kind,
            granted: AtomicU8::new(0),
            has_waker: UnsafeCell::new(true),
            waker: UnsafeCell::new(MaybeUninit::new(cloned)),
            prev: UnsafeCell::new(None),
            next: UnsafeCell::new(None),
            _pin: PhantomPinned,
        });
    }
    // SAFETY: We hold `wait_lock` and `node` is initialized, pinned, and unlinked.
    unsafe { q.push_back(node) };
    *stage = STAGE_PARKED;
    Poll::Pending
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
    if waiter.granted.load(Ordering::Acquire) != 0 {
        return false;
    }

    let mut q = core.lock_waiters();
    if waiter.granted.load(Ordering::Relaxed) != 0 {
        return false;
    }

    let was_head = q.head == Some(node);
    // SAFETY: We hold `wait_lock` and `node` is still linked in `q` while `granted == 0`.
    unsafe { q.remove(node) };
    // SAFETY: Exclusive access to unlinked `node` under `wait_lock`.
    let has_waker = unsafe { *waiter.has_waker.get() };
    let waker = if has_waker {
        // SAFETY: Exclusive access to unlinked `node` under `wait_lock`.
        unsafe { *waiter.has_waker.get() = false };
        // SAFETY: `has_waker` was `true`, so `waker` holds an initialized `Waker`.
        Some(unsafe { waiter.waker.get().cast::<Waker>().read() })
    } else {
        None
    };
    // SAFETY: We unlinked the node and took its waker while holding `wait_lock`.
    unsafe { node.as_ptr().drop_in_place() };
    if was_head || q.is_empty() {
        core.wake_waiters_locked(q);
    } else {
        drop(q);
    }
    drop(waker);
    true
}

/// Asynchronous write-preferring reader-writer lock.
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
            if (s & HAS_WAITERS) != 0 {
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
            if (s & HAS_WAITERS) != 0 {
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
        let core = &this.lock.core;
        core.downgrade();
        std::mem::forget(this);
        RwLockReadGuard {
            core,
            data,
            _marker: PhantomData,
        }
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
        let core = &this.lock.core;
        core.downgrade();
        std::mem::forget(this);
        Ok(RwLockReadGuard {
            core,
            data,
            _marker: PhantomData,
        })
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
        let core = &self.lock.core;
        core.downgrade();
        std::mem::forget(self);
        RwLockReadGuard {
            core,
            data,
            _marker: PhantomData,
        }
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
        this.lock.core.downgrade();
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        OwnedRwLockReadGuard {
            lock,
            data,
            _marker: PhantomData,
        }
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
        this.lock.core.downgrade();
        let this = ManuallyDrop::new(this);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        Ok(OwnedRwLockReadGuard {
            lock,
            data,
            _marker: PhantomData,
        })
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
        self.lock.core.downgrade();
        let this = ManuallyDrop::new(self);
        // SAFETY: `this` will not be dropped.
        let lock = unsafe { std::ptr::read(&this.lock) };
        OwnedRwLockReadGuard {
            lock,
            data,
            _marker: PhantomData,
        }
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
