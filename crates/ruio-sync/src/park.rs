//! Compact, zero-dependency adaptive spin/park locks for short-held internal
//! waiter queues and state tables.
//!
//! - [`RawWaitLock`]: 1-byte adaptive spin/park barging mutex (`AtomicU8`).
//! - [`WaitMutex<T>`]: unpoisoned mutex built over [`RawWaitLock`].
//! - [`WaitRwLock<T>`]: 4-byte unpoisoned reader-writer lock (`AtomicU32`)
//!   with FIFO direct-handoff parking (no writer starvation).
//!
//! All three use a single atomic instruction on the uncontended fast path,
//! spin briefly under light contention, and park onto stack-allocated intrusive
//! nodes in a 64-shard static parking table when contended (zero heap
//! allocations and zero OS-specific dependencies).

use std::cell::UnsafeCell;
use std::fmt;
use std::hint::spin_loop;
use std::ops::{Deref, DerefMut};
use std::ptr::{self, NonNull};
use std::sync::PoisonError;

#[cfg(all(test, ruio_loom))]
use loom::sync::{Mutex, MutexGuard};
#[cfg(all(test, ruio_loom))]
use loom::thread::{self, Thread};
#[cfg(not(all(test, ruio_loom)))]
use std::sync::{Mutex, MutexGuard};
#[cfg(not(all(test, ruio_loom)))]
use std::thread::{self, Thread};

use crate::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use crate::sync::const_fn;

#[cfg(all(test, ruio_loom))]
mod loom_tests;

const LOCKED: u8 = 1;
const PARKED: u8 = 2;

const RW_WRITER: u32 = 1;
const RW_PARKED: u32 = 2;
const RW_READER_STEP: u32 = 4;
const RW_MAX_READER_STATE: u32 = u32::MAX - RW_READER_STEP;

#[cfg(not(all(test, ruio_loom)))]
const RAW_SPIN_LIMIT: u32 = 10;
#[cfg(not(all(test, ruio_loom)))]
const SPIN_LIMIT: u32 = 40;
#[cfg(not(all(test, ruio_loom)))]
const BUCKET_COUNT: usize = 64;

#[cfg(all(test, ruio_loom))]
const RAW_SPIN_LIMIT: u32 = 1;
#[cfg(all(test, ruio_loom))]
const SPIN_LIMIT: u32 = 1;

#[derive(Clone, Copy, PartialEq, Eq)]
enum WaitKind {
    Exclusive,
    Shared,
}

/// Stack-allocated intrusive waiter node parked inside a [`ParkBucket`].
///
/// The bucket owns the entry while it is linked. It may borrow the entry
/// exclusively, but not the wake flag: the waiting thread polls that flag.
struct ThreadWaiter {
    entry: BucketEntry,
    woken: AtomicBool,
}

struct BucketEntry {
    key: usize,
    kind: WaitKind,
    thread: Option<Thread>,
    prev: Option<NonNull<ThreadWaiter>>,
    next: Option<NonNull<ThreadWaiter>>,
}

impl ThreadWaiter {
    #[inline]
    fn new(key: usize, kind: WaitKind) -> Self {
        Self {
            entry: BucketEntry {
                key,
                kind,
                thread: Some(thread::current()),
                prev: None,
                next: None,
            },
            woken: AtomicBool::new(false),
        }
    }

    #[inline]
    fn park(mut self, mut queue: MutexGuard<'_, BucketQueue>) {
        // SAFETY: The pointer to this stack local is non-null. The local stays
        // in place until we observe the wake, which follows unlinking.
        let node = unsafe { NonNull::new_unchecked(&raw mut self) };
        // SAFETY: `node` is live and not yet linked.
        unsafe { queue.push_back(node) };
        drop(queue);
        #[cfg(all(test, ruio_loom))]
        loom_tests::on_enqueue();

        // SAFETY: The node is still live. Use the published pointer so both
        // sides access the wake flag through the same raw provenance.
        let woken = unsafe { &(*node.as_ptr()).woken };
        while !woken.load(Ordering::Acquire) {
            // Loom branches before the load; also allow an unpark between
            // observing a false predicate and consuming the thread token.
            #[cfg(all(test, ruio_loom))]
            thread::yield_now();
            thread::park();
        }
    }
}

struct BucketQueue {
    head: Option<NonNull<ThreadWaiter>>,
    tail: Option<NonNull<ThreadWaiter>>,
}

// SAFETY: The enclosing `Mutex<BucketQueue>` serializes access to the list
// and its nodes' queue fields. Each node lives on its waiting thread's stack
// until it is unlinked and the waiting thread observes `woken = true`.
unsafe impl Send for BucketQueue {}

impl BucketQueue {
    const fn new() -> Self {
        Self {
            head: None,
            tail: None,
        }
    }

    /// Pushes `node` to the tail of the bucket list.
    ///
    /// # Safety
    ///
    /// `node` must point to a valid, unlinked `ThreadWaiter` that remains
    /// pinned in memory until it is unlinked and its owner observes the wake.
    unsafe fn push_back(&mut self, node: NonNull<ThreadWaiter>) {
        let prev = self.tail;
        // SAFETY: `node` is valid and we hold the bucket lock for its links.
        let entry = unsafe { &mut (*node.as_ptr()).entry };
        entry.prev = prev;
        entry.next = None;
        if let Some(tail) = prev {
            // SAFETY: `tail` is a valid node currently linked in this queue.
            unsafe { (*tail.as_ptr()).entry.next = Some(node) };
        } else {
            self.head = Some(node);
        }
        self.tail = Some(node);
    }

    /// Unlinks `node` from the bucket list and returns its successor.
    ///
    /// # Safety
    ///
    /// `node` must currently be linked in this queue.
    unsafe fn remove(&mut self, node: NonNull<ThreadWaiter>) -> Option<NonNull<ThreadWaiter>> {
        // SAFETY: `node` is linked in this queue under the bucket lock.
        let entry = unsafe { &mut (*node.as_ptr()).entry };
        let (prev, next) = (entry.prev.take(), entry.next.take());
        if let Some(p) = prev {
            // SAFETY: `p` is linked in this queue under the bucket lock.
            unsafe { (*p.as_ptr()).entry.next = next };
        } else {
            self.head = next;
        }
        if let Some(n) = next {
            // SAFETY: `n` is linked in this queue under the bucket lock.
            unsafe { (*n.as_ptr()).entry.prev = prev };
        } else {
            self.tail = prev;
        }
        next
    }

    /// Finds the first node matching `key`.
    fn find_first(&self, key: usize) -> Option<NonNull<ThreadWaiter>> {
        // SAFETY: The head and the nodes linked after it are valid under the
        // bucket lock.
        unsafe { Self::find_from(self.head, key) }
    }

    /// Pops the first node matching `key` and reports whether another node for
    /// `key` remains in the queue.
    fn pop_one(&mut self, key: usize) -> (Option<NonNull<ThreadWaiter>>, bool) {
        let Some(first) = self.find_first(key) else {
            return (None, false);
        };
        // SAFETY: `first` was just found as the first node matching `key`.
        let has_more = unsafe { self.remove_first(first, key) };
        (Some(first), has_more)
    }

    /// Removes the first node matching `key` and checks for more matches.
    ///
    /// # Safety
    ///
    /// `first` must be the first node matching `key` in this queue.
    unsafe fn remove_first(&mut self, first: NonNull<ThreadWaiter>, key: usize) -> bool {
        // SAFETY: `first` is linked in this queue.
        let next = unsafe { self.remove(first) };
        // SAFETY: any following nodes are still linked under the bucket lock.
        unsafe { Self::find_from(next, key) }.is_some()
    }

    /// Finds the first node matching `key` at or after `cursor`.
    ///
    /// # Safety
    ///
    /// If present, `cursor` must be linked in a queue whose bucket lock is held.
    unsafe fn find_from(
        mut cursor: Option<NonNull<ThreadWaiter>>,
        key: usize,
    ) -> Option<NonNull<ThreadWaiter>> {
        while let Some(node) = cursor {
            // SAFETY: We hold the bucket lock for the queue containing `node`.
            let entry = unsafe { &(*node.as_ptr()).entry };
            if entry.key == key {
                return Some(node);
            }
            cursor = entry.next;
        }
        None
    }
}

#[cfg_attr(target_arch = "aarch64", repr(align(128)))]
#[cfg_attr(not(target_arch = "aarch64"), repr(align(64)))]
struct ParkBucket {
    queue: Mutex<BucketQueue>,
}

impl ParkBucket {
    const_fn! {
        const fn new() -> Self {
            Self {
                queue: Mutex::new(BucketQueue::new()),
            }
        }
    }

    #[inline]
    fn lock(&self) -> MutexGuard<'_, BucketQueue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(not(all(test, ruio_loom)))]
static PARK_TABLE: [ParkBucket; BUCKET_COUNT] = [const { ParkBucket::new() }; BUCKET_COUNT];

#[cfg(not(all(test, ruio_loom)))]
#[inline]
fn bucket_for(key: usize) -> &'static ParkBucket {
    // Fibonacci hash of the lock address, shifted to avoid low alignment bits.
    let hash = (key >> 2).wrapping_mul(0x9e37_79b9_7f4a_7c15_u64 as usize);
    &PARK_TABLE[(hash >> (usize::BITS - 6)) & (BUCKET_COUNT - 1)]
}

#[cfg(all(test, ruio_loom))]
loom::lazy_static! {
    // A bucket is shared by all threads of one model execution. The test
    // initializes it before spawning so its initializer cannot publish data.
    static ref MODEL_BUCKET: ParkBucket = ParkBucket::new();
}

#[cfg(all(test, ruio_loom))]
fn bucket_for(_: usize) -> &'static ParkBucket {
    &MODEL_BUCKET
}

/// Takes the parked thread handle out of `node` and signals `node.woken = true`.
///
/// # Safety
///
/// `node` must have just been unlinked from its bucket queue. The caller must
/// not access it again after this function returns.
#[inline]
unsafe fn finish_wake_node(node: NonNull<ThreadWaiter>) -> Thread {
    let node = node.as_ptr();
    // SAFETY: The node was just unlinked. Only the waker takes the handle,
    // and the waiter keeps the node live until it observes the wake.
    let thread =
        unsafe { (*node).entry.thread.take() }.expect("parked waiter always holds a thread handle");
    // SAFETY: This is the final access to the node: the waiter may drop it as
    // soon as it observes the store, even before we call `unpark`.
    unsafe { (*node).woken.store(true, Ordering::Release) };
    // Let the waiter observe the flag without acquiring an unpark token.
    #[cfg(all(test, ruio_loom))]
    thread::yield_now();
    thread
}

/// Compact 1-byte adaptive spin/park lock guarding short critical sections.
///
/// Zero heap allocations and `const`-constructible.
pub(crate) struct RawWaitLock {
    state: AtomicU8,
}

impl RawWaitLock {
    const_fn! {
        #[inline]
        pub(crate) const fn new() -> Self {
            Self {
                state: AtomicU8::new(0),
            }
        }
    }

    #[inline(always)]
    pub(crate) fn lock(&self) {
        if self
            .state
            .compare_exchange_weak(0, LOCKED, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            self.lock_slow();
        }
    }

    #[inline(always)]
    pub(crate) fn try_lock(&self) -> bool {
        self.state
            .compare_exchange(0, LOCKED, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
    }

    /// Releases the lock.
    ///
    /// # Safety
    ///
    /// The caller must currently hold `self`.
    #[inline(always)]
    pub(crate) unsafe fn unlock(&self) {
        if self
            .state
            .compare_exchange(LOCKED, 0, Ordering::Release, Ordering::Relaxed)
            .is_err()
        {
            self.unlock_slow();
        }
    }

    #[cold]
    #[inline(never)]
    fn lock_slow(&self) {
        let mut spin = 0u32;
        loop {
            let mut s = self.state.load(Ordering::Relaxed);
            // Barging acquire: take the lock whenever `LOCKED` is clear,
            // preserving `PARKED` so parked waiters are never forgotten.
            if (s & LOCKED) == 0 {
                if self
                    .state
                    .compare_exchange_weak(s, s | LOCKED, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
                {
                    return;
                }
                continue;
            }
            if spin < RAW_SPIN_LIMIT {
                let iters = 1u32 << spin.min(4);
                for _ in 0..iters {
                    spin_loop();
                }
                if spin >= 6 {
                    thread::yield_now();
                }
                spin += 1;
                continue;
            }

            let key = ptr::from_ref(self).addr();
            let bucket = bucket_for(key);
            let waiter = ThreadWaiter::new(key, WaitKind::Exclusive);

            let queue = bucket.lock();
            loop {
                s = self.state.load(Ordering::Relaxed);
                if (s & LOCKED) == 0 {
                    if self
                        .state
                        .compare_exchange_weak(s, s | LOCKED, Ordering::Acquire, Ordering::Relaxed)
                        .is_ok()
                    {
                        return;
                    }
                    continue;
                }
                if (s & PARKED) == 0
                    && self
                        .state
                        .compare_exchange_weak(s, s | PARKED, Ordering::Relaxed, Ordering::Relaxed)
                        .is_err()
                {
                    continue;
                }
                break;
            }

            waiter.park(queue);
            spin = 0;
        }
    }

    #[cold]
    #[inline(never)]
    fn unlock_slow(&self) {
        let key = ptr::from_ref(self).addr();
        let bucket = bucket_for(key);
        let mut queue = bucket.lock();
        let (waiter, has_more) = queue.pop_one(key);
        let next_state = if has_more { PARKED } else { 0 };
        // Barging unlock: release `LOCKED` immediately while keeping `PARKED`
        // if more waiters remain, avoiding OS-scheduler lock convoys.
        // We hold both `LOCKED` and the bucket lock, so no other thread can
        // modify `self.state` concurrently; never touch `self` after this store.
        self.state.store(next_state, Ordering::Release);
        if let Some(node) = waiter {
            // SAFETY: `node` was just unlinked from `queue` and is never
            // accessed again after `finish_wake_node`.
            let thread = unsafe { finish_wake_node(node) };
            drop(queue);
            thread.unpark();
        } else {
            drop(queue);
        }
    }
}

/// Compact unpoisoned mutex built over [`RawWaitLock`].
pub(crate) struct WaitMutex<T: ?Sized> {
    lock: RawWaitLock,
    data: UnsafeCell<T>,
}

// SAFETY: `WaitMutex` provides mutually exclusive access to `T`.
unsafe impl<T: ?Sized + Send> Send for WaitMutex<T> {}
// SAFETY: Sharing `&WaitMutex<T>` across threads safely synchronizes access to `T`.
unsafe impl<T: ?Sized + Send> Sync for WaitMutex<T> {}

impl<T> WaitMutex<T> {
    const_fn! {
        #[inline]
        pub(crate) const fn new(value: T) -> Self {
            Self {
                lock: RawWaitLock::new(),
                data: UnsafeCell::new(value),
            }
        }
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn into_inner(self) -> T {
        self.data.into_inner()
    }
}

impl<T: ?Sized> WaitMutex<T> {
    #[inline]
    pub(crate) fn lock(&self) -> WaitMutexGuard<'_, T> {
        self.lock.lock();
        WaitMutexGuard { mutex: self }
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn try_lock(&self) -> Option<WaitMutexGuard<'_, T>> {
        if self.lock.try_lock() {
            Some(WaitMutexGuard { mutex: self })
        } else {
            None
        }
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn get_mut(&mut self) -> &mut T {
        self.data.get_mut()
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for WaitMutex<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("WaitMutex");
        match self.try_lock() {
            Some(guard) => {
                d.field("data", &&*guard);
            }
            None => {
                d.field("data", &"<locked>");
            }
        }
        d.finish()
    }
}

/// Guard returned by [`WaitMutex::lock`].
pub(crate) struct WaitMutexGuard<'a, T: ?Sized> {
    mutex: &'a WaitMutex<T>,
}

impl<T: ?Sized> Deref for WaitMutexGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: Holding `WaitMutexGuard` guarantees exclusive access to `data`.
        unsafe { &*self.mutex.data.get() }
    }
}

impl<T: ?Sized> DerefMut for WaitMutexGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: Holding `&mut WaitMutexGuard` guarantees exclusive mutable access.
        unsafe { &mut *self.mutex.data.get() }
    }
}

impl<T: ?Sized> Drop for WaitMutexGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `WaitMutexGuard` holds `self.mutex.lock`.
        unsafe { self.mutex.lock.unlock() };
    }
}

/// Compact 4-byte unpoisoned reader-writer lock with FIFO direct-handoff
/// parking (no writer starvation).
pub(crate) struct WaitRwLock<T: ?Sized> {
    state: AtomicU32,
    data: UnsafeCell<T>,
}

// SAFETY: `WaitRwLock` sends owned `T` when `T: Send`.
unsafe impl<T: ?Sized + Send> Send for WaitRwLock<T> {}
// SAFETY: Shared references allow concurrent `&T` (requiring `T: Sync`) and
// exclusive `&mut T` (requiring `T: Send`).
unsafe impl<T: ?Sized + Send + Sync> Sync for WaitRwLock<T> {}

impl<T> WaitRwLock<T> {
    const_fn! {
        #[inline]
        pub(crate) const fn new(value: T) -> Self {
            Self {
                state: AtomicU32::new(0),
                data: UnsafeCell::new(value),
            }
        }
    }
}

impl<T: ?Sized> WaitRwLock<T> {
    #[inline]
    pub(crate) fn read(&self) -> WaitRwLockReadGuard<'_, T> {
        let s = self.state.load(Ordering::Relaxed);
        if (s & (RW_WRITER | RW_PARKED)) == 0
            && s < RW_MAX_READER_STATE
            && self
                .state
                .compare_exchange_weak(s, s + RW_READER_STEP, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
        {
            return WaitRwLockReadGuard { lock: self };
        }
        self.read_slow()
    }

    #[inline]
    pub(crate) fn try_read(&self) -> Option<WaitRwLockReadGuard<'_, T>> {
        let s = self.state.load(Ordering::Relaxed);
        if (s & (RW_WRITER | RW_PARKED)) == 0
            && s < RW_MAX_READER_STATE
            && self
                .state
                .compare_exchange(s, s + RW_READER_STEP, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
        {
            Some(WaitRwLockReadGuard { lock: self })
        } else {
            None
        }
    }

    #[inline]
    pub(crate) fn write(&self) -> WaitRwLockWriteGuard<'_, T> {
        if self
            .state
            .compare_exchange_weak(0, RW_WRITER, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            return WaitRwLockWriteGuard { lock: self };
        }
        self.write_slow()
    }

    #[cold]
    #[inline(never)]
    fn read_slow(&self) -> WaitRwLockReadGuard<'_, T> {
        let mut spins = 0u32;
        loop {
            let s = self.state.load(Ordering::Relaxed);
            if (s & (RW_WRITER | RW_PARKED)) == 0 {
                assert!(s < RW_MAX_READER_STATE, "WaitRwLock reader count overflow");
                if self
                    .state
                    .compare_exchange_weak(
                        s,
                        s + RW_READER_STEP,
                        Ordering::Acquire,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    return WaitRwLockReadGuard { lock: self };
                }
                continue;
            }
            if (s & RW_PARKED) == 0 && spins < SPIN_LIMIT {
                spins += 1;
                spin_loop();
                continue;
            }

            let key = ptr::from_ref(&self.state).addr();
            let bucket = bucket_for(key);
            let waiter = ThreadWaiter::new(key, WaitKind::Shared);

            let queue = bucket.lock();
            loop {
                let cur = self.state.load(Ordering::Relaxed);
                if (cur & (RW_WRITER | RW_PARKED)) == 0 {
                    assert!(
                        cur < RW_MAX_READER_STATE,
                        "WaitRwLock reader count overflow"
                    );
                    if self
                        .state
                        .compare_exchange_weak(
                            cur,
                            cur + RW_READER_STEP,
                            Ordering::Acquire,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                    {
                        return WaitRwLockReadGuard { lock: self };
                    }
                    continue;
                }
                if (cur & RW_PARKED) == 0
                    && self
                        .state
                        .compare_exchange_weak(
                            cur,
                            cur | RW_PARKED,
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        )
                        .is_err()
                {
                    continue;
                }
                break;
            }

            waiter.park(queue);
            // Direct handoff: our reader count was already added to `state`.
            return WaitRwLockReadGuard { lock: self };
        }
    }

    #[cold]
    #[inline(never)]
    fn write_slow(&self) -> WaitRwLockWriteGuard<'_, T> {
        let mut spins = 0u32;
        loop {
            let s = self.state.load(Ordering::Relaxed);
            if s == 0 {
                if self
                    .state
                    .compare_exchange_weak(0, RW_WRITER, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
                {
                    return WaitRwLockWriteGuard { lock: self };
                }
                continue;
            }
            if (s & RW_PARKED) == 0 && spins < SPIN_LIMIT {
                spins += 1;
                spin_loop();
                continue;
            }

            let key = ptr::from_ref(&self.state).addr();
            let bucket = bucket_for(key);
            let waiter = ThreadWaiter::new(key, WaitKind::Exclusive);

            let queue = bucket.lock();
            loop {
                let cur = self.state.load(Ordering::Relaxed);
                if cur == 0 {
                    if self
                        .state
                        .compare_exchange_weak(0, RW_WRITER, Ordering::Acquire, Ordering::Relaxed)
                        .is_ok()
                    {
                        return WaitRwLockWriteGuard { lock: self };
                    }
                    continue;
                }
                if (cur & RW_PARKED) == 0
                    && self
                        .state
                        .compare_exchange_weak(
                            cur,
                            cur | RW_PARKED,
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        )
                        .is_err()
                {
                    continue;
                }
                break;
            }

            waiter.park(queue);
            // Direct handoff: `RW_WRITER` is already set for us.
            return WaitRwLockWriteGuard { lock: self };
        }
    }

    #[inline]
    fn read_unlock(&self) {
        let prev = self.state.fetch_sub(RW_READER_STEP, Ordering::Release);
        if prev == (RW_READER_STEP | RW_PARKED) {
            self.handoff_slow();
        }
    }

    #[inline]
    fn write_unlock(&self) {
        if self
            .state
            .compare_exchange(RW_WRITER, 0, Ordering::Release, Ordering::Relaxed)
            .is_err()
        {
            self.handoff_slow();
        }
    }

    /// Hands off ownership after either the writer or the last reader releases
    /// while `RW_PARKED` is set. Because `RW_PARKED` blocks all barging readers
    /// and writers, no holder can exist while we hold the bucket lock.
    #[cold]
    #[inline(never)]
    fn handoff_slow(&self) {
        // Synchronize with all prior readers' `Release` `fetch_sub`s before
        // handing ownership to a queued writer.
        let _ = self.state.load(Ordering::Acquire);

        let key = ptr::from_ref(&self.state).addr();
        let bucket = bucket_for(key);
        let mut queue = bucket.lock();

        let Some(first) = queue.find_first(key) else {
            self.state.store(0, Ordering::Release);
            drop(queue);
            return;
        };

        // SAFETY: `first` is linked in `queue` under the bucket lock.
        let first_kind = unsafe { (*first.as_ptr()).entry.kind };
        match first_kind {
            WaitKind::Exclusive => {
                // SAFETY: `first` was just found as the first node matching `key`.
                let has_more = unsafe { queue.remove_first(first, key) };
                let next_state = if has_more {
                    RW_WRITER | RW_PARKED
                } else {
                    RW_WRITER
                };
                self.state.store(next_state, Ordering::Release);
                // SAFETY: `first` was just unlinked and is never touched again.
                let thread = unsafe { finish_wake_node(first) };
                drop(queue);
                thread.unpark();
            }
            WaitKind::Shared => {
                // Pop all leading consecutive shared waiters for `key` first,
                // WITHOUT marking them woken yet, so `self.state` is updated
                // before any woken reader can observe `woken == true` and drop.
                let mut inline_nodes = [None::<NonNull<ThreadWaiter>>; 8];
                let mut inline_len = 0usize;
                let mut overflow_nodes = Vec::new();
                let mut granted = 0u32;

                let mut cursor = Some(first);
                let mut has_more = false;
                while let Some(node) = cursor {
                    // SAFETY: `node` is linked in `queue` under the bucket lock.
                    let entry = unsafe { &(*node.as_ptr()).entry };
                    if entry.key == key {
                        if entry.kind == WaitKind::Exclusive {
                            has_more = true;
                            break;
                        }
                        // SAFETY: `node` is linked in `queue`.
                        cursor = unsafe { queue.remove(node) };
                        granted += 1;
                        if inline_len < inline_nodes.len() {
                            inline_nodes[inline_len] = Some(node);
                            inline_len += 1;
                        } else {
                            overflow_nodes.push(node);
                        }
                    } else {
                        cursor = entry.next;
                    }
                }

                let next_state = (granted * RW_READER_STEP) | if has_more { RW_PARKED } else { 0 };
                // `Release` synchronizes the prior writer's writes with any
                // fast-path reader that observes `RW_PARKED == 0` on `state`,
                // while parked readers also synchronize via `node.woken`.
                self.state.store(next_state, Ordering::Release);

                let mut inline_threads = [const { None::<Thread> }; 8];
                for (dst, slot) in inline_threads[..inline_len]
                    .iter_mut()
                    .zip(inline_nodes[..inline_len].iter_mut())
                {
                    let node = slot.take().expect("populated node slot");
                    // SAFETY: `node` was unlinked above and is never touched
                    // again after `finish_wake_node`.
                    *dst = Some(unsafe { finish_wake_node(node) });
                }
                let overflow_threads: Vec<Thread> = overflow_nodes
                    .into_iter()
                    .map(|node| {
                        // SAFETY: `node` was unlinked above and is never
                        // touched again after `finish_wake_node`.
                        unsafe { finish_wake_node(node) }
                    })
                    .collect();

                drop(queue);
                for slot in &mut inline_threads[..inline_len] {
                    if let Some(t) = slot.take() {
                        t.unpark();
                    }
                }
                for t in overflow_threads {
                    t.unpark();
                }
            }
        }
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for WaitRwLock<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("WaitRwLock");
        match self.try_read() {
            Some(guard) => {
                d.field("data", &&*guard);
            }
            None => {
                d.field("data", &"<locked>");
            }
        }
        d.finish()
    }
}

/// Shared guard returned by [`WaitRwLock::read`].
pub(crate) struct WaitRwLockReadGuard<'a, T: ?Sized> {
    lock: &'a WaitRwLock<T>,
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for WaitRwLockReadGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized> Deref for WaitRwLockReadGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: Holding a read guard guarantees no writer holds the lock.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T: ?Sized> Drop for WaitRwLockReadGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.lock.read_unlock();
    }
}

/// Exclusive guard returned by [`WaitRwLock::write`].
pub(crate) struct WaitRwLockWriteGuard<'a, T: ?Sized> {
    lock: &'a WaitRwLock<T>,
}

impl<T: ?Sized> Deref for WaitRwLockWriteGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: Holding a write guard guarantees exclusive access to `data`.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T: ?Sized> DerefMut for WaitRwLockWriteGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: Holding `&mut WaitRwLockWriteGuard` guarantees exclusive
        // mutable access to `data`.
        unsafe { &mut *self.lock.data.get() }
    }
}

impl<T: ?Sized> Drop for WaitRwLockWriteGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.lock.write_unlock();
    }
}

#[cfg(all(test, not(ruio_loom)))]
mod tests {
    use std::mem::size_of;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    use super::*;

    #[test]
    fn compact_lock_sizes() {
        assert_eq!(size_of::<RawWaitLock>(), 1);
        assert_eq!(size_of::<WaitMutex<()>>(), 1);
        assert_eq!(size_of::<WaitRwLock<()>>(), 4);
    }

    // Keep the lock held until the contender has published its stack waiter.
    // Starting the contender alone would also allow an uncontended acquire.
    fn wait_until_queued(key: usize) {
        let bucket = bucket_for(key);
        let start = std::time::Instant::now();
        while bucket.lock().find_first(key).is_none() {
            assert!(
                start.elapsed() < std::time::Duration::from_secs(20),
                "contender did not park"
            );
            thread::yield_now();
        }
    }

    #[test]
    fn contended_mutex_wakes_parked_waiter() {
        let lock = WaitMutex::new(0);
        thread::scope(|scope| {
            let mut guard = lock.lock();
            let waiter = scope.spawn(|| assert_eq!(*lock.lock(), 1));
            wait_until_queued(ptr::from_ref(&lock.lock).addr());
            *guard = 1;
            drop(guard);
            waiter.join().unwrap();
        });
    }

    #[test]
    fn contended_rwlock_wakes_parked_readers_and_writers() {
        let lock = WaitRwLock::new(0);
        let key = ptr::from_ref(&lock.state).addr();
        thread::scope(|scope| {
            let mut guard = lock.write();
            let reader = scope.spawn(|| assert_eq!(*lock.read(), 1));
            wait_until_queued(key);
            *guard = 1;
            drop(guard);
            reader.join().unwrap();

            let guard = lock.read();
            let writer = scope.spawn(|| *lock.write() += 1);
            wait_until_queued(key);
            drop(guard);
            writer.join().unwrap();
        });
        assert_eq!(*lock.read(), 2);
    }

    #[test]
    fn wait_mutex_stress_and_unpoisoned_on_panic() {
        let m = Arc::new(WaitMutex::new(0usize));
        let _ = catch_unwind(AssertUnwindSafe(|| {
            let mut g = m.lock();
            *g = 10;
            panic!("intentional unwind while holding lock");
        }));
        assert_eq!(*m.lock(), 10);

        let thread_count = 8;
        let iterations = crate::test_rt::repetitions(20_000, 16);
        let threads: Vec<_> = (0..thread_count)
            .map(|_| {
                let m = Arc::clone(&m);
                thread::spawn(move || {
                    for _ in 0..iterations {
                        let mut g = m.lock();
                        *g += 1;
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(*m.lock(), 10 + thread_count * iterations);
    }

    #[test]
    fn wait_rwlock_stress_readers_and_writers() {
        let lock = Arc::new(WaitRwLock::new(0usize));
        let writers_active = Arc::new(AtomicUsize::new(0));
        let readers_active = Arc::new(AtomicUsize::new(0));

        let thread_count = 12;
        // A multiple of four gives each thread the same number of writes.
        let iterations = crate::test_rt::repetitions(8_000, 16);
        let mut threads = Vec::new();
        for id in 0..thread_count {
            let lock = Arc::clone(&lock);
            let writers_active = Arc::clone(&writers_active);
            let readers_active = Arc::clone(&readers_active);
            threads.push(thread::spawn(move || {
                for i in 0..iterations {
                    if (id + i) % 4 == 0 {
                        let mut w = lock.write();
                        assert_eq!(writers_active.fetch_add(1, Ordering::AcqRel), 0);
                        assert_eq!(readers_active.load(Ordering::Acquire), 0);
                        *w += 1;
                        assert_eq!(writers_active.fetch_sub(1, Ordering::AcqRel), 1);
                    } else {
                        let r = lock.read();
                        readers_active.fetch_add(1, Ordering::AcqRel);
                        assert_eq!(writers_active.load(Ordering::Acquire), 0);
                        let _val = *r;
                        readers_active.fetch_sub(1, Ordering::AcqRel);
                    }
                }
            }));
        }
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(*lock.read(), thread_count * (iterations / 4));
    }
}
