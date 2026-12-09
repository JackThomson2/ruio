//! Asynchronous fair mutual exclusion lock.
//!
//! Drop-in replacement for `tokio::sync::Mutex` ([`Mutex`], [`MutexGuard`],
//! [`OwnedMutexGuard`], [`MappedMutexGuard`], [`OwnedMappedMutexGuard`]):
//!
//! - Uses a dedicated 3-state `AtomicU8` (`UNLOCKED`, `LOCKED`,
//!   `LOCKED_CONTENDED`) packed with a compact 1-byte spinlock and FIFO
//!   intrusive waiter list (`24` bytes total header, zero heap allocations,
//!   `const fn const_new`).
//! - Uncontended `try_lock`, `lock`, and **guard `Drop`** complete with a
//!   single atomic CAS and **zero** waitlist lock acquisitions.
//! - Contended unlocks perform direct FIFO handoff without releasing to
//!   bargers, downgrade `LOCKED_CONTENDED` back to `LOCKED` when the queue
//!   empties so the next unlock takes the lock-free fast path, and keep
//!   uncontended `Lock` futures from touching `Waiter` storage.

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
use crate::notify::waker_eq;
use crate::sync::atomic::{AtomicU8, Ordering};
use crate::sync::lock::RawWaitLock;

const UNLOCKED: u8 = 0;
const LOCKED: u8 = 1;
const LOCKED_CONTENDED: u8 = 2;

const STAGE_INIT: u8 = 0;
const STAGE_PARKED: u8 = 1;
const STAGE_GRANTED: u8 = 2;
const STAGE_DONE: u8 = 3;

struct Waiter {
    /// `0` while queued, `1` once ownership has been handed off and unlinked.
    granted: AtomicU8,
    has_waker: UnsafeCell<bool>,
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<Option<NonNull<Waiter>>>,
    next: UnsafeCell<Option<NonNull<Waiter>>>,
    _pin: PhantomPinned,
}

// SAFETY: `granted` is atomic; `has_waker`, `waker`, `prev`, and `next` are
// mutated exclusively under `MutexCore::wait_lock` (and `Waker: Send`).
unsafe impl Send for Waiter {}
// SAFETY: `granted` is atomic; `has_waker`, `waker`, `prev`, and `next` are
// synchronized by `MutexCore::wait_lock` (and read-only `waker_eq` while parked).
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

/// Type-erased 24-byte mutex synchronization header shared by [`Mutex`] and
/// [`MappedMutexGuard`].
struct MutexCore {
    state: AtomicU8,
    wait_lock: RawWaitLock,
    waiters: UnsafeCell<WaitQueue>,
}

// SAFETY: `state` and `wait_lock` are atomic; `waiters` is guarded by `wait_lock`.
unsafe impl Send for MutexCore {}
// SAFETY: `state` and `wait_lock` are atomic; `waiters` is synchronized by `wait_lock`.
unsafe impl Sync for MutexCore {}
impl std::panic::UnwindSafe for MutexCore {}
impl std::panic::RefUnwindSafe for MutexCore {}

struct WaitGuard<'a>(&'a MutexCore);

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

impl MutexCore {
    crate::sync::const_fn! {
        #[inline]
        const fn new() -> Self {
            Self {
                state: AtomicU8::new(UNLOCKED),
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
    fn try_lock(&self) -> bool {
        self.state
            .compare_exchange(UNLOCKED, LOCKED, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
    }

    #[inline(always)]
    fn unlock(&self) {
        if self
            .state
            .compare_exchange(LOCKED, UNLOCKED, Ordering::Release, Ordering::Relaxed)
            .is_ok()
        {
            return;
        }
        self.unlock_slow();
    }

    #[cold]
    #[inline(never)]
    fn unlock_slow(&self) {
        let mut q = self.lock_waiters();
        // SAFETY: Holding `wait_lock` grants exclusive access to `q`.
        if let Some(node) = unsafe { q.pop_front() } {
            // If no further waiters remain behind `node`, downgrade to `LOCKED`
            // so `node`'s eventual unlock takes the fast lock-free path.
            if q.is_empty() {
                self.state.store(LOCKED, Ordering::Relaxed);
            }
            // SAFETY: `node` was popped under `wait_lock`; storing `granted = 1`
            // with `Release` publishes the previous holder's writes and is the
            // final access to `node`.
            let waker = unsafe { finish_waiter(node) };
            drop(q);
            if let Some(w) = waker {
                w.wake();
            }
            return;
        }
        self.state.store(UNLOCKED, Ordering::Release);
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

#[inline(always)]
unsafe fn poll_lock_common(
    core: &MutexCore,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    if *stage == STAGE_INIT {
        if core.state.load(Ordering::Relaxed) == UNLOCKED {
            let coop = ready!(crate::coop::poll_proceed(cx));
            if core.try_lock() {
                coop.made_progress();
                *stage = STAGE_DONE;
                return Poll::Ready(());
            }
        }
        // SAFETY: Caller guarantees `node` points to pinned waiter storage for this future.
        return unsafe { poll_lock_slow(core, stage, node, cx) };
    }

    if *stage == STAGE_GRANTED {
        let coop = ready!(crate::coop::poll_proceed(cx));
        coop.made_progress();
        *stage = STAGE_DONE;
        return Poll::Ready(());
    }

    // `STAGE_PARKED`
    // SAFETY: `node` is pinned, initialized while parked, and alive while polled.
    let waiter = unsafe { node.as_ref() };
    if waiter.granted.load(Ordering::Acquire) != 0 {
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
    unsafe { poll_lock_slow(core, stage, node, cx) }
}

#[cold]
#[inline(never)]
unsafe fn poll_lock_slow(
    core: &MutexCore,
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
            drop(cloned);
            *stage = STAGE_GRANTED;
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

    let mut cur = core.state.load(Ordering::Acquire);
    loop {
        if cur == UNLOCKED {
            debug_assert!(q.is_empty());
            match core.state.compare_exchange_weak(
                UNLOCKED,
                LOCKED,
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
        } else if cur == LOCKED {
            match core.state.compare_exchange_weak(
                LOCKED,
                LOCKED_CONTENDED,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        } else {
            break;
        }
    }

    // Initialize `Waiter` lazily here so the uncontended fast path never
    // touches its storage.
    // SAFETY: `p` points to pinned, unlinked waiter storage owned by this future.
    unsafe {
        p.write(Waiter {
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

    let mut q = core.lock_waiters();
    if waiter.granted.load(Ordering::Relaxed) != 0 {
        drop(q);
        core.unlock();
        return;
    }
    // Still queued: unlink and extract waker.
    // SAFETY: We hold `wait_lock` and `node` is linked in `q` while `granted == 0`.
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
    if q.is_empty() {
        let _ = core.state.compare_exchange(
            LOCKED_CONTENDED,
            LOCKED,
            Ordering::Release,
            Ordering::Relaxed,
        );
    }
    drop(q);
    drop(waker);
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
        // immediately on `LOCKED_CONTENDED` to preserve strict FIFO order.
        let mut backoff = 1u32;
        for _ in 0..32 {
            let s = self.core.state.load(Ordering::Relaxed);
            if s == UNLOCKED {
                if self.core.try_lock() {
                    return MutexGuard { lock: self };
                }
            } else if s == LOCKED_CONTENDED {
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
            } else if s == LOCKED_CONTENDED {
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
        if self.stage == STAGE_INIT || self.stage == STAGE_DONE {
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
        if self.stage == STAGE_INIT || self.stage == STAGE_DONE {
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
