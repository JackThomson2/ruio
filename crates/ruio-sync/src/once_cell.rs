//! Asynchronous thread-safe single-assignment cell.
//!
//! Drop-in replacement for `tokio::sync::OnceCell` ([`OnceCell`], [`SetError`]):
//!
//! - Uses a dedicated 24-byte header packing a 4-state `AtomicU8` (`UNINIT`,
//!   `INITING`, `INITING_WAITERS`, `INITIALIZED`) alongside a 1-byte spinlock
//!   FIFO waitlist (zero heap allocations, `const fn const_new` and
//!   `const fn const_new_with`).
//! - `get()` and initialized `get_or_init()` complete with a single `Acquire`
//!   load.
//! - Uncontended `set()` and cold `get_or_init()` complete without acquiring
//!   the waitlist lock; contended completion wakes all waiters outside the
//!   lock in one batch, while failed, panicked, or cancelled initializers hand
//!   off initialization directly to the next queued waiter in FIFO order.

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

use crate::future::Complete;
use crate::notify::{WakeBatch, waker_eq};
use crate::sync::atomic::{AtomicU8, Ordering};
use crate::sync::const_fn;
use crate::sync::lock::RawWaitLock;

// Encode `INITIALIZED` as `0` so hot `get()` compiles to a single compare-zero
// branch (`cbnz`) without an immediate comparison.
const INITIALIZED: u8 = 0;
const UNINIT: u8 = 1;
const INITING: u8 = 2;
const INITING_WAITERS: u8 = 3;

const OUTCOME_PENDING: u8 = 0;
const OUTCOME_INITIALIZED: u8 = 1;
const OUTCOME_PERMIT: u8 = 2;

const STAGE_INIT: u8 = 0;
const STAGE_PARKED: u8 = 1;
const STAGE_DONE: u8 = 2;

/// Error returned from [`OnceCell::set`] when the cell cannot be set.
#[derive(Debug, PartialEq, Eq)]
pub enum SetError<T> {
    /// The cell has already been initialized.
    AlreadyInitializedError(T),
    /// Another task is currently initializing the cell.
    InitializingError(T),
}

impl<T> fmt::Display for SetError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SetError::AlreadyInitializedError(_) => write!(f, "OnceCell already initialized"),
            SetError::InitializingError(_) => write!(f, "OnceCell currently initializing"),
        }
    }
}

impl<T: fmt::Debug> std::error::Error for SetError<T> {}

impl<T> SetError<T> {
    /// Returns `true` if `self` is [`SetError::AlreadyInitializedError`].
    #[inline]
    pub fn is_already_init_err(&self) -> bool {
        matches!(self, SetError::AlreadyInitializedError(_))
    }

    /// Returns `true` if `self` is [`SetError::InitializingError`].
    #[inline]
    pub fn is_initializing_err(&self) -> bool {
        matches!(self, SetError::InitializingError(_))
    }
}

struct Waiter {
    outcome: AtomicU8,
    has_waker: UnsafeCell<bool>,
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<Option<NonNull<Waiter>>>,
    next: UnsafeCell<Option<NonNull<Waiter>>>,
    _pin: PhantomPinned,
}

// The queue protocol takes the waker explicitly; the MaybeUninit slot does
// not run drop glue. Loom's atomic is a handle to model-owned state.
const _: () = assert!(!std::mem::needs_drop::<Waiter>());

// SAFETY: `outcome` is atomic; `has_waker`, `waker`, `prev`, and `next` are
// mutated exclusively under `OnceCell::wait_lock`.
unsafe impl Send for Waiter {}
// SAFETY: `outcome` is atomic; non-atomic fields are synchronized by `OnceCell::wait_lock`.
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
        let p = node.as_ptr();
        // SAFETY: `node` is pinned and initialized per caller contract.
        let prev_cell = unsafe { (*p).prev.get() };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `node.prev`.
        unsafe { *prev_cell = self.tail };
        // SAFETY: `node` is pinned and initialized per caller contract.
        let next_cell = unsafe { (*p).next.get() };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `node.next`.
        unsafe { *next_cell = None };
        if let Some(tail) = self.tail {
            // SAFETY: `tail` is a live, linked node while `wait_lock` is held.
            let tail_next = unsafe { (*tail.as_ptr()).next.get() };
            // SAFETY: Caller holds `wait_lock`, granting exclusive access to `tail.next`.
            unsafe { *tail_next = Some(node) };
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
        let p = head.as_ptr();
        // SAFETY: `head` is a live, linked node while `wait_lock` is held.
        let next_cell = unsafe { (*p).next.get() };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `head.next`.
        let next = unsafe { (*next_cell).take() };
        // SAFETY: `head` is a live, linked node while `wait_lock` is held.
        let prev_cell = unsafe { (*p).prev.get() };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `head.prev`.
        unsafe { *prev_cell = None };
        self.head = next;
        match next {
            Some(n) => {
                // SAFETY: `n` is a live, linked node while `wait_lock` is held.
                let n_prev = unsafe { (*n.as_ptr()).prev.get() };
                // SAFETY: Caller holds `wait_lock`, granting exclusive access to `n.prev`.
                unsafe { *n_prev = None };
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
        let p = node.as_ptr();
        // SAFETY: `node` is linked in `self` per caller contract.
        let prev_cell = unsafe { (*p).prev.get() };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `node.prev`.
        let prev = unsafe { (*prev_cell).take() };
        // SAFETY: `node` is linked in `self` per caller contract.
        let next_cell = unsafe { (*p).next.get() };
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `node.next`.
        let next = unsafe { (*next_cell).take() };
        match prev {
            Some(pr) => {
                // SAFETY: `pr` is a live, linked node while `wait_lock` is held.
                let pr_next = unsafe { (*pr.as_ptr()).next.get() };
                // SAFETY: Caller holds `wait_lock`, granting exclusive access to `pr.next`.
                unsafe { *pr_next = next };
            }
            None => self.head = next,
        }
        match next {
            Some(nx) => {
                // SAFETY: `nx` is a live, linked node while `wait_lock` is held.
                let nx_prev = unsafe { (*nx.as_ptr()).prev.get() };
                // SAFETY: Caller holds `wait_lock`, granting exclusive access to `nx.prev`.
                unsafe { *nx_prev = prev };
            }
            None => self.tail = prev,
        }
    }
}

/// Extract the stored waker from a popped `node` and publish `outcome` with
/// `Release` as the final access to `node`.
///
/// # Safety
/// Caller holds `wait_lock` and has already unlinked `node`.
#[inline]
unsafe fn finish_waiter(node: NonNull<Waiter>, outcome: u8) -> Option<Waker> {
    let p = node.as_ptr();
    // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
    let prev_cell = unsafe { (*p).prev.get() };
    // SAFETY: Caller holds `wait_lock`, granting exclusive access to `node.prev`.
    unsafe { *prev_cell = None };
    // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
    let next_cell = unsafe { (*p).next.get() };
    // SAFETY: Caller holds `wait_lock`, granting exclusive access to `node.next`.
    unsafe { *next_cell = None };
    // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
    let has_waker_cell = unsafe { (*p).has_waker.get() };
    // SAFETY: Caller holds `wait_lock`, granting exclusive access to `node.has_waker`.
    let has_waker = unsafe { *has_waker_cell };
    let w = if has_waker {
        // SAFETY: Caller holds `wait_lock`, granting exclusive access to `node.has_waker`.
        unsafe { *has_waker_cell = false };
        // SAFETY: `node` is valid and exclusively accessible until the `Release` store below.
        let waker_cell = unsafe { (*p).waker.get() };
        // SAFETY: `has_waker` was `true`, so `waker` is initialized and clearing `has_waker`
        // prevents duplicate reads or drops.
        Some(unsafe { waker_cell.cast::<Waker>().read() })
    } else {
        None
    };
    // SAFETY: `node` remains live until this final `Release` store publishes `outcome` to its owner.
    unsafe { (*p).outcome.store(outcome, Ordering::Release) };
    w
}

/// Asynchronous thread-safe cell which can be written to only once.
pub struct OnceCell<T> {
    state: AtomicU8,
    wait_lock: RawWaitLock,
    value: UnsafeCell<MaybeUninit<T>>,
    waiters: UnsafeCell<WaitQueue>,
}

// SAFETY: `OnceCell` owns at most one `T`, so transferring it across threads requires `T: Send`.
unsafe impl<T: Send> Send for OnceCell<T> {}
// SAFETY: `OnceCell` synchronizes the single write to `value` before publishing
// `INITIALIZED` with `Release`; shared readers observe it with `Acquire` (requiring `T: Send + Sync`).
unsafe impl<T: Send + Sync> Sync for OnceCell<T> {}
impl<T: UnwindSafe> UnwindSafe for OnceCell<T> {}
impl<T: RefUnwindSafe + UnwindSafe> RefUnwindSafe for OnceCell<T> {}

struct WaitGuard<'a, T>(&'a OnceCell<T>);

impl<T> Deref for WaitGuard<'_, T> {
    type Target = WaitQueue;

    #[inline(always)]
    fn deref(&self) -> &WaitQueue {
        // SAFETY: Holding `WaitGuard` grants exclusive access to `waiters`.
        unsafe { &*self.0.waiters.get() }
    }
}

impl<T> DerefMut for WaitGuard<'_, T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut WaitQueue {
        // SAFETY: Holding `WaitGuard` grants exclusive access to `waiters`.
        unsafe { &mut *self.0.waiters.get() }
    }
}

impl<T> Drop for WaitGuard<'_, T> {
    #[inline(always)]
    fn drop(&mut self) {
        // SAFETY: `WaitGuard` currently holds `wait_lock`.
        unsafe { self.0.wait_lock.unlock() };
    }
}

/// Drop guard that releases initialization ownership if the initializer future
/// returns `Err`, panics, or is cancelled before committing a value.
struct InitGuard<'a, T>(&'a OnceCell<T>);

impl<'a, T> InitGuard<'a, T> {
    #[inline]
    fn commit(self, value: T) -> &'a T {
        let cell = self.0;
        std::mem::forget(self);
        // SAFETY: Holding `InitGuard` grants exclusive write access to `value`.
        unsafe {
            (*cell.value.get()).write(value);
        }
        let prev = cell.state.swap(INITIALIZED, Ordering::Release);
        if prev == INITING_WAITERS {
            cell.wake_all_initialized();
        }
        // SAFETY: `value` was just initialized and published as `INITIALIZED`.
        unsafe { &*cell.value.get().cast::<T>() }
    }
}

impl<T> Drop for InitGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.0.abort_init();
    }
}

struct AcquireInit<'a, T> {
    cell: &'a OnceCell<T>,
    stage: u8,
    waiter: MaybeUninit<Waiter>,
    _pin: PhantomPinned,
}

impl<'a, T> Future for AcquireInit<'a, T> {
    type Output = Option<InitGuard<'a, T>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; `waiter` is never moved out of `this`.
        let this = unsafe { self.get_unchecked_mut() };
        let cell = this.cell;
        let stage = &mut this.stage;
        let waiter_ptr = (&raw mut this.waiter).cast::<Waiter>();
        // SAFETY: `this.waiter` is a live field of `self`, so its pointer is non-null.
        let node = unsafe { NonNull::new_unchecked(waiter_ptr) };

        if *stage == STAGE_PARKED {
            let p = node.as_ptr();
            // SAFETY: `node` was initialized before entering `STAGE_PARKED` and stays alive while polled.
            let out = unsafe { (*p).outcome.load(Ordering::Acquire) };
            if out == OUTCOME_INITIALIZED {
                *stage = STAGE_DONE;
                return Poll::Ready(None);
            }
            if out == OUTCOME_PERMIT {
                *stage = STAGE_DONE;
                return Poll::Ready(Some(InitGuard(cell)));
            }
            // SAFETY: `node` was initialized before entering `STAGE_PARKED` and stays alive while polled.
            let waker_ptr = unsafe { (*p).waker.get() }.cast_const().cast::<Waker>();
            // SAFETY: While parked (`out == OUTCOME_PENDING`), `waker` is initialized
            // and notifiers only read a copy out under `OnceCell::wait_lock`.
            if unsafe { waker_eq(waker_ptr, cx.waker()) } {
                return Poll::Pending;
            }
            // SAFETY: `node` is pinned and owned by `self` for the duration of polling.
            return unsafe { poll_init_slow(cell, stage, node, cx) };
        }

        let s = cell.state.load(Ordering::Acquire);
        if s == INITIALIZED {
            *stage = STAGE_DONE;
            return Poll::Ready(None);
        }
        if s == UNINIT {
            match cell
                .state
                .compare_exchange(UNINIT, INITING, Ordering::Acquire, Ordering::Acquire)
            {
                Ok(_) => {
                    *stage = STAGE_DONE;
                    return Poll::Ready(Some(InitGuard(cell)));
                }
                Err(INITIALIZED) => {
                    *stage = STAGE_DONE;
                    return Poll::Ready(None);
                }
                Err(_) => {}
            }
        }
        // SAFETY: `node` is pinned and owned by `self` for the duration of polling.
        unsafe { poll_init_slow(cell, stage, node, cx) }
    }
}

#[cold]
#[inline(never)]
unsafe fn poll_init_slow<'a, T>(
    cell: &'a OnceCell<T>,
    stage: &mut u8,
    node: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<Option<InitGuard<'a, T>>> {
    let p = node.as_ptr();
    if *stage == STAGE_PARKED {
        let cloned = cx.waker().clone();
        let guard = cell.lock_waiters();
        // SAFETY: Holding `wait_lock` synchronizes with `wake_all_initialized`/`abort_init_slow`.
        let out = unsafe { (*p).outcome.load(Ordering::Relaxed) };
        if out == OUTCOME_INITIALIZED {
            drop(guard);
            drop(cloned);
            *stage = STAGE_DONE;
            return Poll::Ready(None);
        }
        if out == OUTCOME_PERMIT {
            drop(guard);
            *stage = STAGE_DONE;
            let init = InitGuard(cell);
            drop(cloned);
            return Poll::Ready(Some(init));
        }
        // SAFETY: `node` is still parked under `wait_lock` and alive while polled.
        let waker_cell = unsafe { (*p).waker.get() };
        // SAFETY: Holding `wait_lock` grants exclusive access to the initialized `waker`.
        let old = unsafe { waker_cell.cast::<Waker>().read() };
        // SAFETY: Holding `wait_lock` grants exclusive write access to `node.waker`.
        unsafe { waker_cell.write(MaybeUninit::new(cloned)) };
        drop(guard);
        drop(old);
        return Poll::Pending;
    }

    let cloned = cx.waker().clone();
    let mut q = cell.lock_waiters();
    let mut cur = cell.state.load(Ordering::Acquire);
    loop {
        if cur == INITIALIZED {
            drop(q);
            drop(cloned);
            *stage = STAGE_DONE;
            return Poll::Ready(None);
        }
        if cur == UNINIT {
            match cell.state.compare_exchange_weak(
                UNINIT,
                INITING,
                Ordering::Acquire,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    drop(q);
                    *stage = STAGE_DONE;
                    let init = InitGuard(cell);
                    drop(cloned);
                    return Poll::Ready(Some(init));
                }
                Err(actual) => cur = actual,
            }
        } else if cur == INITING {
            match cell.state.compare_exchange_weak(
                INITING,
                INITING_WAITERS,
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

    // SAFETY: `node` is pinned, unlinked, and exclusively owned by caller.
    unsafe {
        p.write(Waiter {
            outcome: AtomicU8::new(OUTCOME_PENDING),
            has_waker: UnsafeCell::new(true),
            waker: UnsafeCell::new(MaybeUninit::new(cloned)),
            prev: UnsafeCell::new(None),
            next: UnsafeCell::new(None),
            _pin: PhantomPinned,
        });
    }
    // SAFETY: `q` holds `wait_lock` and `node` is pinned, initialized, and unlinked.
    unsafe { q.push_back(node) };
    *stage = STAGE_PARKED;
    Poll::Pending
}

impl<T> Drop for AcquireInit<'_, T> {
    #[inline]
    fn drop(&mut self) {
        if self.stage != STAGE_PARKED {
            return;
        }
        let node = NonNull::from(&self.waiter).cast::<Waiter>();
        let p = node.as_ptr();
        // SAFETY: `self.waiter` was initialized before entering `STAGE_PARKED`.
        let out = unsafe { (*p).outcome.load(Ordering::Acquire) };
        if out == OUTCOME_INITIALIZED {
            return;
        }
        if out == OUTCOME_PERMIT {
            self.cell.abort_init();
            return;
        }

        let mut q = self.cell.lock_waiters();
        // SAFETY: `self.waiter` is initialized and `q` synchronizes with release.
        let out = unsafe { (*p).outcome.load(Ordering::Relaxed) };
        if out == OUTCOME_INITIALIZED {
            return;
        }
        if out == OUTCOME_PERMIT {
            drop(q);
            self.cell.abort_init();
            return;
        }
        // SAFETY: `q` holds `wait_lock` and `node` is still linked while `out == OUTCOME_PENDING`.
        unsafe { q.remove(node) };
        // SAFETY: `self.waiter` is initialized and owned by `self`.
        let has_waker_cell = unsafe { (*p).has_waker.get() };
        // SAFETY: `q` holds `wait_lock`, granting exclusive access to `has_waker`.
        let has_waker = unsafe { *has_waker_cell };
        let waker = if has_waker {
            // SAFETY: `q` holds `wait_lock`, granting exclusive access to `has_waker`.
            unsafe { *has_waker_cell = false };
            // SAFETY: `self.waiter` is initialized and owned by `self`.
            let waker_cell = unsafe { (*p).waker.get() };
            // SAFETY: `has_waker` was `true`, so `waker` is initialized and exclusively owned here.
            Some(unsafe { waker_cell.cast::<Waker>().read() })
        } else {
            None
        };
        if q.is_empty() {
            let _ = self.cell.state.compare_exchange(
                INITING_WAITERS,
                INITING,
                Ordering::Release,
                Ordering::Relaxed,
            );
        }
        drop(q);
        drop(waker);
    }
}

/// A lookup needs no waiter or ownership guard unless its first poll misses.
enum Lookup<'a, T, F, Fut, M> {
    First(&'a OnceCell<T>, Option<(F, M)>),
    Init(Complete<InitState<'a, T, F, Fut>, M>),
}

impl<'a, T, F, Fut, M, O> Future for Lookup<'a, T, F, Fut, M>
where
    F: FnOnce() -> Fut,
    Fut: Future,
    M: Fn(InitResult<'a, T, Fut::Output>) -> O,
{
    type Output = O;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        // SAFETY: First has no structurally pinned fields. Once installed,
        // the Init future is never moved, even after its last poll.
        let this = unsafe { self.get_unchecked_mut() };
        loop {
            match this {
                Self::First(cell, args) => {
                    let (factory, finish) = args.take().expect("polled after completion");
                    if let Some(value) = cell.get() {
                        drop(factory);
                        return Poll::Ready(finish(InitResult::Existing(value)));
                    }
                    *this = Self::start(cell, factory, finish);
                }
                // SAFETY: Init is structurally pinned.
                Self::Init(init) => return unsafe { Pin::new_unchecked(init) }.poll(cx),
            }
        }
    }
}

impl<'a, T, F, Fut, M> Lookup<'a, T, F, Fut, M> {
    #[cold]
    #[inline(never)]
    fn start(cell: &'a OnceCell<T>, factory: F, finish: M) -> Self {
        let acquire = AcquireInit {
            cell,
            stage: STAGE_INIT,
            waiter: MaybeUninit::uninit(),
            _pin: PhantomPinned,
        };
        Self::Init(Complete::new(
            InitState::Waiting(acquire, Some(factory)),
            finish,
        ))
    }
}

enum InitState<'a, T, F, Fut> {
    Waiting(AcquireInit<'a, T>, Option<F>),
    // Drop the initializer before handing off ownership on cancellation or unwind.
    Running(Fut, Option<InitGuard<'a, T>>),
}

/// A produced value keeps the permit until its initializer has been dropped.
enum InitResult<'a, T, V> {
    Existing(&'a T),
    Produced(V, InitGuard<'a, T>),
}

impl<'a, T, F, Fut> Future for InitState<'a, T, F, Fut>
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    type Output = InitResult<'a, T, Fut::Output>;

    #[cold]
    #[inline(never)]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            // SAFETY: only the factory and guard move out. The two futures
            // are structurally pinned; Pin::set drops the old one in place.
            match unsafe { self.as_mut().get_unchecked_mut() } {
                Self::Waiting(acquire, factory) => {
                    let cell = acquire.cell;
                    // SAFETY: `acquire` stays pinned until the transition to Running.
                    let acquire = unsafe { Pin::new_unchecked(acquire) };
                    let Some(guard) = ready!(acquire.poll(cx)) else {
                        // SAFETY: `AcquireInit` observed publication of `INITIALIZED`.
                        let value = unsafe { &*cell.value.get().cast::<T>() };
                        return Poll::Ready(InitResult::Existing(value));
                    };
                    let future = factory.take().expect("factory runs once")();
                    self.set(Self::Running(future, Some(guard)));
                }
                Self::Running(future, guard) => {
                    // SAFETY: the running future is polled and dropped in place.
                    let future = unsafe { Pin::new_unchecked(future) };
                    let value = ready!(future.poll(cx));
                    let guard = guard.take().expect("initializer owns the permit");
                    return Poll::Ready(InitResult::Produced(value, guard));
                }
            }
        }
    }
}

impl<T> OnceCell<T> {
    const_fn! {
        /// Creates a new empty `OnceCell`.
        #[inline]
        pub const fn new() -> Self {
            Self::const_new()
        }
    }

    const_fn! {
        /// Creates a new empty `OnceCell` in a `const` context.
        #[inline]
        pub const fn const_new() -> Self {
            Self {
                state: AtomicU8::new(UNINIT),
                wait_lock: RawWaitLock::new(),
                waiters: UnsafeCell::new(WaitQueue::new()),
                value: UnsafeCell::new(MaybeUninit::uninit()),
            }
        }
    }

    /// Creates a new `OnceCell` optionally pre-populated with `value`.
    #[inline]
    pub fn new_with(value: Option<T>) -> Self {
        match value {
            Some(v) => Self::const_new_with(v),
            None => Self::const_new(),
        }
    }

    const_fn! {
        /// Creates a new `OnceCell` pre-populated with `value` in a `const` context.
        #[inline]
        pub const fn const_new_with(value: T) -> Self {
            Self {
                state: AtomicU8::new(INITIALIZED),
                wait_lock: RawWaitLock::new(),
                waiters: UnsafeCell::new(WaitQueue::new()),
                value: UnsafeCell::new(MaybeUninit::new(value)),
            }
        }
    }

    #[inline]
    fn with_state_mut<R>(&mut self, f: impl FnOnce(&mut u8) -> R) -> R {
        #[cfg(all(test, ruio_loom))]
        {
            self.state.with_mut(f)
        }
        #[cfg(not(all(test, ruio_loom)))]
        {
            f(self.state.get_mut())
        }
    }

    /// Returns `true` if this `OnceCell` has already been initialized.
    #[inline(always)]
    pub fn initialized(&self) -> bool {
        self.state.load(Ordering::Acquire) == INITIALIZED
    }

    /// Returns a reference to the initialized value, or `None` if uninitialized.
    #[inline(always)]
    pub fn get(&self) -> Option<&T> {
        if self.state.load(Ordering::Acquire) == INITIALIZED {
            // SAFETY: `Acquire` synchronizes with `INITIALIZED` publication.
            Some(unsafe { &*self.value.get().cast::<T>() })
        } else {
            None
        }
    }

    /// Returns a mutable reference to the initialized value, or `None` if
    /// uninitialized.
    #[inline]
    pub fn get_mut(&mut self) -> Option<&mut T> {
        if self.with_state_mut(|state| *state == INITIALIZED) {
            // SAFETY: `&mut self` guarantees exclusive access and initialized state.
            Some(unsafe { self.value.get_mut().assume_init_mut() })
        } else {
            None
        }
    }

    /// Sets the value of the `OnceCell` if it is currently uninitialized.
    #[inline]
    pub fn set(&self, value: T) -> Result<(), SetError<T>> {
        match self
            .state
            .compare_exchange(UNINIT, INITING, Ordering::Acquire, Ordering::Acquire)
        {
            Ok(_) => {
                // SAFETY: Transitioning `UNINIT -> INITING` grants exclusive write access.
                unsafe {
                    (*self.value.get()).write(value);
                }
                let prev = self.state.swap(INITIALIZED, Ordering::Release);
                if prev == INITING_WAITERS {
                    self.wake_all_initialized();
                }
                Ok(())
            }
            Err(INITIALIZED) => Err(SetError::AlreadyInitializedError(value)),
            Err(_) => Err(SetError::InitializingError(value)),
        }
    }

    /// Gets the initialized value, initializing it asynchronously with `f` if
    /// empty.
    #[inline]
    pub fn get_or_init<F, Fut>(&self, f: F) -> impl Future<Output = &T>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = T>,
    {
        self.initialize(f, |result| match result {
            InitResult::Existing(value) => value,
            InitResult::Produced(value, guard) => guard.commit(value),
        })
    }

    /// Gets the initialized value, or attempts to initialize it asynchronously
    /// with `f`.
    #[inline]
    pub fn get_or_try_init<E, F, Fut>(&self, f: F) -> impl Future<Output = Result<&T, E>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        self.initialize(f, |result| match result {
            InitResult::Existing(value) => Ok(value),
            InitResult::Produced(value, guard) => Ok(guard.commit(value?)),
        })
    }

    #[inline]
    fn initialize<'a, F, Fut, O>(
        &'a self,
        f: F,
        finish: impl Fn(InitResult<'a, T, Fut::Output>) -> O,
    ) -> impl Future<Output = O>
    where
        F: FnOnce() -> Fut,
        Fut: Future,
    {
        Lookup::First(self, Some((f, finish)))
    }

    /// Consumes the `OnceCell`, returning the wrapped value if initialized.
    #[inline]
    pub fn into_inner(mut self) -> Option<T> {
        self.take()
    }

    /// Takes the value out of this `OnceCell`, leaving it uninitialized.
    #[inline]
    pub fn take(&mut self) -> Option<T> {
        if self.with_state_mut(|state| {
            if *state != INITIALIZED {
                return false;
            }
            *state = UNINIT;
            true
        }) {
            // SAFETY: `&mut self` guarantees exclusive access and initialized state.
            Some(unsafe { self.value.get_mut().assume_init_read() })
        } else {
            None
        }
    }

    #[inline(always)]
    fn lock_waiters(&self) -> WaitGuard<'_, T> {
        self.wait_lock.lock();
        WaitGuard(self)
    }

    #[cold]
    #[inline(never)]
    fn wake_all_initialized(&self) {
        let mut q = self.lock_waiters();
        // SAFETY: `q` holds `wait_lock`.
        let Some(first) = (unsafe { q.pop_front() }) else {
            return;
        };
        // SAFETY: `q` holds `wait_lock` and `first` was just unlinked from `q`.
        let first_waker = unsafe { finish_waiter(first, OUTCOME_INITIALIZED) };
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
        // SAFETY: `q` holds `wait_lock`.
        while let Some(node) = unsafe { q.pop_front() } {
            // SAFETY: `q` holds `wait_lock` and `node` was just unlinked from `q`.
            if let Some(w) = unsafe { finish_waiter(node, OUTCOME_INITIALIZED) } {
                batch.push(w);
            }
        }
        drop(q);
        batch.wake_all();
    }

    #[inline]
    fn abort_init(&self) {
        if self
            .state
            .compare_exchange(INITING, UNINIT, Ordering::Release, Ordering::Relaxed)
            .is_ok()
        {
            return;
        }
        self.abort_init_slow();
    }

    #[cold]
    #[inline(never)]
    fn abort_init_slow(&self) {
        let mut q = self.lock_waiters();
        // SAFETY: `q` holds `wait_lock`.
        if let Some(node) = unsafe { q.pop_front() } {
            if q.is_empty() {
                self.state.store(INITING, Ordering::Relaxed);
            }
            // SAFETY: `q` holds `wait_lock` and `node` was just unlinked from `q`.
            let waker = unsafe { finish_waiter(node, OUTCOME_PERMIT) };
            drop(q);
            if let Some(w) = waker {
                w.wake();
            }
            return;
        }
        self.state.store(UNINIT, Ordering::Release);
    }
}

impl<T> Drop for OnceCell<T> {
    #[inline]
    fn drop(&mut self) {
        if self.with_state_mut(|state| *state == INITIALIZED) {
            // SAFETY: `&mut self` guarantees exclusive access and initialized state.
            unsafe {
                self.value.get_mut().assume_init_drop();
            }
        }
    }
}

impl<T> Default for OnceCell<T> {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl<T> From<T> for OnceCell<T> {
    #[inline]
    fn from(value: T) -> Self {
        Self::const_new_with(value)
    }
}

impl<T: Clone> Clone for OnceCell<T> {
    fn clone(&self) -> Self {
        Self::new_with(self.get().cloned())
    }
}

impl<T: fmt::Debug> fmt::Debug for OnceCell<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_tuple("OnceCell");
        if let Some(v) = self.get() {
            d.field(v);
        }
        d.finish()
    }
}

impl<T: PartialEq> PartialEq for OnceCell<T> {
    fn eq(&self, other: &Self) -> bool {
        self.get() == other.get()
    }
}

impl<T: Eq> Eq for OnceCell<T> {}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom)))]
mod tests;
