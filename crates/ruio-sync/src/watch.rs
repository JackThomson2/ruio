//! Single-producer, multi-consumer latest-value watch channel.
//!
//! Drop-in replacement for `tokio::sync::watch` (`channel`, [`Sender`],
//! [`Receiver`], [`Ref`], [`Changed`], and [`error`]):
//!
//! - Packs the `CLOSED` flag (bit `0`), a 4-bit registered-waiter shard mask
//!   (bits `1..5`), and a wrapping 59-bit version counter (bits `5..64`) into
//!   a single `AtomicU64` (`Shared::state`).
//! - Uses 4 lightweight `WaitMutex` intrusive waiter shards instead of
//!   Tokio's 8-`Notify` `BigNotify`: `Sender::send*` claims the shard mask when
//!   publishing the version, drains only the claimed shards, and wakes outside
//!   all locks. A single waiter is woken directly; multiple wakers go through
//!   a `WakeBatch` with 32 inline slots.
//! - Uses `WaitRwLock<T>` (unpoisoned on panic, eliminating
//!   `catch_unwind` in `send_if_modified` and `wait_for`) and a single 32-byte
//!   [`Notify`] for `Sender::closed()`.
//! - `Changed::poll` checks `state` before touching any shard, checks
//!   `crate::coop::poll_proceed` only on `Ready` returns before updating
//!   the receiver's observed version (preserving cancel safety), skips locking
//!   on same-waker re-polls, and drops lock-free once woken.

use std::cell::UnsafeCell;
use std::fmt;
use std::future::Future;
use std::marker::PhantomPinned;
use std::mem::{self, MaybeUninit};
use std::ops;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::ptr::{NonNull, addr_of};
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};

use crate::notify::{Notify, WakeBatch, waker_eq};
#[cfg(not(all(test, ruio_loom)))]
use crate::park::{WaitRwLock as RwLock, WaitRwLockReadGuard as RwLockReadGuard};
use crate::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering, fence};
use crate::sync::lock::WaitMutex as Mutex;

#[cfg(all(test, ruio_loom))]
use self::model_lock::{RwLock, RwLockReadGuard};

const NUM_SHARDS: usize = 4;

/// Bit `0`: all [`Sender`] handles have been dropped.
const W_CLOSED: u64 = 1 << 0;
/// Bits `1..5`: one registration bit per waiter shard, claimed at publication.
const SHARD_MASK: u64 = 0b1111 << 1;
/// Bits `5..64`: the version counter wraps to zero after adding `VER_STEP`
/// to `VER_MASK`.
const VER_STEP: u64 = 1 << 5;
const VER_MASK: u64 = !(W_CLOSED | SHARD_MASK);

const STAGE_IDLE: u8 = 0;
const STAGE_PARKED: u8 = 1;

/// Watch channel error types.
pub mod error {
    use std::error::Error;
    use std::fmt;

    /// Error produced when sending a value fails because no receivers exist.
    #[derive(PartialEq, Eq, Clone, Copy)]
    pub struct SendError<T>(pub T);

    impl<T> fmt::Debug for SendError<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("SendError").finish_non_exhaustive()
        }
    }

    impl<T> fmt::Display for SendError<T> {
        fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(fmt, "channel closed")
        }
    }

    impl<T> Error for SendError<T> {}

    /// Error produced when receiving a change notification after all senders
    /// have been dropped.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct RecvError(pub(super) ());

    impl fmt::Display for RecvError {
        fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(fmt, "channel closed")
        }
    }

    impl Error for RecvError {}
}

pub use self::error::{RecvError, SendError};

struct WatchWaiter {
    woken: AtomicU8,
    has_waker: UnsafeCell<bool>,
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<Option<NonNull<WatchWaiter>>>,
    next: UnsafeCell<Option<NonNull<WatchWaiter>>>,
    _pin: PhantomPinned,
}

// SAFETY: `woken` is atomic; `has_waker`, `waker`, `prev`, and `next` are
// mutated exclusively under the owning shard's mutex (and `Waker: Send`).
unsafe impl Send for WatchWaiter {}
// SAFETY: Shared references to `WatchWaiter` only access atomic `woken` or
// fields synchronized by the owning shard's mutex.
unsafe impl Sync for WatchWaiter {}

impl WatchWaiter {
    #[inline]
    fn new() -> Self {
        Self {
            woken: AtomicU8::new(0),
            has_waker: UnsafeCell::new(false),
            waker: UnsafeCell::new(MaybeUninit::uninit()),
            prev: UnsafeCell::new(None),
            next: UnsafeCell::new(None),
            _pin: PhantomPinned,
        }
    }
}

struct WatchList {
    head: Option<NonNull<WatchWaiter>>,
    tail: Option<NonNull<WatchWaiter>>,
}

// SAFETY: Access to `WatchList` and its linked `WatchWaiter` nodes is
// synchronized by its enclosing `WaitMutex`.
unsafe impl Send for WatchList {}

impl WatchList {
    #[inline]
    const fn new() -> Self {
        Self {
            head: None,
            tail: None,
        }
    }

    /// Push `node` onto the tail of the intrusive list.
    ///
    /// # Safety
    /// Caller holds the owning shard mutex and `node` is pinned and unlinked.
    #[inline]
    unsafe fn push_back(&mut self, node: NonNull<WatchWaiter>) {
        let ptr = node.as_ptr();
        // SAFETY: `node` is a live pinned `WatchWaiter` under the shard mutex.
        let prev = unsafe { (*ptr).prev.get() };
        // SAFETY: Caller holds the owning shard mutex.
        unsafe { *prev = self.tail };
        // SAFETY: `node` is a live pinned `WatchWaiter` under the shard mutex.
        let next = unsafe { (*ptr).next.get() };
        // SAFETY: Caller holds the owning shard mutex.
        unsafe { *next = None };
        if let Some(tail) = self.tail {
            // SAFETY: `tail` is linked in this shard list under the shard mutex.
            let tail_next = unsafe { (*tail.as_ptr()).next.get() };
            // SAFETY: Caller holds the owning shard mutex.
            unsafe { *tail_next = Some(node) };
        } else {
            self.head = Some(node);
        }
        self.tail = Some(node);
    }

    /// Unlink `node` from the intrusive list.
    ///
    /// # Safety
    /// Caller holds the owning shard mutex and `node` is currently linked in
    /// `self`.
    #[inline]
    unsafe fn remove(&mut self, node: NonNull<WatchWaiter>) {
        let ptr = node.as_ptr();
        // SAFETY: `node` is linked in this shard list under the shard mutex.
        let prev_slot = unsafe { (*ptr).prev.get() };
        // SAFETY: Caller holds the owning shard mutex.
        let prev = unsafe { (*prev_slot).take() };
        // SAFETY: `node` is linked in this shard list under the shard mutex.
        let next_slot = unsafe { (*ptr).next.get() };
        // SAFETY: Caller holds the owning shard mutex.
        let next = unsafe { (*next_slot).take() };
        match prev {
            Some(p) => {
                // SAFETY: `p` is linked in this shard list under the shard mutex.
                let p_next = unsafe { (*p.as_ptr()).next.get() };
                // SAFETY: Caller holds the owning shard mutex.
                unsafe { *p_next = next };
            }
            None => self.head = next,
        }
        match next {
            Some(n) => {
                // SAFETY: `n` is linked in this shard list under the shard mutex.
                let n_prev = unsafe { (*n.as_ptr()).prev.get() };
                // SAFETY: Caller holds the owning shard mutex.
                unsafe { *n_prev = prev };
            }
            None => self.tail = prev,
        }
    }
}

/// Derive a shard index in `0..NUM_SHARDS` from the pinned waiter's address
/// via a single Fibonacci hash multiply, avoiding TLS/RNG overhead and
/// power-of-two allocator stride aliasing.
#[inline(always)]
fn shard_for(node: NonNull<WatchWaiter>) -> usize {
    let addr = node.as_ptr() as usize;
    ((addr.wrapping_mul(0x9e37_79b9_7f4a_7c15_u64 as usize)) >> (usize::BITS - 2)) & 3
}

/// Take the waker out of an unlinked single waiter and publish `woken = 1`.
///
/// # Safety
/// Caller holds the owning shard mutex and has already unlinked `node` from its
/// shard list. Caller must never access `node` after this call returns.
#[inline]
unsafe fn take_and_mark_woken(node: NonNull<WatchWaiter>) -> Option<Waker> {
    let ptr = node.as_ptr();
    // SAFETY: Caller holds the shard mutex; `node` is alive until `woken` store.
    let prev_slot = unsafe { (*ptr).prev.get() };
    // SAFETY: Exclusive access to `node.prev` under the shard mutex.
    unsafe { *prev_slot = None };
    // SAFETY: Caller holds the shard mutex; `node` is alive until `woken` store.
    let next_slot = unsafe { (*ptr).next.get() };
    // SAFETY: Exclusive access to `node.next` under the shard mutex.
    unsafe { *next_slot = None };
    // SAFETY: Caller holds the shard mutex; `node` is alive until `woken` store.
    let has_waker_slot = unsafe { (*ptr).has_waker.get() };
    // SAFETY: Exclusive access to `node.has_waker` under the shard mutex.
    let has_waker = unsafe { *has_waker_slot };
    let w = if has_waker {
        // SAFETY: Exclusive access to `node.has_waker` under the shard mutex.
        unsafe { *has_waker_slot = false };
        // SAFETY: Caller holds the shard mutex; `node` is alive until `woken` store.
        let waker_slot = unsafe { (*ptr).waker.get() };
        // SAFETY: `has_waker` was true and caller holds the shard mutex.
        Some(unsafe { waker_slot.cast::<Waker>().read() })
    } else {
        None
    };
    // SAFETY: Final access to `node` under the shard mutex; `Release` publishes wake.
    unsafe { (*ptr).woken.store(1, Ordering::Release) };
    w
}

/// Drain every waiter in `list` and push extracted wakers into `batch`.
///
/// # Safety
/// Caller holds the owning shard mutex.
#[inline]
unsafe fn drain_shard_into(list: &mut WatchList, batch: &mut WakeBatch) {
    let mut cur = list.head.take();
    list.tail = None;
    while let Some(node) = cur {
        let ptr = node.as_ptr();
        // SAFETY: Node is owned by the shard lock until `woken.store(1, Release)`.
        let next_slot = unsafe { (*ptr).next.get() };
        // SAFETY: Exclusive access to `node.next` under the shard lock.
        cur = unsafe { (*next_slot).take() };
        // SAFETY: Node is owned by the shard lock until `woken.store(1, Release)`.
        let prev_slot = unsafe { (*ptr).prev.get() };
        // SAFETY: Exclusive access to `node.prev` under the shard lock.
        unsafe { *prev_slot = None };
        // SAFETY: Node is owned by the shard lock until `woken.store(1, Release)`.
        let has_waker_slot = unsafe { (*ptr).has_waker.get() };
        // SAFETY: Exclusive access to `node.has_waker` under the shard lock.
        let has_waker = unsafe { *has_waker_slot };
        if has_waker {
            // SAFETY: Exclusive access to `node.has_waker` under the shard lock.
            unsafe { *has_waker_slot = false };
            // SAFETY: Node is owned by the shard lock until `woken.store(1, Release)`.
            let waker_slot = unsafe { (*ptr).waker.get() };
            // SAFETY: `has_waker` was true and caller holds the shard lock.
            let w = unsafe { waker_slot.cast::<Waker>().read() };
            batch.push(w);
        }
        // SAFETY: Final access to `node` under the shard lock; `Release` publishes wake.
        unsafe { (*ptr).woken.store(1, Ordering::Release) };
    }
}

struct Shared<T> {
    /// The most recently sent value.
    value: RwLock<T>,
    /// Bit `0` = `W_CLOSED`, bits `1..5` = registered shard bitmask,
    /// bits `5..64` = 59-bit version counter.
    ///
    /// A parked waiter is covered by either a set shard bit or a claimed drain.
    /// Bits are conservative: a delayed drain can leave a bit for an empty shard.
    state: AtomicU64,
    /// Number of live [`Receiver`] handles.
    ref_rx: AtomicUsize,
    /// Number of live [`Sender`] handles.
    ref_tx: AtomicUsize,
    /// Wakes tasks waiting in [`Sender::closed`].
    notify_tx: Notify,
    /// Sharded intrusive waiter lists for tasks parked in [`Receiver::changed`].
    shards: [Mutex<WatchList>; NUM_SHARDS],
}

impl<T: fmt::Debug> fmt::Debug for Shared<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = self.state.load(Ordering::Acquire);
        f.debug_struct("Shared")
            .field("value", &self.value)
            .field("version", &(s >> 5))
            .field("is_closed", &((s & W_CLOSED) != 0))
            .field("ref_count_rx", &self.ref_rx)
            .finish()
    }
}

impl<T> Shared<T> {
    #[inline]
    fn new(init: T, ref_rx: usize) -> Self {
        Self {
            value: RwLock::new(init),
            state: AtomicU64::new(0),
            ref_rx: AtomicUsize::new(ref_rx),
            ref_tx: AtomicUsize::new(1),
            notify_tx: Notify::const_new(),
            shards: [
                Mutex::new(WatchList::new()),
                Mutex::new(WatchList::new()),
                Mutex::new(WatchList::new()),
                Mutex::new(WatchList::new()),
            ],
        }
    }

    // Drain a nonempty mask of claimed shards. Leave any newer bits alone,
    // even if we also drain late registrations. Woken receivers recheck the
    // version and closure before completing.
    #[inline(never)]
    fn wake_shards(&self, mut mask: u64) {
        // Fast path: exactly one shard was claimed.
        if (mask & (mask - 1)) == 0 {
            let shard = (mask.trailing_zeros() - 1) as usize;
            let single = {
                let mut list = self.shards[shard].lock();
                let Some(head) = list.head else {
                    return;
                };
                // SAFETY: `head` is linked in `list` while we hold the shard lock.
                let next_slot = unsafe { (*head.as_ptr()).next.get() };
                // SAFETY: Exclusive access to `head.next` under the shard lock.
                if unsafe { (*next_slot).is_none() } {
                    list.head = None;
                    list.tail = None;
                    // SAFETY: `head` was just unlinked under the shard lock.
                    unsafe { take_and_mark_woken(head) }
                } else {
                    let mut batch = WakeBatch::new();
                    // SAFETY: We hold `shards[shard].lock()`.
                    unsafe { drain_shard_into(&mut list, &mut batch) };
                    drop(list);
                    batch.wake_all();
                    return;
                }
            };
            if let Some(w) = single {
                w.wake();
            }
            return;
        }

        // General path: 2..=4 claimed shards — drain all into one batch, then
        // wake every receiver outside all locks.
        let mut batch = WakeBatch::new();
        while mask != 0 {
            let tz = mask.trailing_zeros();
            mask &= mask - 1;
            let shard = (tz - 1) as usize;
            let mut list = self.shards[shard].lock();
            if list.head.is_some() {
                // SAFETY: We hold `shards[shard].lock()`.
                unsafe { drain_shard_into(&mut list, &mut batch) };
            }
        }
        batch.wake_all();
    }
}

/// Creates a new watch channel, returning the [`Sender`] and [`Receiver`]
/// handles.
///
/// The initial value `init` is considered already seen by the returned
/// [`Receiver`].
#[inline]
pub fn channel<T>(init: T) -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared::new(init, 1));
    let tx = Sender {
        shared: shared.clone(),
    };
    let rx = Receiver {
        shared,
        version: 0,
        poll_waiter: None,
    };
    (tx, rx)
}

/// Sends values to all associated [`Receiver`] handles.
#[derive(Debug)]
pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

impl<T: UnwindSafe + RefUnwindSafe> UnwindSafe for Sender<T> {}
impl<T: UnwindSafe + RefUnwindSafe> RefUnwindSafe for Sender<T> {}

impl<T> Clone for Sender<T> {
    #[inline]
    fn clone(&self) -> Self {
        self.shared.ref_tx.fetch_add(1, Ordering::Relaxed);
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T: Default> Default for Sender<T> {
    #[inline]
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> Sender<T> {
    /// Creates a [`Sender`] with no receivers currently attached.
    ///
    /// Calling [`Self::send`] fails until at least one [`Receiver`] is created
    /// via [`Self::subscribe`].
    #[inline]
    pub fn new(init: T) -> Self {
        Self {
            shared: Arc::new(Shared::new(init, 0)),
        }
    }

    /// Sends a new value via the channel, notifying all receivers.
    ///
    /// Fails with [`error::SendError`] (without updating the stored value) if
    /// no receivers currently exist.
    #[inline]
    pub fn send(&self, value: T) -> Result<(), error::SendError<T>> {
        if self.receiver_count() == 0 {
            return Err(error::SendError(value));
        }
        self.send_replace(value);
        Ok(())
    }

    /// Modifies the watched value in-place and notifies all receivers.
    ///
    /// Succeeds even when no receivers currently exist. If `modify` panics,
    /// receivers are not notified and the lock is not poisoned.
    #[inline]
    pub fn send_modify<F>(&self, modify: F)
    where
        F: FnOnce(&mut T),
    {
        self.send_if_modified(|value| {
            modify(value);
            true
        });
    }

    /// Conditionally modifies the watched value in-place, notifying receivers
    /// only when `modify` returns `true`.
    ///
    /// Succeeds even when no receivers currently exist. If `modify` panics,
    /// receivers are not notified and the lock is not poisoned.
    #[inline]
    pub fn send_if_modified<F>(&self, modify: F) -> bool
    where
        F: FnOnce(&mut T) -> bool,
    {
        let mask = {
            let mut lock = self.shared.value.write();
            if !modify(&mut lock) {
                return false;
            }
            self.publish_version()
        };
        if mask != 0 {
            self.shared.wake_shards(mask);
        }
        true
    }

    /// Publish a new version and return the registered shards to drain.
    ///
    /// The caller holds the value write lock, serializing all version updates
    /// and keeping the version matched to the value. `&self` keeps the channel
    /// open, so only shard bits can change between the load and swap.
    #[inline]
    fn publish_version(&self) -> u64 {
        let state = &self.shared.state;
        let version = state.load(Ordering::Relaxed) & VER_MASK;
        state.swap(version.wrapping_add(VER_STEP), Ordering::AcqRel) & SHARD_MASK
    }

    /// Replaces the watched value, notifies all receivers, and returns the
    /// previous value.
    ///
    /// Succeeds even when no receivers currently exist.
    #[inline]
    pub fn send_replace(&self, mut value: T) -> T {
        self.send_modify(|old| mem::swap(old, &mut value));
        value
    }

    /// Returns a read-locked reference to the most recently sent value.
    ///
    /// [`Ref::has_changed`] is always `false` for sender borrows.
    #[inline]
    pub fn borrow(&self) -> Ref<'_, T> {
        let inner = self.shared.value.read();
        Ref {
            inner,
            has_changed: false,
        }
    }

    /// Returns `true` if no receivers currently exist.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.receiver_count() == 0
    }

    /// Completes when all receivers have been dropped.
    ///
    /// Cancel safe.
    pub async fn closed(&self) {
        consume_coop().await;
        while self.shared.ref_rx.load(Ordering::SeqCst) > 0 {
            let notified = self.shared.notify_tx.notified();
            if self.shared.ref_rx.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }

    /// Creates a new [`Receiver`] connected to this `Sender`.
    ///
    /// The current value is initially marked as seen by the new receiver.
    #[inline]
    pub fn subscribe(&self) -> Receiver<T> {
        let shared = self.shared.clone();
        let version = shared.state.load(Ordering::Acquire) & VER_MASK;
        Receiver::from_shared(version, shared)
    }

    /// Returns the number of live [`Receiver`] handles.
    #[inline]
    pub fn receiver_count(&self) -> usize {
        self.shared.ref_rx.load(Ordering::Relaxed)
    }

    /// Returns the number of live [`Sender`] handles.
    #[inline]
    pub fn sender_count(&self) -> usize {
        self.shared.ref_tx.load(Ordering::Relaxed)
    }

    /// Returns `true` if both senders belong to the same channel.
    #[inline]
    pub fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }
}

impl<T> Drop for Sender<T> {
    #[inline]
    fn drop(&mut self) {
        if self.shared.ref_tx.fetch_sub(1, Ordering::AcqRel) == 1 {
            // All sends precede their sender's refcount decrement, and the
            // final decrement acquires earlier ones. Preserve the final
            // version while closing and claiming the shards.
            let state = &self.shared.state;
            let version = state.load(Ordering::Relaxed) & VER_MASK;
            let mask = state.swap(version | W_CLOSED, Ordering::AcqRel) & SHARD_MASK;
            if mask != 0 {
                self.shared.wake_shards(mask);
            }
        }
    }
}

struct PollWaiter {
    waiter: WatchWaiter,
    shard: u8,
    stage: u8,
}

impl fmt::Debug for PollWaiter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PollWaiter").finish_non_exhaustive()
    }
}

// SAFETY: `WatchWaiter` is synchronized by the channel's shard mutex and
// `woken: AtomicU8`, and `Box<PollWaiter>` keeps its heap address fixed across
// moves of `Receiver<T>`.
unsafe impl Send for PollWaiter {}
// SAFETY: `&Receiver<T>` never accesses `poll_waiter`.
unsafe impl Sync for PollWaiter {}

impl PollWaiter {
    fn new() -> Self {
        Self {
            waiter: WatchWaiter::new(),
            shard: 0,
            stage: STAGE_IDLE,
        }
    }

    fn unlink<T>(&mut self, shared: &Shared<T>) {
        unlink_waiter(shared, &self.waiter, self.shard, &mut self.stage);
    }
}

/// Receives values from the associated [`Sender`].
#[derive(Debug)]
pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
    /// Last observed version (bits `0..5` are always zero).
    version: u64,
    /// Lazily allocated heap waiter used only when [`Self::poll_changed`] parks.
    poll_waiter: Option<Box<PollWaiter>>,
}

impl<T: UnwindSafe + RefUnwindSafe> UnwindSafe for Receiver<T> {}
impl<T: UnwindSafe + RefUnwindSafe> RefUnwindSafe for Receiver<T> {}

impl<T> Receiver<T> {
    #[inline]
    fn from_shared(version: u64, shared: Arc<Shared<T>>) -> Self {
        shared.ref_rx.fetch_add(1, Ordering::Relaxed);
        Self {
            shared,
            version,
            poll_waiter: None,
        }
    }

    #[inline]
    fn unlink_poll_waiter(&mut self) {
        if let Some(slot) = self.poll_waiter.as_mut() {
            slot.unlink(&self.shared);
        }
    }

    /// Returns a read-locked reference to the latest value without marking it
    /// as seen.
    #[inline]
    pub fn borrow(&self) -> Ref<'_, T> {
        let inner = self.shared.value.read();
        // The writer published the version before releasing the value lock,
        // so `Relaxed` observes the exact version of `inner`.
        let new_version = self.shared.state.load(Ordering::Relaxed) & VER_MASK;
        let has_changed = self.version != new_version;
        Ref { inner, has_changed }
    }

    /// Returns a read-locked reference to the latest value and marks it seen.
    #[inline]
    pub fn borrow_and_update(&mut self) -> Ref<'_, T> {
        let inner = self.shared.value.read();
        let new_version = self.shared.state.load(Ordering::Relaxed) & VER_MASK;
        let has_changed = self.version != new_version;
        self.version = new_version;
        Ref { inner, has_changed }
    }

    /// Checks whether the channel holds a value not yet marked seen.
    ///
    /// Returns `Err(RecvError)` if and only if all senders have been dropped.
    #[inline]
    pub fn has_changed(&self) -> Result<bool, error::RecvError> {
        let state = self.shared.state.load(Ordering::Acquire);
        if (state & W_CLOSED) != 0 {
            return Err(error::RecvError(()));
        }
        Ok(self.version != (state & VER_MASK))
    }

    /// Marks the current value as unseen so the next [`Self::changed`] call
    /// returns immediately.
    #[inline]
    pub fn mark_changed(&mut self) {
        self.version = self.version.wrapping_sub(VER_STEP);
    }

    /// Marks the current value as seen.
    #[inline]
    pub fn mark_unchanged(&mut self) {
        self.version = self.shared.state.load(Ordering::Acquire) & VER_MASK;
    }

    /// Waits for a change notification, then marks the current value as seen.
    ///
    /// Returns `Err(RecvError)` only when all senders have been dropped and
    /// the current value has already been marked seen. Cancel safe.
    #[inline]
    pub fn changed(&mut self) -> Changed<'_, T> {
        self.unlink_poll_waiter();
        Changed {
            shared: &self.shared,
            version: &mut self.version,
            waiter: WatchWaiter::new(),
            shard: 0,
            stage: STAGE_IDLE,
        }
    }

    /// Polls for a change notification without pinning a separate [`Changed`]
    /// future, marking the latest value as seen when ready.
    ///
    /// Returns `Poll::Ready(Err(RecvError))` once all senders have dropped and
    /// the latest value has already been marked seen.
    pub fn poll_changed(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), error::RecvError>> {
        if self.poll_waiter.is_none() {
            let state = self.shared.state.load(Ordering::Acquire);
            let new_ver = state & VER_MASK;
            if new_ver != self.version {
                let coop = ready!(crate::coop::poll_proceed(cx));
                self.version = new_ver;
                coop.made_progress();
                return Poll::Ready(Ok(()));
            }
            if (state & W_CLOSED) != 0 {
                let coop = ready!(crate::coop::poll_proceed(cx));
                coop.made_progress();
                return Poll::Ready(Err(error::RecvError(())));
            }
        }
        let slot = self
            .poll_waiter
            .get_or_insert_with(|| Box::new(PollWaiter::new()));
        let node = NonNull::from(&slot.waiter);
        // SAFETY: `slot` lives in a `Box` whose heap address stays pinned
        // until unlinked in `unlink_poll_waiter` or `Receiver::drop`.
        unsafe {
            poll_changed(
                &self.shared,
                &mut self.version,
                &mut slot.shard,
                &mut slot.stage,
                node,
                cx,
            )
        }
    }

    /// Waits for a value matching `f` and returns a read-locked [`Ref`] to it.
    ///
    /// Evaluates `f` on the current value before waiting. If all senders drop
    /// before `f` returns `true`, guarantees `f` was evaluated on the final
    /// value before returning `Err(RecvError)`. Cancel safe and does not
    /// poison the channel if `f` panics.
    #[expect(
        clippy::manual_async_fn,
        reason = "capturing f directly avoids a second predicate slot across suspension"
    )]
    pub fn wait_for(
        &mut self,
        mut f: impl FnMut(&T) -> bool,
    ) -> impl Future<Output = Result<Ref<'_, T>, error::RecvError>> {
        async move {
            self.unlink_poll_waiter();
            consume_coop().await;
            let initial_version = self.version;
            let mut closed = false;
            loop {
                {
                    let inner = self.shared.value.read();
                    let new_version = self.shared.state.load(Ordering::Relaxed) & VER_MASK;
                    let step_changed = self.version != new_version;
                    self.version = new_version;

                    if (!closed || step_changed) && f(&inner) {
                        return Ok(Ref {
                            inner,
                            has_changed: initial_version != new_version,
                        });
                    }
                }

                if closed {
                    return Err(error::RecvError(()));
                }

                let changed = Changed {
                    shared: &self.shared,
                    version: &mut self.version,
                    waiter: WatchWaiter::new(),
                    shard: 0,
                    stage: STAGE_IDLE,
                };
                closed = changed.await.is_err();
            }
        }
    }

    /// Returns `true` if both receivers belong to the same channel.
    #[inline]
    pub fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }
}

impl<T> Clone for Receiver<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self::from_shared(self.version, self.shared.clone())
    }
}

impl<T> Drop for Receiver<T> {
    #[inline]
    fn drop(&mut self) {
        self.unlink_poll_waiter();
        if self.shared.ref_rx.fetch_sub(1, Ordering::AcqRel) == 1 {
            // Pair with `Sender::closed()`'s `SeqCst` load of `ref_rx` and
            // `Notify::notified()`'s `SeqCst` epoch snapshot.
            fence(Ordering::SeqCst);
            self.shared.notify_tx.notify_waiters();
        }
    }
}

/// Read-locked reference to the current value in a watch channel.
///
/// `!Send` so it cannot be held across `.await` points in `Send` futures.
#[derive(Debug)]
pub struct Ref<'a, T> {
    inner: RwLockReadGuard<'a, T>,
    has_changed: bool,
}

impl<T> Ref<'_, T> {
    /// Returns `true` if the borrowed value had not yet been marked seen when
    /// this `Ref` was created. Always `false` for [`Sender::borrow`].
    #[inline]
    pub fn has_changed(&self) -> bool {
        self.has_changed
    }
}

impl<T> ops::Deref for Ref<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        &self.inner
    }
}

/// Future returned by [`Receiver::changed`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Changed<'a, T> {
    shared: &'a Shared<T>,
    version: &'a mut u64,
    waiter: WatchWaiter,
    shard: u8,
    stage: u8,
}

impl<T> fmt::Debug for Changed<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Changed").finish_non_exhaustive()
    }
}

#[inline]
unsafe fn poll_changed<T>(
    shared: &Shared<T>,
    version: &mut u64,
    shard_slot: &mut u8,
    stage: &mut u8,
    node: NonNull<WatchWaiter>,
    cx: &mut Context<'_>,
) -> Poll<Result<(), error::RecvError>> {
    loop {
        if *stage == STAGE_PARKED {
            let ptr = node.as_ptr();
            // SAFETY: `node` is pinned and alive for the duration of `poll`.
            if unsafe { (*ptr).woken.load(Ordering::Acquire) } != 0 {
                *stage = STAGE_IDLE;
            } else {
                // SAFETY: `node` is pinned and alive for the duration of `poll`.
                let stored = unsafe { (*ptr).waker.get() }.cast::<Waker>();
                // SAFETY: While `STAGE_PARKED` and `woken == 0`, `waker` is
                // initialized and senders only perform read-only `ptr::read`.
                if unsafe { waker_eq(stored, cx.waker()) } {
                    return Poll::Pending;
                }
                // Clone outside the shard lock so user waker code never runs
                // while holding it.
                let cloned = cx.waker().clone();
                let shard = *shard_slot as usize;
                let guard = shared.shards[shard].lock();
                // SAFETY: Shard lock synchronizes with `drain_shard_into`.
                if unsafe { (*ptr).woken.load(Ordering::Relaxed) } != 0 {
                    drop(guard);
                    drop(cloned);
                    *stage = STAGE_IDLE;
                } else {
                    // SAFETY: `node` is pinned and alive under the shard lock.
                    let waker_slot = unsafe { (*ptr).waker.get() };
                    // SAFETY: Still parked with `woken == 0` under shard lock; `waker` is initialized.
                    let old = unsafe { waker_slot.cast::<Waker>().read() };
                    // SAFETY: Exclusive access to `node.waker` under the shard lock.
                    unsafe { (*waker_slot).write(cloned) };
                    drop(guard);
                    drop(old);
                    return Poll::Pending;
                }
            }
        }

        // Fast check: unseen version or channel close.
        let s = shared.state.load(Ordering::Acquire);
        let new_ver = s & VER_MASK;
        if new_ver != *version {
            let coop = ready!(crate::coop::poll_proceed(cx));
            coop.made_progress();
            *version = new_ver;
            return Poll::Ready(Ok(()));
        }
        if (s & W_CLOSED) != 0 {
            let coop = ready!(crate::coop::poll_proceed(cx));
            coop.made_progress();
            return Poll::Ready(Err(error::RecvError(())));
        }

        // Park on one of the 4 shards; clone the waker outside the lock.
        let shard = shard_for(node);
        let bit = 1u64 << (1 + shard);
        let cloned = cx.waker().clone();
        let mut list = shared.shards[shard].lock();
        let ptr = node.as_ptr();
        // SAFETY: `node` is pinned and unlinked while we hold `shards[shard].lock()`.
        unsafe { (*ptr).woken.store(0, Ordering::Relaxed) };
        // SAFETY: `node` is pinned and alive under `shards[shard].lock()`.
        let has_waker_slot = unsafe { (*ptr).has_waker.get() };
        // SAFETY: Exclusive access to `node.has_waker` under `shards[shard].lock()`.
        unsafe { *has_waker_slot = true };
        // SAFETY: `node` is pinned and alive under `shards[shard].lock()`.
        let waker_slot = unsafe { (*ptr).waker.get() };
        // SAFETY: Exclusive access to `node.waker` under `shards[shard].lock()`.
        unsafe { (*waker_slot).write(cloned) };
        // SAFETY: We hold `shards[shard].lock()` and `node` is pinned and unlinked.
        unsafe { list.push_back(node) };

        // Single-word modification order with `Sender::send_*` / `Sender::drop`:
        // either we observe the sender's new version/close in `prev`, or the
        // sender claims our shard bit `bit` and drains `shards[shard]`.
        let prev = shared.state.fetch_or(bit, Ordering::AcqRel);
        if (prev & VER_MASK) != *version || (prev & W_CLOSED) != 0 {
            // SAFETY: We still hold `shards[shard].lock()` since `push_back`.
            unsafe { list.remove(node) };
            if list.head.is_none() {
                shared.state.fetch_and(!bit, Ordering::Release);
            }
            // SAFETY: Exclusive access to `node.has_waker` under `shards[shard].lock()`.
            unsafe { *has_waker_slot = false };
            // SAFETY: We wrote `waker` above and still hold `shards[shard].lock()`.
            let w = unsafe { waker_slot.cast::<Waker>().read() };
            drop(list);
            drop(w);
            continue;
        }

        *shard_slot = shard as u8;
        *stage = STAGE_PARKED;
        return Poll::Pending;
    }
}

impl<T> Future for Changed<'_, T> {
    type Output = Result<(), error::RecvError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; we never move out of `this` and only project
        // `waiter` through a raw pointer.
        let this = unsafe { self.get_unchecked_mut() };
        let shared = this.shared;
        let version = &mut *this.version;
        let shard = &mut this.shard;
        let stage = &mut this.stage;
        let waiter_ptr = addr_of!(this.waiter).cast_mut();
        // SAFETY: `waiter_ptr` points to a field of a live `&mut Self`.
        let node = unsafe { NonNull::new_unchecked(waiter_ptr) };
        // SAFETY: `self` is pinned and `Drop` unlinks `waiter` before deallocation.
        unsafe { poll_changed(shared, version, shard, stage, node, cx) }
    }
}

#[inline]
fn unlink_waiter<T>(shared: &Shared<T>, waiter: &WatchWaiter, shard: u8, stage: &mut u8) {
    if *stage != STAGE_PARKED {
        return;
    }
    *stage = STAGE_IDLE;
    // Fast lock-free drop: sender already unlinked us and took the waker.
    if waiter.woken.load(Ordering::Acquire) != 0 {
        return;
    }
    let shard = shard as usize;
    let mut list = shared.shards[shard].lock();
    let waker = if waiter.woken.load(Ordering::Relaxed) == 0 {
        let node = NonNull::from(waiter);
        // SAFETY: Still parked in `list` while `woken == 0`.
        unsafe { list.remove(node) };
        if list.head.is_none() {
            shared
                .state
                .fetch_and(!(1u64 << (1 + shard)), Ordering::Release);
        }
        // SAFETY: `list` lock synchronizes `has_waker` while `woken == 0`.
        let has_waker = unsafe { *waiter.has_waker.get() };
        if has_waker {
            // SAFETY: `list` lock synchronizes `has_waker` while `woken == 0`.
            unsafe { *waiter.has_waker.get() = false };
            // SAFETY: `has_waker` was true so `waker` is initialized.
            Some(unsafe { waiter.waker.get().cast::<Waker>().read() })
        } else {
            None
        }
    } else {
        None
    };
    drop(list);
    drop(waker);
}

impl<T> Drop for Changed<'_, T> {
    #[inline]
    fn drop(&mut self) {
        unlink_waiter(self.shared, &self.waiter, self.shard, &mut self.stage);
    }
}

/// Stream adapter over [`Receiver<T>`] yielding cloned values on each change
/// (available with the `futures` feature).
#[cfg(feature = "futures")]
#[derive(Debug)]
pub struct WatchStream<T> {
    receiver: Receiver<T>,
    yield_current: bool,
    terminated: bool,
}

#[cfg(feature = "futures")]
impl<T> WatchStream<T> {
    /// Creates a stream that yields the current value first, then every
    /// subsequent change.
    #[inline]
    pub fn new(receiver: Receiver<T>) -> Self {
        Self {
            receiver,
            yield_current: true,
            terminated: false,
        }
    }

    /// Creates a stream that yields only changes arriving after this call.
    #[inline]
    pub fn from_changes(receiver: Receiver<T>) -> Self {
        Self {
            receiver,
            yield_current: false,
            terminated: false,
        }
    }

    /// Returns a shared reference to the underlying [`Receiver`].
    #[inline]
    pub fn get_ref(&self) -> &Receiver<T> {
        &self.receiver
    }

    /// Consumes the stream and returns the underlying [`Receiver`].
    #[inline]
    pub fn into_inner(self) -> Receiver<T> {
        self.receiver
    }
}

#[cfg(feature = "futures")]
impl<T: Clone> futures_core::stream::Stream for WatchStream<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = self.get_mut();
        if this.terminated {
            return Poll::Ready(None);
        }
        if this.yield_current {
            let coop = ready!(crate::coop::poll_proceed(cx));
            this.yield_current = false;
            let value = this.receiver.borrow_and_update().clone();
            coop.made_progress();
            return Poll::Ready(Some(value));
        }
        match ready!(this.receiver.poll_changed(cx)) {
            Ok(()) => Poll::Ready(Some(this.receiver.borrow().clone())),
            Err(_) => {
                this.terminated = true;
                Poll::Ready(None)
            }
        }
    }
}

#[cfg(feature = "futures")]
impl<T: Clone> futures_core::stream::FusedStream for WatchStream<T> {
    #[inline]
    fn is_terminated(&self) -> bool {
        if self.terminated {
            return true;
        }
        if self.yield_current {
            return false;
        }
        let state = self.receiver.shared.state.load(Ordering::Acquire);
        (state & W_CLOSED) != 0 && (state & VER_MASK) == self.receiver.version
    }
}

/// Participates in Tokio's cooperative scheduling budget before returning from
/// immediate async entry points (`wait_for`, `Sender::closed`).
#[inline]
async fn consume_coop() {
    std::future::poll_fn(|cx| {
        let coop = ready!(crate::coop::poll_proceed(cx));
        coop.made_progress();
        Poll::Ready(())
    })
    .await;
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, ruio_loom))]
mod model_lock;
#[cfg(all(test, not(ruio_loom)))]
mod tests;
