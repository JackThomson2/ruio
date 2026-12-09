//! Multi-producer, multi-consumer broadcast channel.
//!
//! Drop-in replacement for `tokio::sync::broadcast` ([`channel`], [`Sender`],
//! [`WeakSender`], [`Receiver`], [`Recv`], and [`error`]):
//!
//! - **Single-allocation zero-initialized ring:** `SharedHeader<T>` and all
//!   `cap` inline `Slot<T>` entries live in one `alloc_zeroed` heap block
//!   (no per-slot `std::sync::Mutex` allocations). Starting `tail_pos` at
//!   `cap` means zero-initialized slots (`pos = 0, rem = 0, locked = 0`) never
//!   match any receiver cursor without running a per-slot init loop.
//! - **Fused `AtomicU64` publish/tail state (`pub_state`):** packs `B_CLOSED`
//!   (bit `0`), a 4-bit active-waiter shard mask (bits `1..5`), `B_SENDING`
//!   (bit `5`, serializing sends/subscribes/drops), and a 58-bit monotonic
//!   tail position (bits `6..64`). `Receiver::try_recv` on an empty or lagged
//!   channel and `Receiver::len` require **zero** locks.
//! - **Packed 32-bit slot state + zero-clone last-reader move:** each slot
//!   packs `SLOT_LOCKED` (bit `31`) and `rem` (bits `0..31`) in one
//!   `AtomicU32`. Non-lagging sends observing `state == 0` write the slot with
//!   **zero** slot RMW because readers never mutate a `0` slot; the last (or
//!   sole) reader moves `T` out with `assume_init_read()` instead of cloning
//!   and dropping, and non-last readers decrement `rem` in the same `Release`
//!   store that unlocks the slot.
//! - **4-shard spin-locked waiter lists + inline `WakeBatch`:** `Recv::poll`
//!   checks `pub_state` first, skips locking on same-waker re-polls, checks
//!   `crate::coop::poll_proceed` only on `Ready` returns before
//!   advancing `Receiver::next`, and drops lock-free once woken.

use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::cell::UnsafeCell;
use std::fmt;
use std::future::Future;
#[cfg(not(all(test, ruio_loom)))]
use std::hint::spin_loop;
use std::marker::{PhantomData, PhantomPinned};
use std::mem::MaybeUninit;
use std::ops::{Deref, DerefMut};
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::ptr::{self, NonNull, addr_of};
use std::task::{Context, Poll, Waker, ready};

use crate::notify::{Notify, WakeBatch, waker_eq};
use crate::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering, fence};
#[cfg(all(test, ruio_loom))]
use crate::sync::lock::RawWaitLock;

const NUM_SHARDS: usize = 4;

/// Bit `0`: all strong [`Sender`] handles have been dropped.
const B_CLOSED: u64 = 1 << 0;
/// Bits `1..5`: 4-bit active waiter shard mask.
const SHARD_MASK: u64 = 0b1111 << 1;
/// Bit `5`: exclusive writer/subscriber lock on `pub_state` and `rx_cnt`.
const B_SENDING: u64 = 1 << 5;
/// Bits `6..64`: 58-bit monotonic tail sequence position.
const POS_SHIFT: u32 = 6;
const POS_RAW_MASK: u64 = (1u64 << 58) - 1;

/// Bit `31` of `Slot::state`: exclusive access to `Slot::pos` and `Slot::val`.
const SLOT_LOCKED: u32 = 1 << 31;
/// Bits `0..31` of `Slot::state`: remaining receivers expected to read `pos`.
const REM_MASK: u32 = !SLOT_LOCKED;

/// Maximum concurrent [`Receiver`] handles supported per channel (`2^31 - 1`).
const MAX_RECEIVERS: usize = REM_MASK as usize;

const STAGE_IDLE: u8 = 0;
const STAGE_PARKED: u8 = 1;

/// Broadcast channel error types.
pub mod error {
    use std::fmt;

    /// Error returned by [`Sender::send`](super::Sender::send) when no
    /// [`Receiver`](super::Receiver) handles are currently subscribed.
    #[derive(PartialEq, Eq, Clone, Copy)]
    pub struct SendError<T>(pub T);

    impl<T> fmt::Debug for SendError<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_tuple("SendError").field(&"..").finish()
        }
    }

    impl<T> fmt::Display for SendError<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "channel closed")
        }
    }

    impl<T> std::error::Error for SendError<T> {}

    /// Error returned by [`Receiver::recv`](super::Receiver::recv) and
    /// [`Receiver::blocking_recv`](super::Receiver::blocking_recv).
    #[derive(Debug, PartialEq, Eq, Clone)]
    pub enum RecvError {
        /// All [`Sender`](super::Sender) handles have been dropped and every
        /// retained message has been received.
        Closed,
        /// The receiver fell behind by more than the channel's rounded
        /// capacity and missed the indicated number of messages.
        Lagged(u64),
    }

    impl fmt::Display for RecvError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                RecvError::Closed => write!(f, "channel closed"),
                RecvError::Lagged(amt) => write!(f, "channel lagged by {amt}"),
            }
        }
    }

    impl std::error::Error for RecvError {}

    /// Error returned by [`Receiver::try_recv`](super::Receiver::try_recv).
    #[derive(Debug, PartialEq, Eq, Clone)]
    pub enum TryRecvError {
        /// No unread message is available yet, but at least one
        /// [`Sender`](super::Sender) is still alive.
        Empty,
        /// All [`Sender`](super::Sender) handles have been dropped and every
        /// retained message has been received.
        Closed,
        /// The receiver fell behind by more than the channel's rounded
        /// capacity and missed the indicated number of messages.
        Lagged(u64),
    }

    impl fmt::Display for TryRecvError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                TryRecvError::Empty => write!(f, "channel empty"),
                TryRecvError::Closed => write!(f, "channel closed"),
                TryRecvError::Lagged(amt) => write!(f, "channel lagged by {amt}"),
            }
        }
    }

    impl std::error::Error for TryRecvError {}
}

pub use self::error::{RecvError, SendError, TryRecvError};

#[cfg(not(all(test, ruio_loom)))]
#[inline(always)]
fn spin_wait(spins: &mut u32) {
    if *spins < 16 {
        *spins += 1;
        spin_loop();
    } else {
        std::thread::yield_now();
    }
}

#[cfg(all(test, ruio_loom))]
fn spin_wait(_: &mut u32) {
    // Let the holder run without spending model steps on native backoff.
    loom::thread::yield_now();
}

struct Slot<T> {
    /// Bit `31` = `SLOT_LOCKED`; bits `0..31` = remaining unread receiver count.
    state: AtomicU32,
    /// Sequence position of the message currently stored in `val`.
    pos: UnsafeCell<u64>,
    /// Stored value; initialized if and only if `(state & REM_MASK) != 0`.
    val: UnsafeCell<MaybeUninit<T>>,
}

impl<T> Slot<T> {
    /// Acquire `SLOT_LOCKED` for a reader (`rem > 0` only).
    ///
    /// Returns `0` without mutating `self.state` when the slot is already
    /// empty (`state == 0`), preserving exclusive ownership for a sender that
    /// observes `state == 0`.
    #[inline(always)]
    fn lock_nonzero(&self) -> u32 {
        let cur = self.state.load(Ordering::Relaxed);
        if cur == 0 {
            return 0;
        }
        if (cur & SLOT_LOCKED) == 0
            && self
                .state
                .compare_exchange(cur, SLOT_LOCKED | cur, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
        {
            return cur;
        }
        self.lock_nonzero_slow()
    }

    #[cold]
    #[inline(never)]
    fn lock_nonzero_slow(&self) -> u32 {
        let mut spins = 0u32;
        loop {
            let cur = self.state.load(Ordering::Relaxed);
            if cur == 0 {
                return 0;
            }
            if (cur & SLOT_LOCKED) == 0 {
                if self
                    .state
                    .compare_exchange_weak(
                        cur,
                        SLOT_LOCKED | cur,
                        Ordering::Acquire,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    return cur;
                }
                continue;
            }
            spin_wait(&mut spins);
        }
    }

    /// Acquire exclusive write access for a sender holding `B_SENDING`.
    ///
    /// If `self.state == 0`, returns `0` with zero atomic RMW: readers never
    /// modify a `0` slot and `B_SENDING` serializes all senders.
    #[inline(always)]
    fn lock_for_write(&self) -> u32 {
        let cur = self.state.load(Ordering::Relaxed);
        if cur == 0 {
            fence(Ordering::Acquire);
            return 0;
        }
        let prev = self.state.fetch_or(SLOT_LOCKED, Ordering::Acquire);
        if (prev & SLOT_LOCKED) == 0 {
            return prev;
        }
        self.lock_for_write_slow()
    }

    #[cold]
    #[inline(never)]
    fn lock_for_write_slow(&self) -> u32 {
        let mut spins = 0u32;
        loop {
            let cur = self.state.load(Ordering::Relaxed);
            if cur == 0 {
                fence(Ordering::Acquire);
                return 0;
            }
            if (cur & SLOT_LOCKED) == 0 {
                let prev = self.state.fetch_or(SLOT_LOCKED, Ordering::Acquire);
                if (prev & SLOT_LOCKED) == 0 {
                    return prev;
                }
            }
            spin_wait(&mut spins);
        }
    }
}

/// Ensures `slot.state` is unlocked and decremented even if `T::clone` panics.
struct SlotCloneGuard<'a, T> {
    slot: &'a Slot<T>,
    next_rem: u32,
}

impl<T> Drop for SlotCloneGuard<'_, T> {
    #[inline(always)]
    fn drop(&mut self) {
        self.slot.state.store(self.next_rem, Ordering::Release);
    }
}

struct Waiter {
    woken: AtomicU8,
    has_waker: UnsafeCell<bool>,
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<Option<NonNull<Waiter>>>,
    next: UnsafeCell<Option<NonNull<Waiter>>>,
    _pin: PhantomPinned,
}

// SAFETY: `woken` is atomic; `has_waker`, `waker`, `prev`, and `next` are
// mutated exclusively under the owning shard lock (and `Waker: Send`).
unsafe impl Send for Waiter {}
// SAFETY: `woken` is atomic and all interior-mutable fields are accessed
// exclusively under the owning shard lock.
unsafe impl Sync for Waiter {}

impl Waiter {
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

struct WaitList {
    head: Option<NonNull<Waiter>>,
    tail: Option<NonNull<Waiter>>,
}

// SAFETY: Access to `WaitList` and its linked `Waiter` nodes is synchronized
// by its enclosing `ShardLock`.
unsafe impl Send for WaitList {}

impl WaitList {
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
    /// Caller holds the owning `ShardLock` and `node` is pinned and unlinked.
    #[inline]
    unsafe fn push_back(&mut self, node: NonNull<Waiter>) {
        // SAFETY: Caller guarantees `node` is pinned, live, and unlinked under the shard lock.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Exclusive access to `waiter.prev` under the owning shard lock.
        unsafe { *waiter.prev.get() = self.tail };
        // SAFETY: Exclusive access to `waiter.next` under the owning shard lock.
        unsafe { *waiter.next.get() = None };
        if let Some(tail) = self.tail {
            // SAFETY: `tail` is linked in `self` and live while holding the shard lock.
            let tail_waiter = unsafe { tail.as_ref() };
            // SAFETY: Exclusive access to `tail_waiter.next` under the owning shard lock.
            unsafe { *tail_waiter.next.get() = Some(node) };
        } else {
            self.head = Some(node);
        }
        self.tail = Some(node);
    }

    /// Unlink `node` from the intrusive list.
    ///
    /// # Safety
    /// Caller holds the owning `ShardLock` and `node` is linked in `self`.
    #[inline]
    unsafe fn remove(&mut self, node: NonNull<Waiter>) {
        // SAFETY: Caller guarantees `node` is live and linked in `self` under the shard lock.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Exclusive access to `waiter.prev` under the owning shard lock.
        let prev = unsafe { &mut *waiter.prev.get() }.take();
        // SAFETY: Exclusive access to `waiter.next` under the owning shard lock.
        let next = unsafe { &mut *waiter.next.get() }.take();
        match prev {
            Some(p) => {
                // SAFETY: `p` is linked in `self` and live while holding the shard lock.
                let prev_waiter = unsafe { p.as_ref() };
                // SAFETY: Exclusive access to `prev_waiter.next` under the owning shard lock.
                unsafe { *prev_waiter.next.get() = next };
            }
            None => self.head = next,
        }
        match next {
            Some(n) => {
                // SAFETY: `n` is linked in `self` and live while holding the shard lock.
                let next_waiter = unsafe { n.as_ref() };
                // SAFETY: Exclusive access to `next_waiter.prev` under the owning shard lock.
                unsafe { *next_waiter.prev.get() = prev };
            }
            None => self.tail = prev,
        }
    }
}

/// Compact spin-then-yield lock guarding a short pointer-only waiter list
/// critical section (user waker `clone`/`drop`/`wake` never run under it).
struct ShardLock {
    #[cfg(not(all(test, ruio_loom)))]
    locked: AtomicU8,
    // Use the modeled acquire/release lock contract. Polling the lock with
    // relaxed loads can indefinitely see an older locked state in Loom.
    #[cfg(all(test, ruio_loom))]
    locked: RawWaitLock,
    list: UnsafeCell<WaitList>,
}

// SAFETY: `ShardLock` enforces mutual exclusion on `list`.
unsafe impl Send for ShardLock {}
// SAFETY: `ShardLock` synchronizes all access to `list` via `locked`.
unsafe impl Sync for ShardLock {}

struct ShardGuard<'a>(&'a ShardLock);

impl Deref for ShardGuard<'_> {
    type Target = WaitList;

    #[inline(always)]
    fn deref(&self) -> &WaitList {
        // SAFETY: Holding `ShardGuard` grants exclusive access to `list`.
        unsafe { &*self.0.list.get() }
    }
}

impl DerefMut for ShardGuard<'_> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut WaitList {
        // SAFETY: Holding `ShardGuard` grants exclusive access to `list`.
        unsafe { &mut *self.0.list.get() }
    }
}

impl Drop for ShardGuard<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        #[cfg(not(all(test, ruio_loom)))]
        self.0.locked.store(0, Ordering::Release);
        #[cfg(all(test, ruio_loom))]
        // SAFETY: This guard owns the lock and releases it once.
        unsafe {
            self.0.locked.unlock();
        }
    }
}

impl ShardLock {
    crate::sync::const_fn! {
        #[inline]
        const fn new() -> Self {
            Self {
                #[cfg(not(all(test, ruio_loom)))]
                locked: AtomicU8::new(0),
                #[cfg(all(test, ruio_loom))]
                locked: RawWaitLock::new(),
                list: UnsafeCell::new(WaitList::new()),
            }
        }
    }

    #[inline(always)]
    fn lock(&self) -> ShardGuard<'_> {
        #[cfg(not(all(test, ruio_loom)))]
        if self.locked.swap(1, Ordering::Acquire) != 0 {
            self.lock_slow();
        }
        #[cfg(all(test, ruio_loom))]
        self.locked.lock();
        ShardGuard(self)
    }

    #[cfg(not(all(test, ruio_loom)))]
    #[cold]
    #[inline(never)]
    fn lock_slow(&self) {
        let mut spins = 0u32;
        loop {
            if self.locked.load(Ordering::Relaxed) == 0
                && self.locked.swap(1, Ordering::Acquire) == 0
            {
                return;
            }
            spin_wait(&mut spins);
        }
    }
}

#[inline(always)]
fn shard_for(node: NonNull<Waiter>) -> usize {
    let addr = node.as_ptr() as usize;
    ((addr.wrapping_mul(0x9e37_79b9_7f4a_7c15_u64 as usize)) >> (usize::BITS - 2)) & 3
}

/// Drain every waiter in `list` into `batch` and publish `woken = 1`.
///
/// # Safety
/// Caller holds the owning shard lock.
#[inline]
unsafe fn drain_shard(list: &mut WaitList, batch: &mut WakeBatch) {
    let mut cur = list.head.take();
    list.tail = None;
    while let Some(node) = cur {
        // SAFETY: Each linked node stays alive under the shard lock until its
        // final `woken.store(1, Release)`.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Exclusive access to `waiter.next` under the shard lock.
        cur = unsafe { &mut *waiter.next.get() }.take();
        // SAFETY: Exclusive access to `waiter.prev` under the shard lock.
        unsafe { *waiter.prev.get() = None };
        // SAFETY: Exclusive access to `waiter.has_waker` under the shard lock.
        let has_waker = unsafe { &mut *waiter.has_waker.get() };
        if *has_waker {
            *has_waker = false;
            // SAFETY: `has_waker` was true so `waker` is initialized; clearing
            // `has_waker` ensures it is moved out at most once under the lock.
            let waker = unsafe { waiter.waker.get().cast::<Waker>().read() };
            batch.push(waker);
        }
        waiter.woken.store(1, Ordering::Release);
    }
}

#[repr(C)]
struct SharedHeader<T> {
    /// Bit `0` = `B_CLOSED`, bits `1..5` = `SHARD_MASK`, bit `5` = `B_SENDING`,
    /// bits `6..64` = 58-bit `tail_pos`.
    pub_state: AtomicU64,
    /// Number of active [`Receiver`] handles (mutated under `B_SENDING`).
    rx_cnt: AtomicUsize,
    /// Rounded power-of-two slot capacity.
    cap: usize,
    /// `cap - 1`.
    mask: usize,
    /// First of the `cap` trailing slots, derived from the whole allocation.
    slots: NonNull<Slot<T>>,
    /// Combined reference count of all [`Sender`], [`WeakSender`], and
    /// [`Receiver`] handles.
    ref_cnt: AtomicUsize,
    /// Number of strong [`Sender`] handles.
    num_tx: AtomicUsize,
    /// Number of [`WeakSender`] handles.
    num_weak_tx: AtomicUsize,
    /// Wakes tasks waiting in [`Sender::closed`].
    notify_last_rx_drop: Notify,
    /// Sharded intrusive waiter lists for tasks parked in [`Receiver::recv`].
    shards: [ShardLock; NUM_SHARDS],
    _marker: PhantomData<T>,
}

/// Ensures the heap block is still freed if a slot's `T::drop` panics during
/// `SharedHeader` teardown.
struct DeallocGuard {
    ptr: *mut u8,
    layout: Layout,
}

impl Drop for DeallocGuard {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` was allocated with `self.layout` in `SharedHeader::alloc`.
        unsafe { dealloc(self.ptr, self.layout) };
    }
}

// Slot payloads are dropped separately. End the lifetimes of the constructed
// model slots before deallocating the block, even if a payload drop unwinds.
#[cfg(all(test, ruio_loom))]
struct DropSlots<T>(*mut [Slot<T>]);

#[cfg(all(test, ruio_loom))]
impl<T> Drop for DropSlots<T> {
    fn drop(&mut self) {
        // SAFETY: The last handle owns every initialized slot exclusively;
        // the allocation guard outlives this guard.
        unsafe { ptr::drop_in_place(self.0) };
    }
}

impl<T> SharedHeader<T> {
    #[inline]
    fn layout_for(cap: usize) -> (Layout, usize) {
        let header = Layout::new::<Self>();
        let slots = Layout::array::<Slot<T>>(cap).expect("broadcast channel capacity overflow");
        let (layout, offset) = header
            .extend(slots)
            .expect("broadcast channel layout overflow");
        (layout.pad_to_align(), offset)
    }

    fn alloc(cap: usize, init_rx: usize) -> SharedArc<T> {
        let (layout, slots_offset) = Self::layout_for(cap);
        // SAFETY: `layout.size() > 0` because `SharedHeader` is non-zero-sized.
        let raw = NonNull::new(unsafe { alloc_zeroed(layout) })
            .unwrap_or_else(|| handle_alloc_error(layout));
        let ptr = raw.cast::<Self>();
        // SAFETY: `Layout::extend` placed the slots at this aligned offset.
        let slots = unsafe { raw.add(slots_offset) }.cast::<Slot<T>>();
        // A native slot can start zeroed, but a Loom atomic must register
        // with the current execution before the slot can be used.
        #[cfg(all(test, ruio_loom))]
        for i in 0..cap {
            let slot = Slot {
                state: AtomicU32::new(0),
                pos: UnsafeCell::new(0),
                val: UnsafeCell::new(MaybeUninit::uninit()),
            };
            // SAFETY: `i < cap` places the pointer within the trailing slots.
            let ptr = unsafe { slots.add(i) };
            // SAFETY: This slot is aligned and uninitialized.
            unsafe { ptr.write(slot) };
        }
        // Start `tail_pos` at `cap` so zero-initialized slots (`pos = 0,
        // rem = 0`) never match any receiver's `next >= cap`.
        let init_pos = cap as u64;
        // SAFETY: `ptr` is valid, aligned for `Self`, and exclusively owned.
        unsafe {
            ptr.write(Self {
                pub_state: AtomicU64::new(init_pos << POS_SHIFT),
                rx_cnt: AtomicUsize::new(init_rx),
                cap,
                mask: cap - 1,
                slots,
                ref_cnt: AtomicUsize::new(1 + init_rx),
                num_tx: AtomicUsize::new(1),
                num_weak_tx: AtomicUsize::new(0),
                notify_last_rx_drop: Notify::const_new(),
                shards: [
                    ShardLock::new(),
                    ShardLock::new(),
                    ShardLock::new(),
                    ShardLock::new(),
                ],
                _marker: PhantomData,
            });
        }
        SharedArc(ptr)
    }

    #[inline(always)]
    fn acquire_sending(&self) -> u64 {
        let prev = self.pub_state.fetch_or(B_SENDING, Ordering::Acquire);
        if (prev & B_SENDING) == 0 {
            prev
        } else {
            self.acquire_sending_slow()
        }
    }

    #[cold]
    #[inline(never)]
    fn acquire_sending_slow(&self) -> u64 {
        let mut spins = 0u32;
        loop {
            if (self.pub_state.load(Ordering::Relaxed) & B_SENDING) == 0 {
                let prev = self.pub_state.fetch_or(B_SENDING, Ordering::Acquire);
                if (prev & B_SENDING) == 0 {
                    return prev;
                }
            }
            spin_wait(&mut spins);
        }
    }

    /// Publish `pos + 1`, release `B_SENDING`, and claim+clear any active
    /// `SHARD_MASK` bits.
    #[inline(always)]
    fn finish_send(&self, s: u64) -> u64 {
        if (s & SHARD_MASK) == 0 {
            // Bit 5 (`B_SENDING`) is 1: adding `B_SENDING` clears bit 5,
            // carries +1 into `tail_pos` (bits 6..64), and returns `prev`.
            let prev = self.pub_state.fetch_add(B_SENDING, Ordering::AcqRel);
            let mask = prev & SHARD_MASK;
            if mask == 0 {
                return 0;
            }
            return mask | (self.pub_state.fetch_and(!SHARD_MASK, Ordering::AcqRel) & SHARD_MASK);
        }
        self.finish_send_with_waiters(s | B_SENDING)
    }

    #[inline(always)]
    fn finish_send_with_waiters(&self, mut cur: u64) -> u64 {
        loop {
            let next = cur.wrapping_add(B_SENDING) & !SHARD_MASK;
            match self.pub_state.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return cur & SHARD_MASK,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Return a reference to slot `idx`.
    ///
    /// # Safety
    /// `idx < self.cap`.
    #[inline(always)]
    unsafe fn slot_at(&self, idx: usize) -> &Slot<T> {
        debug_assert!(idx < self.cap);
        // SAFETY: `slots` points to the trailing array and `idx < self.cap`.
        let slot = unsafe { self.slots.add(idx) };
        // SAFETY: the slots stay initialized and allocated as long as `self`.
        unsafe { slot.as_ref() }
    }

    #[inline(never)]
    fn wake_shards(&self, mut mask: u64) {
        // Fast path: exactly one shard had parked waiters.
        if (mask & (mask - 1)) == 0 {
            let shard = (mask.trailing_zeros() - 1) as usize;
            let single = {
                let mut list = self.shards[shard].lock();
                let Some(head) = list.head else {
                    return;
                };
                // SAFETY: `head` is linked in `list` and live while holding the shard lock.
                let waiter = unsafe { head.as_ref() };
                // SAFETY: Exclusive access to `waiter.next` under the shard lock.
                let is_single = unsafe { (*waiter.next.get()).is_none() };
                if is_single {
                    list.head = None;
                    list.tail = None;
                    // SAFETY: Exclusive access to `waiter.prev` under the shard lock.
                    unsafe { *waiter.prev.get() = None };
                    // SAFETY: Exclusive access to `waiter.next` under the shard lock.
                    unsafe { *waiter.next.get() = None };
                    // SAFETY: Exclusive access to `waiter.has_waker` under the shard lock.
                    let has_waker = unsafe { &mut *waiter.has_waker.get() };
                    let w = if *has_waker {
                        *has_waker = false;
                        // SAFETY: `has_waker` was true so `waker` is initialized;
                        // clearing it ensures `waker` is moved out once.
                        Some(unsafe { waiter.waker.get().cast::<Waker>().read() })
                    } else {
                        None
                    };
                    waiter.woken.store(1, Ordering::Release);
                    w
                } else {
                    let mut batch = WakeBatch::new();
                    // SAFETY: We hold `shards[shard].lock()`.
                    unsafe { drain_shard(&mut list, &mut batch) };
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

        // General path: 2..=4 active shards — drain all into one WakeBatch,
        // then wake every receiver outside all locks.
        let mut batch = WakeBatch::new();
        while mask != 0 {
            let tz = mask.trailing_zeros();
            mask &= mask - 1;
            let shard = (tz - 1) as usize;
            let mut list = self.shards[shard].lock();
            if list.head.is_some() {
                // SAFETY: We hold `shards[shard].lock()`.
                unsafe { drain_shard(&mut list, &mut batch) };
            }
        }
        batch.wake_all();
    }

    #[cold]
    #[inline(never)]
    unsafe fn dealloc_shared(ptr: NonNull<Self>) {
        // SAFETY: `ref_cnt` reached `0` and an `Acquire` fence synchronized
        // with all prior handle drops, so we have exclusive ownership of the
        // entire allocation.
        let header = unsafe { ptr.as_ref() };
        let cap = header.cap;
        let slots_base = header.slots.as_ptr();
        let (layout, _) = Self::layout_for(cap);
        let _dealloc = DeallocGuard {
            ptr: ptr.as_ptr() as *mut u8,
            layout,
        };
        #[cfg(all(test, ruio_loom))]
        let _drop_slots = DropSlots(ptr::slice_from_raw_parts_mut(slots_base, cap));
        // SAFETY: No live references remain to the header; drop its fields
        // before dropping remaining slot payloads and freeing the block.
        unsafe { ptr::drop_in_place(ptr.as_ptr()) };
        for i in 0..cap {
            // SAFETY: `i < cap` is within the trailing `[Slot<T>; cap]` array.
            let slot_ptr = unsafe { slots_base.add(i) };
            // SAFETY: Exclusive ownership of the allocation during teardown.
            let s = unsafe { &mut *slot_ptr };
            #[cfg(not(all(test, ruio_loom)))]
            let state = *s.state.get_mut();
            #[cfg(all(test, ruio_loom))]
            let state = s.state.with_mut(|state| *state);
            if (state & REM_MASK) != 0 {
                // SAFETY: `rem > 0` guarantees `s.val` holds an initialized `T`.
                unsafe { s.val.get_mut().assume_init_drop() };
            }
        }
    }
}

/// Owned reference-counted pointer to the single-allocation `SharedHeader<T>`.
struct SharedArc<T>(NonNull<SharedHeader<T>>);

// SAFETY: Every slot access to `T` is mutually exclusive under `Slot::state`
// (or `B_SENDING` when `state == 0`), so `T: Send` suffices for `Send`.
unsafe impl<T: Send> Send for SharedArc<T> {}
// SAFETY: Every slot access to `T` is mutually exclusive under `Slot::state`
// (or `B_SENDING` when `state == 0`), so `T: Send` suffices for `Sync`.
unsafe impl<T: Send> Sync for SharedArc<T> {}

impl<T> Deref for SharedArc<T> {
    type Target = SharedHeader<T>;

    #[inline(always)]
    fn deref(&self) -> &SharedHeader<T> {
        // SAFETY: Live `SharedArc` keeps `ref_cnt >= 1`.
        unsafe { self.0.as_ref() }
    }
}

impl<T> Clone for SharedArc<T> {
    #[inline]
    fn clone(&self) -> Self {
        self.ref_cnt.fetch_add(1, Ordering::Relaxed);
        Self(self.0)
    }
}

impl<T> Drop for SharedArc<T> {
    #[inline]
    fn drop(&mut self) {
        if self.ref_cnt.fetch_sub(1, Ordering::Release) == 1 {
            fence(Ordering::Acquire);
            // SAFETY: Last reference dropped after synchronizing with all
            // previous `Release` decrements.
            unsafe { SharedHeader::dealloc_shared(self.0) };
        }
    }
}

/// Creates a bounded, multi-producer, multi-consumer broadcast channel.
///
/// `capacity` is rounded up to the next power of two; lag detection is based
/// on the rounded capacity.
///
/// # Panics
///
/// Panics if `capacity == 0` or `capacity > usize::MAX / 2`.
#[track_caller]
#[inline]
pub fn channel<T: Clone>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    let cap = validate_capacity(capacity);
    let shared = SharedHeader::alloc(cap, 1);
    let rx_shared = SharedArc(shared.0);
    (
        Sender { shared },
        Receiver {
            shared: rx_shared,
            next: cap as u64,
            poll_waiter: None,
        },
    )
}

#[track_caller]
#[inline]
fn validate_capacity(capacity: usize) -> usize {
    assert!(capacity > 0, "broadcast channel capacity cannot be zero");
    assert!(
        capacity <= usize::MAX >> 1,
        "broadcast channel capacity exceeded `usize::MAX / 2`"
    );
    capacity.next_power_of_two()
}

/// Sending half of a [`broadcast`](self) channel.
pub struct Sender<T> {
    shared: SharedArc<T>,
}

impl<T: UnwindSafe + RefUnwindSafe> UnwindSafe for Sender<T> {}
impl<T: UnwindSafe + RefUnwindSafe> RefUnwindSafe for Sender<T> {}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "broadcast::Sender")
    }
}

impl<T> Clone for Sender<T> {
    #[inline]
    fn clone(&self) -> Self {
        self.shared.num_tx.fetch_add(1, Ordering::Relaxed);
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T> Drop for Sender<T> {
    #[inline]
    fn drop(&mut self) {
        if self.shared.num_tx.fetch_sub(1, Ordering::AcqRel) == 1 {
            let mut cur = self.shared.pub_state.load(Ordering::Relaxed);
            let mask = loop {
                let next = (cur | B_CLOSED) & !SHARD_MASK;
                match self.shared.pub_state.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break cur & SHARD_MASK,
                    Err(actual) => cur = actual,
                }
            };
            if mask != 0 {
                self.shared.wake_shards(mask);
            }
        }
    }
}

impl<T> Sender<T> {
    /// Creates a [`Sender`] with no receivers currently attached.
    ///
    /// # Panics
    ///
    /// Panics if `capacity == 0` or `capacity > usize::MAX / 2`.
    #[track_caller]
    #[inline]
    pub fn new(capacity: usize) -> Self {
        let cap = validate_capacity(capacity);
        Self {
            shared: SharedHeader::alloc(cap, 0),
        }
    }

    /// Broadcasts `value` to all active [`Receiver`] handles, returning the
    /// number of active receivers at send time.
    ///
    /// Returns `Err(SendError(value))` if no receivers are currently subscribed.
    #[inline]
    pub fn send(&self, value: T) -> Result<usize, error::SendError<T>> {
        if self.shared.rx_cnt.load(Ordering::Relaxed) == 0 {
            return Err(error::SendError(value));
        }
        let s = self.shared.acquire_sending();
        let rem = self.shared.rx_cnt.load(Ordering::Relaxed);
        if rem == 0 {
            self.shared
                .pub_state
                .fetch_and(!B_SENDING, Ordering::Release);
            return Err(error::SendError(value));
        }
        let pos = s >> POS_SHIFT;
        let idx = (pos as usize) & self.shared.mask;
        // SAFETY: `idx < self.shared.cap`.
        let slot = unsafe { self.shared.slot_at(idx) };
        let old_rem = slot.lock_for_write();
        if std::mem::needs_drop::<T>() && old_rem != 0 {
            let val_ptr = slot.val.get().cast::<T>();
            // SAFETY: Holding `SLOT_LOCKED` with `old_rem != 0` guarantees
            // `slot.val` is initialized and exclusively owned.
            let old_val = unsafe { ptr::read(val_ptr) };
            // SAFETY: Holding `SLOT_LOCKED` grants exclusive access to `slot.pos`.
            unsafe { *slot.pos.get() = pos };
            // SAFETY: Holding `SLOT_LOCKED` grants exclusive write access to `slot.val`.
            unsafe { ptr::write(val_ptr, value) };
            slot.state.store(rem as u32, Ordering::Release);
            let mask = self.shared.finish_send(s);
            // Drop any overwritten value outside both `slot` and `B_SENDING`.
            drop(old_val);
            if mask != 0 {
                self.shared.wake_shards(mask);
            }
            return Ok(rem);
        }
        // Fast path: either `old_rem == 0` (no reader can enter while
        // `state == 0` and we hold `B_SENDING`) or `!needs_drop::<T>()` under
        // `SLOT_LOCKED`, avoiding any `Option<T>` stack slot on large payloads.
        // SAFETY: Exclusive write access to `slot.pos` is guaranteed by `lock_for_write`.
        unsafe { *slot.pos.get() = pos };
        // SAFETY: Exclusive write access to `slot.val` is guaranteed by `lock_for_write`.
        unsafe { ptr::write(slot.val.get().cast::<T>(), value) };
        slot.state.store(rem as u32, Ordering::Release);
        let mask = self.shared.finish_send(s);
        if mask != 0 {
            self.shared.wake_shards(mask);
        }
        Ok(rem)
    }

    /// Creates a new [`Receiver`] that will receive values sent after this call.
    #[inline]
    pub fn subscribe(&self) -> Receiver<T> {
        new_receiver(self.shared.clone())
    }

    /// Converts this [`Sender`] into a [`WeakSender`] that does not keep the
    /// channel open.
    #[must_use = "Downgrade creates a WeakSender without destroying the original non-weak sender."]
    #[inline]
    pub fn downgrade(&self) -> WeakSender<T> {
        self.shared.num_weak_tx.fetch_add(1, Ordering::Relaxed);
        WeakSender {
            shared: self.shared.clone(),
        }
    }

    /// Returns the number of queued values still retained for at least one
    /// active receiver.
    pub fn len(&self) -> usize {
        let s = self.shared.acquire_sending();
        let tail_pos = s >> POS_SHIFT;
        let base_idx = (tail_pos as usize) & self.shared.mask;
        let mut low = 0usize;
        let mut high = self.shared.cap;
        while low < high {
            let mid = low + (high - low) / 2;
            let idx = base_idx.wrapping_add(mid) & self.shared.mask;
            // SAFETY: `idx < self.shared.cap`.
            let slot = unsafe { self.shared.slot_at(idx) };
            if (slot.state.load(Ordering::Acquire) & REM_MASK) == 0 {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        self.shared
            .pub_state
            .fetch_and(!B_SENDING, Ordering::Release);
        self.shared.cap - low
    }

    /// Returns `true` if no queued values remain unread by active receivers.
    pub fn is_empty(&self) -> bool {
        let s = self.shared.acquire_sending();
        let tail_pos = s >> POS_SHIFT;
        let idx = (tail_pos.wrapping_sub(1) as usize) & self.shared.mask;
        // SAFETY: `idx < self.shared.cap`.
        let slot = unsafe { self.shared.slot_at(idx) };
        let empty = (slot.state.load(Ordering::Acquire) & REM_MASK) == 0;
        self.shared
            .pub_state
            .fetch_and(!B_SENDING, Ordering::Release);
        empty
    }

    /// Returns the number of active [`Receiver`] handles.
    #[inline]
    pub fn receiver_count(&self) -> usize {
        self.shared.rx_cnt.load(Ordering::Acquire)
    }

    /// Returns `true` if both senders belong to the same channel.
    #[inline]
    pub fn same_channel(&self, other: &Self) -> bool {
        self.shared.0 == other.shared.0
    }

    /// Completes when the number of subscribed [`Receiver`] handles reaches `0`.
    pub async fn closed(&self) {
        consume_coop().await;
        while self.shared.rx_cnt.load(Ordering::SeqCst) > 0 {
            let notified = self.shared.notify_last_rx_drop.notified();
            if self.shared.rx_cnt.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }

    /// Returns the number of strong [`Sender`] handles.
    #[inline]
    pub fn strong_count(&self) -> usize {
        self.shared.num_tx.load(Ordering::Acquire)
    }

    /// Returns the number of [`WeakSender`] handles.
    #[inline]
    pub fn weak_count(&self) -> usize {
        self.shared.num_weak_tx.load(Ordering::Acquire)
    }
}

/// Weak sender handle that does not prevent channel closure.
pub struct WeakSender<T> {
    shared: SharedArc<T>,
}

impl<T: UnwindSafe + RefUnwindSafe> UnwindSafe for WeakSender<T> {}
impl<T: UnwindSafe + RefUnwindSafe> RefUnwindSafe for WeakSender<T> {}

impl<T> fmt::Debug for WeakSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "broadcast::WeakSender")
    }
}

impl<T> Clone for WeakSender<T> {
    #[inline]
    fn clone(&self) -> Self {
        self.shared.num_weak_tx.fetch_add(1, Ordering::Relaxed);
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T> Drop for WeakSender<T> {
    #[inline]
    fn drop(&mut self) {
        self.shared.num_weak_tx.fetch_sub(1, Ordering::AcqRel);
    }
}

impl<T> WeakSender<T> {
    /// Attempts to upgrade this handle into a strong [`Sender`].
    ///
    /// Returns `None` if all strong [`Sender`] handles have been dropped.
    #[must_use]
    #[inline]
    pub fn upgrade(&self) -> Option<Sender<T>> {
        let mut tx_count = self.shared.num_tx.load(Ordering::Acquire);
        loop {
            if tx_count == 0 {
                return None;
            }
            match self.shared.num_tx.compare_exchange_weak(
                tx_count,
                tx_count + 1,
                Ordering::Relaxed,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(Sender {
                        shared: self.shared.clone(),
                    });
                }
                Err(prev) => tx_count = prev,
            }
        }
    }

    /// Returns the number of strong [`Sender`] handles.
    #[inline]
    pub fn strong_count(&self) -> usize {
        self.shared.num_tx.load(Ordering::Acquire)
    }

    /// Returns the number of [`WeakSender`] handles.
    #[inline]
    pub fn weak_count(&self) -> usize {
        self.shared.num_weak_tx.load(Ordering::Acquire)
    }
}

struct PollWaiter {
    waiter: Waiter,
    shard: u8,
    stage: u8,
}

// SAFETY: `Waiter` is synchronized by the channel's shard mutex and
// `woken: AtomicU8`, and `Box<PollWaiter>` keeps its heap address fixed across
// moves of `Receiver<T>`.
unsafe impl Send for PollWaiter {}
// SAFETY: `&Receiver<T>` never accesses `poll_waiter`.
unsafe impl Sync for PollWaiter {}

impl PollWaiter {
    fn new() -> Self {
        Self {
            waiter: Waiter::new(),
            shard: 0,
            stage: STAGE_IDLE,
        }
    }

    fn unlink<T>(&mut self, shared: &SharedHeader<T>) {
        unlink_waiter(shared, &self.waiter, self.shard, &mut self.stage);
    }
}

#[inline]
fn new_receiver<T>(shared: SharedArc<T>) -> Receiver<T> {
    let s = shared.acquire_sending();
    let cur = shared.rx_cnt.load(Ordering::Relaxed);
    assert!(cur < MAX_RECEIVERS, "max receivers");
    shared.rx_cnt.store(cur + 1, Ordering::Release);
    let next = s >> POS_SHIFT;
    shared.pub_state.fetch_and(!B_SENDING, Ordering::Release);
    Receiver {
        shared,
        next,
        poll_waiter: None,
    }
}

/// Receiving half of a [`broadcast`](self) channel.
pub struct Receiver<T> {
    shared: SharedArc<T>,
    next: u64,
    /// Lazily allocated heap waiter used only when [`Self::poll_recv`] parks.
    poll_waiter: Option<Box<PollWaiter>>,
}

impl<T: UnwindSafe + RefUnwindSafe> UnwindSafe for Receiver<T> {}
impl<T: UnwindSafe + RefUnwindSafe> RefUnwindSafe for Receiver<T> {}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "broadcast::Receiver")
    }
}

impl<T> Receiver<T> {
    /// Returns the number of sent messages this receiver has not yet received
    /// (including messages overwritten before it caught up).
    #[inline]
    pub fn len(&self) -> usize {
        let tail_pos = self.shared.pub_state.load(Ordering::Acquire) >> POS_SHIFT;
        (tail_pos.wrapping_sub(self.next) & POS_RAW_MASK) as usize
    }

    /// Returns `true` if there are no unread messages for this receiver.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns `true` if both receivers belong to the same channel.
    #[inline]
    pub fn same_channel(&self, other: &Self) -> bool {
        self.shared.0 == other.shared.0
    }

    /// Returns the number of strong [`Sender`] handles.
    #[inline]
    pub fn sender_strong_count(&self) -> usize {
        self.shared.num_tx.load(Ordering::Acquire)
    }

    /// Returns the number of [`WeakSender`] handles.
    #[inline]
    pub fn sender_weak_count(&self) -> usize {
        self.shared.num_weak_tx.load(Ordering::Acquire)
    }

    /// Returns `true` if all strong [`Sender`] handles have been dropped.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.shared.num_tx.load(Ordering::Acquire) == 0
    }
}

impl<T: Clone> Receiver<T> {
    /// Creates a new [`Receiver`] subscribed at the channel's current tail.
    #[inline]
    pub fn resubscribe(&self) -> Self {
        new_receiver(self.shared.clone())
    }

    /// Attempts to receive the next message without awaiting.
    #[inline]
    pub fn try_recv(&mut self) -> Result<T, error::TryRecvError> {
        let s = self.shared.pub_state.load(Ordering::Acquire);
        try_recv_from_state(&self.shared, &mut self.next, s)
    }

    /// Polls for the next message without pinning a separate [`Recv`] future.
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, error::RecvError>> {
        if self.poll_waiter.is_none() {
            let s = self.shared.pub_state.load(Ordering::Acquire);
            if (s >> POS_SHIFT) != self.next {
                let coop = ready!(crate::coop::poll_proceed(cx));
                match try_recv_from_state(&self.shared, &mut self.next, s) {
                    Ok(v) => {
                        coop.made_progress();
                        return Poll::Ready(Ok(v));
                    }
                    Err(error::TryRecvError::Lagged(n)) => {
                        coop.made_progress();
                        return Poll::Ready(Err(error::RecvError::Lagged(n)));
                    }
                    Err(error::TryRecvError::Closed) => {
                        coop.made_progress();
                        return Poll::Ready(Err(error::RecvError::Closed));
                    }
                    Err(error::TryRecvError::Empty) => {}
                }
            } else if (s & B_CLOSED) != 0 {
                let coop = ready!(crate::coop::poll_proceed(cx));
                coop.made_progress();
                return Poll::Ready(Err(error::RecvError::Closed));
            }
        }
        let slot = self
            .poll_waiter
            .get_or_insert_with(|| Box::new(PollWaiter::new()));
        let node = NonNull::from(&slot.waiter);
        // SAFETY: `slot` lives in a `Box` whose heap address stays pinned
        // until unlinked in `Receiver::recv` or `Receiver::drop`.
        unsafe {
            poll_recv_slow(
                &self.shared,
                &mut self.next,
                node,
                &mut slot.shard,
                &mut slot.stage,
                cx,
            )
        }
    }

    /// Waits for the next message for this receiver.
    ///
    /// Cancel safe: if dropped before completion, no message is consumed.
    #[inline]
    pub fn recv(&mut self) -> Recv<'_, T> {
        if let Some(slot) = self.poll_waiter.as_mut() {
            slot.unlink(&self.shared);
        }
        Recv {
            rx: self,
            waiter: Waiter::new(),
            shard: 0,
            stage: STAGE_IDLE,
        }
    }

    /// Blocks the current thread until a message is received, lagged, or the
    /// channel closes.
    ///
    /// # Panics
    ///
    /// Panics if called from inside an active async runtime context.
    pub fn blocking_recv(&mut self) -> Result<T, error::RecvError> {
        crate::blocking::assert_not_in_async_context("broadcast::Receiver::blocking_recv");
        match self.try_recv() {
            Ok(val) => return Ok(val),
            Err(error::TryRecvError::Closed) => return Err(error::RecvError::Closed),
            Err(error::TryRecvError::Lagged(n)) => return Err(error::RecvError::Lagged(n)),
            Err(error::TryRecvError::Empty) => {}
        }
        crate::blocking::block_on_sync_future(self.recv())
    }
}

#[inline(always)]
fn try_recv_from_state<T: Clone>(
    shared: &SharedHeader<T>,
    next: &mut u64,
    s: u64,
) -> Result<T, error::TryRecvError> {
    let tail_pos = s >> POS_SHIFT;
    let unread = tail_pos.wrapping_sub(*next) & POS_RAW_MASK;
    if unread == 0 {
        return if (s & B_CLOSED) != 0 {
            Err(error::TryRecvError::Closed)
        } else {
            Err(error::TryRecvError::Empty)
        };
    }
    if unread > shared.cap as u64 {
        let oldest = tail_pos.wrapping_sub(shared.cap as u64) & POS_RAW_MASK;
        let missed = oldest.wrapping_sub(*next) & POS_RAW_MASK;
        *next = oldest;
        return Err(error::TryRecvError::Lagged(missed));
    }

    let idx = (*next as usize) & shared.mask;
    // SAFETY: `idx < shared.cap`.
    let slot = unsafe { shared.slot_at(idx) };
    let rem = slot.lock_nonzero();
    if rem == 0 {
        return handle_lag_cold(shared, next);
    }
    // SAFETY: Holding `SLOT_LOCKED` grants exclusive access to `slot`.
    let slot_pos = unsafe { *slot.pos.get() };
    if slot_pos != *next {
        slot.state.store(rem, Ordering::Release);
        return handle_lag_cold(shared, next);
    }

    *next = next.wrapping_add(1) & POS_RAW_MASK;
    if rem == 1 {
        // Last (or sole) reader: move value out directly with zero clone/drop.
        // SAFETY: `rem == 1` guarantees `slot.val` is initialized and no
        // other reader can ever observe this `pos` again.
        let val_ptr = unsafe { (*slot.val.get()).as_ptr() };
        // SAFETY: `val_ptr` points to the initialized `T` exclusively owned now.
        let res = Ok(unsafe { ptr::read(val_ptr) });
        slot.state.store(0, Ordering::Release);
        res
    } else {
        // Guard unlocks and decrements `rem` even if `T::clone` panics.
        let _guard = SlotCloneGuard {
            slot,
            next_rem: rem - 1,
        };
        // SAFETY: Holding `SLOT_LOCKED` with `rem > 1` guarantees `slot.val`
        // is initialized and exclusively borrowed for `clone`.
        let val_ptr = unsafe { (*slot.val.get()).as_ptr() };
        // SAFETY: `val_ptr` is initialized and immutable while `SLOT_LOCKED`.
        Ok(unsafe { &*val_ptr }.clone())
    }
}

#[cold]
#[inline(never)]
fn handle_lag_cold<T: Clone>(
    shared: &SharedHeader<T>,
    next: &mut u64,
) -> Result<T, error::TryRecvError> {
    let s = shared.acquire_sending();
    let tail_pos = s >> POS_SHIFT;
    shared.pub_state.fetch_and(!B_SENDING, Ordering::Release);
    let oldest = tail_pos.wrapping_sub(shared.cap as u64) & POS_RAW_MASK;
    let missed = oldest.wrapping_sub(*next) & POS_RAW_MASK;
    if missed > 0 {
        *next = oldest;
        Err(error::TryRecvError::Lagged(missed))
    } else {
        let s = shared.pub_state.load(Ordering::Acquire);
        try_recv_from_state(shared, next, s)
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        if let Some(slot) = self.poll_waiter.as_mut() {
            slot.unlink(&self.shared);
        }
        let s = self.shared.acquire_sending();
        let new_rx = self.shared.rx_cnt.load(Ordering::Relaxed) - 1;
        self.shared.rx_cnt.store(new_rx, Ordering::Release);
        let until = s >> POS_SHIFT;
        self.shared
            .pub_state
            .fetch_and(!B_SENDING, Ordering::Release);
        if new_rx == 0 {
            // Pair with `Sender::closed()`'s `SeqCst` load of `rx_cnt` and
            // `Notify::notified()`'s `SeqCst` epoch snapshot.
            fence(Ordering::SeqCst);
            self.shared.notify_last_rx_drop.notify_waiters();
        }

        // Release unread messages for this receiver so values whose last
        // remaining receiver just dropped are freed promptly.
        let mut unread = until.wrapping_sub(self.next) & POS_RAW_MASK;
        if unread > self.shared.cap as u64 {
            self.next = until.wrapping_sub(self.shared.cap as u64) & POS_RAW_MASK;
            unread = self.shared.cap as u64;
        }
        while unread > 0 {
            let idx = (self.next as usize) & self.shared.mask;
            // SAFETY: `idx < self.shared.cap`.
            let slot = unsafe { self.shared.slot_at(idx) };
            let rem = slot.lock_nonzero();
            if rem != 0 {
                // SAFETY: Holding `SLOT_LOCKED` grants exclusive access to `slot`.
                let slot_pos = unsafe { *slot.pos.get() };
                if slot_pos == self.next {
                    let to_drop = if rem == 1 {
                        // SAFETY: Last remaining reader under `SLOT_LOCKED`;
                        // `slot.val` is initialized and moved out to drop outside the lock.
                        Some(unsafe { ptr::read(slot.val.get().cast::<T>()) })
                    } else {
                        None
                    };
                    slot.state.store(rem - 1, Ordering::Release);
                    drop(to_drop);
                } else {
                    slot.state.store(rem, Ordering::Release);
                }
            }
            self.next = self.next.wrapping_add(1) & POS_RAW_MASK;
            unread -= 1;
        }
    }
}

/// Future returned by [`Receiver::recv`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Recv<'a, T> {
    rx: &'a mut Receiver<T>,
    waiter: Waiter,
    shard: u8,
    stage: u8,
}

impl<T> fmt::Debug for Recv<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Recv").finish_non_exhaustive()
    }
}

/// Polls a pinned intrusive `Waiter` for the next message, parking on a shard
/// if empty.
///
/// # Safety
///
/// `node` must point to a pinned `Waiter` that remains valid until unlinked via
/// `unlink_waiter` or woken by a sender.
#[cold]
#[inline(never)]
unsafe fn poll_recv_slow<T: Clone>(
    shared: &SharedHeader<T>,
    next: &mut u64,
    node: NonNull<Waiter>,
    shard_slot: &mut u8,
    stage: &mut u8,
    cx: &mut Context<'_>,
) -> Poll<Result<T, error::RecvError>> {
    loop {
        if *stage == STAGE_PARKED {
            // SAFETY: `node` is pinned for the duration of the wait.
            let waiter = unsafe { node.as_ref() };
            let woken = waiter.woken.load(Ordering::Acquire);
            if woken != 0 {
                *stage = STAGE_IDLE;
            } else {
                let waker_ptr = waiter.waker.get().cast::<Waker>().cast_const();
                // SAFETY: While `STAGE_PARKED` and `woken == 0`, `waker` is
                // initialized and senders only copy it read-only.
                if unsafe { waker_eq(waker_ptr, cx.waker()) } {
                    return Poll::Pending;
                }
                let cloned = cx.waker().clone();
                let shard = *shard_slot as usize;
                let guard = shared.shards[shard].lock();
                let woken_locked = waiter.woken.load(Ordering::Relaxed);
                if woken_locked != 0 {
                    drop(guard);
                    drop(cloned);
                    *stage = STAGE_IDLE;
                } else {
                    let waker_slot = waiter.waker.get();
                    // SAFETY: Under the shard lock with `woken == 0`, `waker`
                    // is initialized and exclusively owned.
                    let old = unsafe { waker_slot.cast::<Waker>().read() };
                    // SAFETY: Same exclusive access under shard lock.
                    unsafe { (*waker_slot).write(cloned) };
                    drop(guard);
                    drop(old);
                    return Poll::Pending;
                }
            }
        }

        let s = shared.pub_state.load(Ordering::Acquire);
        if (s >> POS_SHIFT) != *next {
            let coop = ready!(crate::coop::poll_proceed(cx));
            match try_recv_from_state(shared, next, s) {
                Ok(v) => {
                    coop.made_progress();
                    return Poll::Ready(Ok(v));
                }
                Err(error::TryRecvError::Lagged(n)) => {
                    coop.made_progress();
                    return Poll::Ready(Err(error::RecvError::Lagged(n)));
                }
                Err(error::TryRecvError::Closed) => {
                    coop.made_progress();
                    return Poll::Ready(Err(error::RecvError::Closed));
                }
                Err(error::TryRecvError::Empty) => continue,
            }
        }
        if (s & B_CLOSED) != 0 {
            let coop = ready!(crate::coop::poll_proceed(cx));
            coop.made_progress();
            return Poll::Ready(Err(error::RecvError::Closed));
        }

        // Park on one of 4 shards; clone waker outside shard lock.
        let shard = shard_for(node);
        let bit = 1u64 << (1 + shard);
        let cloned = cx.waker().clone();
        let mut list = shared.shards[shard].lock();
        // SAFETY: `node` is pinned and live for the duration of the wait.
        let waiter = unsafe { node.as_ref() };
        waiter.woken.store(0, Ordering::Relaxed);
        // SAFETY: `node` is unlinked (`STAGE_IDLE`), so we own `has_waker` under shard lock.
        unsafe { *waiter.has_waker.get() = true };
        // SAFETY: Same exclusive access under shard lock.
        unsafe { (*waiter.waker.get()).write(cloned) };
        // SAFETY: `node` is pinned and unlinked.
        unsafe { list.push_back(node) };

        // Single-word modification order with `Sender::send` / `Sender::drop`.
        let prev = shared.pub_state.fetch_or(bit, Ordering::AcqRel);
        if (prev >> POS_SHIFT) != *next || (prev & B_CLOSED) != 0 {
            // SAFETY: Still holding `shards[shard].lock()` since `push_back`.
            unsafe { list.remove(node) };
            if list.head.is_none() {
                shared.pub_state.fetch_and(!bit, Ordering::Release);
            }
            // SAFETY: Still holding `shards[shard].lock()`.
            unsafe { *waiter.has_waker.get() = false };
            // SAFETY: We just wrote `cloned` into `waker` under this lock.
            let w = unsafe { waiter.waker.get().cast::<Waker>().read() };
            drop(list);
            drop(w);
            continue;
        }

        *shard_slot = shard as u8;
        *stage = STAGE_PARKED;
        return Poll::Pending;
    }
}

impl<T: Clone> Future for Recv<'_, T> {
    type Output = Result<T, error::RecvError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned; project fields via raw pointers only.
        let this = unsafe { Pin::into_inner_unchecked(self) as *mut Self };
        // SAFETY: `this` is valid for the duration of `poll`.
        let waiter_ptr = unsafe { addr_of!((*this).waiter) }.cast_mut();
        // SAFETY: `waiter_ptr` points to a field of live `this`.
        let node = unsafe { NonNull::new_unchecked(waiter_ptr) };
        // SAFETY: `stage` is not pinned.
        let stage = unsafe { &mut (*this).stage };
        // SAFETY: `shard` is not pinned.
        let shard = unsafe { &mut (*this).shard };
        // SAFETY: `rx` is not pinned.
        let rx = unsafe { &mut *(*this).rx };

        if *stage == STAGE_PARKED {
            // SAFETY: `node` is pinned for the lifetime of `Recv`.
            let waiter = unsafe { node.as_ref() };
            let woken = waiter.woken.load(Ordering::Acquire);
            if woken == 0 {
                let waker_ptr = waiter.waker.get().cast::<Waker>().cast_const();
                // SAFETY: While `STAGE_PARKED` and `woken == 0`, `waker` is
                // initialized and senders only perform read-only copies.
                if unsafe { waker_eq(waker_ptr, cx.waker()) } {
                    return Poll::Pending;
                }
                // SAFETY: `node` is pinned until `Recv::drop`.
                return unsafe { poll_recv_slow(&rx.shared, &mut rx.next, node, shard, stage, cx) };
            }
            *stage = STAGE_IDLE;
        }

        let s = rx.shared.pub_state.load(Ordering::Acquire);
        if (s >> POS_SHIFT) != rx.next {
            let coop = ready!(crate::coop::poll_proceed(cx));
            match try_recv_from_state(&rx.shared, &mut rx.next, s) {
                Ok(v) => {
                    coop.made_progress();
                    return Poll::Ready(Ok(v));
                }
                Err(error::TryRecvError::Lagged(n)) => {
                    coop.made_progress();
                    return Poll::Ready(Err(error::RecvError::Lagged(n)));
                }
                Err(error::TryRecvError::Closed) => {
                    coop.made_progress();
                    return Poll::Ready(Err(error::RecvError::Closed));
                }
                Err(error::TryRecvError::Empty) => {}
            }
        } else if (s & B_CLOSED) != 0 {
            let coop = ready!(crate::coop::poll_proceed(cx));
            coop.made_progress();
            return Poll::Ready(Err(error::RecvError::Closed));
        }

        // SAFETY: `node` is pinned until `Recv::drop`.
        unsafe { poll_recv_slow(&rx.shared, &mut rx.next, node, shard, stage, cx) }
    }
}

#[inline]
fn unlink_waiter<T>(shared: &SharedHeader<T>, waiter: &Waiter, shard: u8, stage: &mut u8) {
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
                .pub_state
                .fetch_and(!(1u64 << (1 + shard)), Ordering::Release);
        }
        // SAFETY: Shard lock synchronizes `has_waker` while `woken == 0`.
        let has_waker = unsafe { *waiter.has_waker.get() };
        if has_waker {
            // SAFETY: Shard lock synchronizes `has_waker` while `woken == 0`.
            unsafe { *waiter.has_waker.get() = false };
            // SAFETY: `has_waker` was true so `waker` is initialized; we cleared
            // `has_waker` under the shard lock so it is read out once.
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

impl<T> Drop for Recv<'_, T> {
    #[inline]
    fn drop(&mut self) {
        unlink_waiter(&self.rx.shared, &self.waiter, self.shard, &mut self.stage);
    }
}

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
#[cfg(all(test, not(ruio_loom)))]
mod tests;
