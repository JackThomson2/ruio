//! Lock-free Vyukov bounded ring buffer for typical capacities (`2..=2048`).

#[cfg(not(all(test, ruio_loom)))]
use std::cell::UnsafeCell;
use std::hint::spin_loop;
use std::mem::MaybeUninit;
use std::ptr::NonNull;
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};

#[cfg(all(test, ruio_loom))]
use loom::cell::UnsafeCell;

use super::super::error;
use crate::blocking::park_thread;
use crate::notify::Notify;
use crate::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering, fence};
use crate::sync::lock::WaitMutex as Mutex;

use super::super::wake;
use super::waiter::{
    NODE_CLOSED, NODE_GRANTED, NODE_IDLE, NODE_WAITING, WaitList, WaitNode, WakeBatch,
};

/// Maximum exponential backoff exponent (`2^4 = 16` pause hints) on contended
/// tail CAS retries — breaks cache-line livelock without overspinning under
/// host oversubscription.
const MAX_BACKOFF_SHIFT: u32 = 4;

/// Brief spin budget when `try_recv` encounters a ticket that has been
/// reserved by a synchronous sender not yet done writing its slot.
const TRY_RECV_SPINS: usize = 32;

#[cfg_attr(target_arch = "aarch64", repr(align(128)))]
#[cfg_attr(not(target_arch = "aarch64"), repr(align(64)))]
pub(super) struct Aligned<T>(pub(super) T);

const T_SLOW: u64 = 1;
const T_CLOSED: u64 = 2;
const T_STEP: u64 = 4;
pub(super) const T_SHIFT: u32 = 2;
pub(super) const SEQ_MASK: u64 = (1u64 << 62) - 1;
const H_WAITERS: u64 = 1 << 63;

#[inline(always)]
pub(super) fn seq_add(seq: u64, n: u64) -> u64 {
    seq.wrapping_add(n) & SEQ_MASK
}

#[inline(always)]
pub(super) fn seq_diff(tail: u64, head: u64) -> u64 {
    // The mask also strips H_WAITERS from a published head.
    tail.wrapping_sub(head) & SEQ_MASK
}

const TX_CLOSED: u8 = 4;

#[inline(always)]
pub(super) fn s_empty(seq: u64) -> u64 {
    seq << 2
}

#[inline(always)]
fn s_rx_wait(seq: u64) -> u64 {
    (seq << 2) | 1
}

#[inline(always)]
pub(super) fn s_ready(seq: u64) -> u64 {
    (seq << 2) | 2
}

#[inline(always)]
fn s_dropped(seq: u64) -> u64 {
    (seq << 2) | 3
}

pub(super) struct Slot<T> {
    pub(super) stamp: AtomicU64,
    value: UnsafeCell<MaybeUninit<T>>,
}

impl<T> Slot<T> {
    /// # Safety
    /// The caller owns the empty slot and is synchronized after its last read.
    #[inline(always)]
    unsafe fn write(&self, value: T) {
        let write = |ptr: *mut MaybeUninit<T>| {
            // SAFETY: The caller has exclusive access to the payload.
            unsafe { (*ptr).write(value) };
        };
        #[cfg(all(test, ruio_loom))]
        self.value.with_mut(write);
        #[cfg(not(all(test, ruio_loom)))]
        write(self.value.get());
    }

    /// # Safety
    /// The caller exclusively owns the initialized payload.
    #[inline(always)]
    unsafe fn take(&self) -> T {
        let read = |ptr: *const MaybeUninit<T>| {
            // SAFETY: The caller has exclusive access to the payload.
            let cell = unsafe { &*ptr };
            // SAFETY: The caller owns the initialized value.
            unsafe { cell.assume_init_read() }
        };
        #[cfg(all(test, ruio_loom))]
        {
            self.value.with(read)
        }
        #[cfg(not(all(test, ruio_loom)))]
        {
            read(self.value.get())
        }
    }
}

struct ReaderState {
    waker: Option<Waker>,
    tx_closed: bool,
}

pub(super) struct Ring<T> {
    // Immutable hot read-only fields share one line across all cores.
    pub(super) cap: u64,
    mask: usize,
    slots: Box<[Slot<T>]>,
    pub(super) tail: Aligned<AtomicU64>,
    // Only the receiver advances the sequence. A nonempty wait list has
    // H_WAITERS set unless the receiver has consumed it and owes a wake pass.
    pub(super) head_pub: Aligned<AtomicU64>,
    tx_state: Aligned<AtomicU8>,
    pub(super) tx_count: Aligned<AtomicUsize>,
    reserved: AtomicUsize,
    active_permits: AtomicUsize,
    waiters: Aligned<Mutex<WaitList>>,
    reader: Aligned<Mutex<ReaderState>>,
    pub(super) receiver_closed: Notify,
}

// SAFETY: `T: Send` items transfer ownership from senders to the single
// receiver (or are dropped by the last owner) with Release/Acquire pairing.
unsafe impl<T: Send> Send for Ring<T> {}
// SAFETY: Concurrent senders synchronize on `tail`, `waiters`, and per-slot
// `stamp`; only the single receiver reads committed values.
unsafe impl<T: Send> Sync for Ring<T> {}

pub(super) enum ClaimErr {
    Full,
    Closed,
    RetryFast,
}

impl<T> Ring<T> {
    pub(super) fn new(cap: usize) -> Arc<Self> {
        let mask = if cap.is_power_of_two() { cap - 1 } else { 0 };
        let slots: Box<[Slot<T>]> = (0..cap)
            .map(|i| Slot {
                stamp: AtomicU64::new(s_empty(i as u64)),
                value: UnsafeCell::new(MaybeUninit::uninit()),
            })
            .collect();
        Arc::new(Self {
            cap: cap as u64,
            mask,
            slots,
            tail: Aligned(AtomicU64::new(0)),
            head_pub: Aligned(AtomicU64::new(0)),
            tx_state: Aligned(AtomicU8::new(0)),
            tx_count: Aligned(AtomicUsize::new(1)),
            reserved: AtomicUsize::new(0),
            active_permits: AtomicUsize::new(0),
            waiters: Aligned(Mutex::new(WaitList::new())),
            reader: Aligned(Mutex::new(ReaderState {
                waker: None,
                tx_closed: false,
            })),
            receiver_closed: Notify::new(),
        })
    }

    #[inline(always)]
    fn slot_idx(&self, seq: u64) -> usize {
        if self.mask != 0 {
            (seq as usize) & self.mask
        } else {
            (seq % self.cap) as usize
        }
    }

    #[inline(always)]
    pub(super) fn slot(&self, seq: u64) -> &Slot<T> {
        let idx = self.slot_idx(seq);
        // SAFETY: `self.slots.len() == self.cap`. When `mask != 0`, `cap` is a
        // power of two so `seq & (cap - 1) < cap`; otherwise `seq % cap < cap`.
        unsafe { self.slots.get_unchecked(idx) }
    }

    #[inline]
    pub(super) fn is_rx_closed(&self) -> bool {
        (self.tx_state.0.load(Ordering::Acquire) & TX_CLOSED) != 0
    }

    #[inline]
    pub(super) fn is_closed_for_rx(&self) -> bool {
        self.is_rx_closed() || self.tx_count.0.load(Ordering::Acquire) == 0
    }

    #[inline]
    pub(super) fn capacity_from_head(&self, head: u64) -> usize {
        let tail = self.tail.0.load(Ordering::Acquire) >> T_SHIFT;
        let res = self.reserved.load(Ordering::Acquire);
        let queued = seq_diff(tail, head) as usize;
        (self.cap as usize).saturating_sub(queued.saturating_add(res))
    }

    #[inline]
    pub(super) fn capacity_tx(&self) -> usize {
        // Load `head_pub` strictly before `tail` so `tail >= head` always holds.
        let head = self.head_pub.0.load(Ordering::Acquire);
        self.capacity_from_head(head)
    }

    #[cold]
    fn wake_reader(&self) {
        let waker = self.reader.0.lock().waker.take();
        wake(waker);
    }

    pub(super) fn close_tx(&self) {
        let waker = {
            let mut r = self.reader.0.lock();
            r.tx_closed = true;
            r.waker.take()
        };
        wake(waker);
    }

    #[cold]
    fn handle_publish_slow(&self, seq: u64, prev: u64, slot: &Slot<T>) {
        if prev == s_rx_wait(seq) {
            self.wake_reader();
        } else if prev == s_dropped(seq) {
            // Receiver dropped before we published `s_ready(seq)` and did not
            // read `slot.value`. Reclaim ownership and drop immediately.
            fence(Ordering::Acquire);
            // SAFETY: We just wrote `slot.value`, and seeing `s_dropped(seq)`
            // guarantees `Receiver::drop` saw `!= s_ready(seq)` and skipped it.
            drop(unsafe { slot.take() });
        }
    }

    /// Write `item` into the slot exclusively claimed for `seq`.
    ///
    /// # Safety
    /// Caller owns sequence ticket `seq` and synchronized after `rx`'s read of
    /// `seq - cap` (either via `slot.stamp` Acquire or `head_pub` Acquire).
    #[inline(always)]
    pub(super) unsafe fn write_slot(&self, seq: u64, item: T) {
        let slot = self.slot(seq);
        // SAFETY: Caller owns the empty slot for `seq` after any prior read.
        unsafe { slot.write(item) };
        let prev = slot.stamp.swap(s_ready(seq), Ordering::Release);
        if prev != s_empty(seq) {
            self.handle_publish_slow(seq, prev, slot);
        }
    }

    #[inline(always)]
    pub(super) fn try_claim_fast(&self) -> Result<u64, ClaimErr> {
        let mut t = self.tail.0.load(Ordering::Relaxed);
        let mut backoff = 0u32;
        loop {
            if (t & (T_SLOW | T_CLOSED)) != 0 {
                if (t & T_CLOSED) != 0 {
                    return Err(ClaimErr::Closed);
                }
                match self.try_claim_under_slow() {
                    Err(ClaimErr::RetryFast) => {
                        t = self.tail.0.load(Ordering::Relaxed);
                        continue;
                    }
                    other => return other,
                }
            }
            let seq = t >> T_SHIFT;
            let slot = self.slot(seq);
            let st = slot.stamp.load(Ordering::Acquire);
            if (st & !1) != s_empty(seq) {
                let t2 = self.tail.0.load(Ordering::Relaxed);
                if t2 != t {
                    t = t2;
                    continue;
                }
                return Err(ClaimErr::Full);
            }
            match self.tail.0.compare_exchange_weak(
                t,
                t.wrapping_add(T_STEP),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(seq),
                Err(actual) => {
                    t = actual;
                    backoff = (backoff + 1).min(MAX_BACKOFF_SHIFT);
                    for _ in 0..(1u32 << backoff) {
                        spin_loop();
                    }
                }
            }
        }
    }

    #[inline(always)]
    pub(super) fn try_send(&self, value: T) -> Result<(), error::TrySendError<T>> {
        match self.try_claim_fast() {
            Ok(seq) => {
                // SAFETY: `try_claim_fast` observed `s_empty(seq)`, issued an
                // Acquire fence, and exclusively claimed `seq`.
                unsafe { self.write_slot(seq, value) };
                Ok(())
            }
            Err(ClaimErr::Closed) => Err(error::TrySendError::Closed(value)),
            Err(ClaimErr::Full | ClaimErr::RetryFast) => Err(error::TrySendError::Full(value)),
        }
    }

    #[cold]
    fn try_claim_under_slow(&self) -> Result<u64, ClaimErr> {
        let w = self.waiters.0.lock();
        if w.rx_closed {
            return Err(ClaimErr::Closed);
        }
        if w.len > 0 {
            return Err(ClaimErr::Full);
        }
        let t = self.tail.0.load(Ordering::Acquire);
        if (t & T_CLOSED) != 0 {
            return Err(ClaimErr::Closed);
        }
        if (t & T_SLOW) == 0 {
            return Err(ClaimErr::RetryFast);
        }
        let head = self.head_pub.0.load(Ordering::Acquire);
        let res = w.reserved();
        let seq = t >> T_SHIFT;
        if seq_diff(seq, head) + (res as u64) >= self.cap {
            return Err(ClaimErr::Full);
        }
        let next_t = if res == 0 {
            (t & !T_SLOW).wrapping_add(T_STEP)
        } else {
            t.wrapping_add(T_STEP)
        };
        self.tail.0.store(next_t, Ordering::Release);
        Ok(seq)
    }

    pub(super) fn try_reserve(&self) -> Result<(), error::TrySendError<()>> {
        let t_snap = self.tail.0.load(Ordering::Relaxed);
        if (t_snap & T_CLOSED) != 0 {
            return Err(error::TrySendError::Closed(()));
        }
        if (t_snap & T_SLOW) == 0 {
            let seq = t_snap >> T_SHIFT;
            if (self.slot(seq).stamp.load(Ordering::Relaxed) & !1) != s_empty(seq)
                && self.tail.0.load(Ordering::Relaxed) == t_snap
            {
                return Err(error::TrySendError::Full(()));
            }
        }
        let mut w = self.waiters.0.lock();
        if w.rx_closed {
            return Err(error::TrySendError::Closed(()));
        }
        if w.len > 0 {
            return Err(error::TrySendError::Full(()));
        }
        let prev_t = self.tail.0.fetch_or(T_SLOW, Ordering::AcqRel);
        if (prev_t & T_CLOSED) != 0 {
            return Err(error::TrySendError::Closed(()));
        }
        let seq = prev_t >> T_SHIFT;
        let head = self.head_pub.0.load(Ordering::Acquire);
        let res = w.reserved();
        if seq_diff(seq, head) + (res as u64) >= self.cap {
            if res == 0 {
                self.tail.0.fetch_and(!T_SLOW, Ordering::Release);
            }
            return Err(error::TrySendError::Full(()));
        }
        w.active_permits += 1;
        self.active_permits
            .store(w.active_permits, Ordering::Release);
        self.reserved.store(w.reserved(), Ordering::Release);
        Ok(())
    }

    pub(super) fn send_with_permit(&self, value: T) {
        let seq = {
            let mut w = self.waiters.0.lock();
            w.active_permits -= 1;
            let res = w.reserved();
            if w.rx_dropped {
                self.reserved.store(res, Ordering::Release);
                self.active_permits
                    .store(w.active_permits, Ordering::Release);
                None
            } else {
                // Synchronize with `rx`'s prior read of `seq - cap`.
                let _ = self.head_pub.0.load(Ordering::Acquire);
                let t = self.tail.0.load(Ordering::Relaxed);
                debug_assert_ne!(t & T_SLOW, 0);
                let seq = t >> T_SHIFT;
                let clear_slow = res == 0 && w.len == 0;
                let next_t = if clear_slow {
                    (t & !T_SLOW).wrapping_add(T_STEP)
                } else {
                    t.wrapping_add(T_STEP)
                };
                // Publish `tail` strictly BEFORE decrementing `active_permits`
                // so a closed `rx` checking `active_permits == 0` then `tail == head`
                // never reports EOF ahead of this permit's item.
                self.tail.0.store(next_t, Ordering::Release);
                self.reserved.store(res, Ordering::Release);
                self.active_permits
                    .store(w.active_permits, Ordering::Release);
                Some(seq)
            }
        };
        if let Some(seq) = seq {
            // SAFETY: We converted our active permit into exclusive ownership of
            // `seq` and loaded `head_pub` with Acquire above.
            unsafe { self.write_slot(seq, value) };
        } else {
            drop(value);
        }
    }

    pub(super) fn drop_permit(&self) {
        let (next_sender, wake_eof) = {
            let mut w = self.waiters.0.lock();
            w.active_permits -= 1;
            if !w.rx_closed
                // SAFETY: We hold `waiters.0`.
                && let Some(sw) = unsafe { w.pop_grant() }
            {
                w.granted += 1;
                if w.len == 0 {
                    self.clear_waiter_hint();
                }
                self.active_permits
                    .store(w.active_permits, Ordering::Release);
                (Some(sw), false)
            } else {
                let res = w.reserved();
                self.reserved.store(res, Ordering::Release);
                self.active_permits
                    .store(w.active_permits, Ordering::Release);
                if res == 0 && w.len == 0 && !w.rx_closed {
                    self.tail.0.fetch_and(!T_SLOW, Ordering::Release);
                }
                let wake_eof = w.rx_closed && !w.rx_dropped && w.active_permits == 0;
                (None, wake_eof)
            }
        };
        wake(next_sender);
        if wake_eof {
            self.wake_reader();
        }
    }

    #[inline]
    fn claim_granted_send(&self) -> Result<u64, ()> {
        let mut w = self.waiters.0.lock();
        w.granted -= 1;
        let res = w.reserved();
        self.reserved.store(res, Ordering::Release);
        if w.rx_closed {
            if res == 0 && w.len == 0 {
                self.tail.0.fetch_and(!T_SLOW, Ordering::Release);
            }
            return Err(());
        }
        // Synchronize with `rx`'s prior read of `seq - cap`.
        let _ = self.head_pub.0.load(Ordering::Acquire);
        let t = self.tail.0.load(Ordering::Relaxed);
        debug_assert_ne!(t & T_SLOW, 0);
        let next_t = if res == 0 && w.len == 0 {
            (t & !T_SLOW).wrapping_add(T_STEP)
        } else {
            t.wrapping_add(T_STEP)
        };
        self.tail.0.store(next_t, Ordering::Release);
        Ok(t >> T_SHIFT)
    }

    fn claim_granted_permit(&self) -> Result<(), ()> {
        let mut w = self.waiters.0.lock();
        w.granted -= 1;
        if w.rx_closed {
            let res = w.reserved();
            self.reserved.store(res, Ordering::Release);
            if res == 0 && w.len == 0 {
                self.tail.0.fetch_and(!T_SLOW, Ordering::Release);
            }
            return Err(());
        }
        w.active_permits += 1;
        self.active_permits
            .store(w.active_permits, Ordering::Release);
        Ok(())
    }

    /// Wait for a send ticket (when `FOR_PERMIT == false`) or a `Permit` (when
    /// `FOR_PERMIT == true`). Returns `Ok(seq)` (or `Ok(0)` for permit).
    ///
    /// # Safety
    /// `node` points to a pinned `WaitNode` that cancels before being dropped.
    #[cold]
    unsafe fn poll_wait_slow<const FOR_PERMIT: bool>(
        &self,
        node: NonNull<WaitNode>,
        cx: &Context<'_>,
        initial_state: u8,
    ) -> Poll<Result<u64, ()>> {
        let mut owned = (initial_state == NODE_IDLE).then(|| cx.waker().clone());
        loop {
            let mut w = self.waiters.0.lock();
            // SAFETY: `node` is pinned and alive for this poll; atomic load.
            let st = unsafe { (*node.as_ptr()).state.load(Ordering::Relaxed) };
            match st {
                NODE_GRANTED => {
                    // SAFETY: `rx` already unlinked `node` before storing `NODE_GRANTED`.
                    unsafe { (*node.as_ptr()).state.store(NODE_IDLE, Ordering::Relaxed) };
                    w.granted -= 1;
                    if w.rx_closed {
                        let res = w.reserved();
                        self.reserved.store(res, Ordering::Release);
                        if res == 0 && w.len == 0 {
                            self.tail.0.fetch_and(!T_SLOW, Ordering::Release);
                        }
                        drop(w);
                        drop(owned);
                        return Poll::Ready(Err(()));
                    }
                    let res_val = if FOR_PERMIT {
                        w.active_permits += 1;
                        self.active_permits
                            .store(w.active_permits, Ordering::Release);
                        0
                    } else {
                        let res = w.reserved();
                        self.reserved.store(res, Ordering::Release);
                        let _ = self.head_pub.0.load(Ordering::Acquire);
                        let t = self.tail.0.load(Ordering::Relaxed);
                        let next_t = if res == 0 && w.len == 0 {
                            (t & !T_SLOW).wrapping_add(T_STEP)
                        } else {
                            t.wrapping_add(T_STEP)
                        };
                        self.tail.0.store(next_t, Ordering::Release);
                        t >> T_SHIFT
                    };
                    drop(w);
                    drop(owned);
                    return Poll::Ready(Ok(res_val));
                }
                NODE_CLOSED => {
                    // SAFETY: `close` already unlinked `node`.
                    unsafe { (*node.as_ptr()).state.store(NODE_IDLE, Ordering::Relaxed) };
                    drop(w);
                    drop(owned);
                    return Poll::Ready(Err(()));
                }
                NODE_WAITING => {
                    // SAFETY: We hold `waiters.0` and `st == NODE_WAITING`.
                    if unsafe { WaitList::update_waker(node, cx.waker(), &mut owned) }.is_err() {
                        drop(w);
                        owned = Some(cx.waker().clone());
                        continue;
                    }
                    drop(w);
                    drop(owned);
                    return Poll::Pending;
                }
                _ => {}
            }
            if w.rx_closed {
                drop(w);
                drop(owned);
                return Poll::Ready(Err(()));
            }
            let prev_t = self.tail.0.fetch_or(T_SLOW, Ordering::AcqRel);
            if (prev_t & T_CLOSED) != 0 {
                drop(w);
                drop(owned);
                return Poll::Ready(Err(()));
            }
            if w.len == 0 {
                // Either we acquire the head from an earlier publication or
                // the next publication takes our hint and locks the wait list
                // after we link the node. Hint changes are RMWs so Acquire
                // still pairs with the receiver's Release through them.
                let head = self.head_pub.0.fetch_or(H_WAITERS, Ordering::Acquire);
                let res = w.reserved();
                let cur_t = self.tail.0.load(Ordering::Relaxed);
                let seq = cur_t >> T_SHIFT;
                if seq_diff(seq, head) + (res as u64) < self.cap {
                    self.clear_waiter_hint();
                    let out = if FOR_PERMIT {
                        w.active_permits += 1;
                        self.active_permits
                            .store(w.active_permits, Ordering::Release);
                        self.reserved.store(w.reserved(), Ordering::Release);
                        0
                    } else {
                        let next_t = if res == 0 {
                            (cur_t & !T_SLOW).wrapping_add(T_STEP)
                        } else {
                            cur_t.wrapping_add(T_STEP)
                        };
                        self.tail.0.store(next_t, Ordering::Release);
                        seq
                    };
                    drop(w);
                    drop(owned);
                    return Poll::Ready(Ok(out));
                }
            }
            let Some(fresh) = owned.take() else {
                drop(w);
                owned = Some(cx.waker().clone());
                continue;
            };
            // SAFETY: We hold `waiters.0`, `node` is pinned and `NODE_IDLE`.
            unsafe { w.push_back(node, fresh) };
            drop(w);
            return Poll::Pending;
        }
    }

    /// Cancel a pinned `WaitNode` when its future is dropped.
    ///
    /// # Safety
    /// `node` points to the pinned `WaitNode` owned by the dropping future.
    pub(super) unsafe fn cancel_waiter(&self, node: NonNull<WaitNode>) {
        // SAFETY: `node` is alive inside its owner's `Drop`.
        let st = unsafe { (*node.as_ptr()).state.load(Ordering::Acquire) };
        if st == NODE_IDLE || st == NODE_CLOSED {
            return;
        }
        let (next_sender, old_waker) = {
            let mut w = self.waiters.0.lock();
            // SAFETY: We hold `waiters.0`.
            match unsafe { (*node.as_ptr()).state.load(Ordering::Relaxed) } {
                NODE_WAITING => {
                    // SAFETY: We hold `waiters.0` and verified `NODE_WAITING`.
                    let ow = unsafe { w.unlink(node) };
                    if w.len == 0 {
                        self.clear_waiter_hint();
                        if w.reserved() == 0 && !w.rx_closed {
                            self.tail.0.fetch_and(!T_SLOW, Ordering::Release);
                        }
                    }
                    (None, ow)
                }
                NODE_GRANTED => {
                    // SAFETY: Already unlinked by `rx`.
                    unsafe { (*node.as_ptr()).state.store(NODE_IDLE, Ordering::Relaxed) };
                    let nw = if !w.rx_closed {
                        // SAFETY: We hold `waiters.0`.
                        unsafe { w.pop_grant() }
                    } else {
                        None
                    };
                    if nw.is_none() {
                        w.granted -= 1;
                        let res = w.reserved();
                        self.reserved.store(res, Ordering::Release);
                        if res == 0 && w.len == 0 && !w.rx_closed {
                            self.tail.0.fetch_and(!T_SLOW, Ordering::Release);
                        }
                    } else if w.len == 0 {
                        self.clear_waiter_hint();
                    }
                    (nw, None)
                }
                _ => (None, None),
            }
        };
        drop(old_waker);
        wake(next_sender);
    }

    // Hold the waiter lock so clearing the hint cannot erase a registration.
    fn clear_waiter_hint(&self) {
        self.head_pub.0.fetch_and(!H_WAITERS, Ordering::Relaxed);
    }

    #[cold]
    fn wake_senders(&self, head: u64) {
        let mut wakes = WakeBatch::new();
        {
            let mut w = self.waiters.0.lock();
            if w.rx_closed || w.len == 0 {
                return;
            }
            let tail_seq = self.tail.0.load(Ordering::Relaxed) >> T_SHIFT;
            let used = seq_diff(tail_seq, head) + (w.reserved() as u64);
            let free = self.cap.saturating_sub(used) as usize;
            let mut granted_now = 0usize;
            for _ in 0..free {
                // SAFETY: We hold `waiters.0`.
                let Some(sw) = (unsafe { w.pop_grant() }) else {
                    break;
                };
                wakes.push(sw);
                granted_now += 1;
            }
            if granted_now > 0 {
                w.granted += granted_now;
                self.reserved.store(w.reserved(), Ordering::Release);
            }
            if w.len != 0 {
                // Re-arm under the lock so cancellation cannot clear the
                // hint before we set it again.
                self.head_pub.0.fetch_or(H_WAITERS, Ordering::Relaxed);
            }
        }
        wakes.wake_all();
    }

    #[inline(always)]
    fn publish_head(&self, new_head: u64) {
        if self.head_pub.0.swap(new_head, Ordering::Release) & H_WAITERS != 0 {
            self.wake_senders(new_head);
        }
    }

    #[cold]
    pub(super) fn poll_park_rx(&self, head: u64, cx: &Context<'_>) -> Poll<bool> {
        let slot = self.slot(head);
        let r_stamp = s_ready(head);
        let w_stamp = s_rx_wait(head);
        let mut owned = Some(cx.waker().clone());
        let mut r = self.reader.0.lock();
        if !r
            .waker
            .as_ref()
            .is_some_and(|old| old.will_wake(cx.waker()))
        {
            owned = r.waker.replace(owned.take().unwrap());
        }
        let mut cur = slot.stamp.load(Ordering::Acquire);
        loop {
            if cur == r_stamp {
                drop(r);
                drop(owned);
                return Poll::Ready(true);
            }
            if cur == w_stamp {
                break;
            }
            match slot.stamp.compare_exchange_weak(
                cur,
                w_stamp,
                Ordering::Relaxed,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        // Check EOF while holding `reader.0` so neither `close_tx` nor
        // `drop_permit` can slip its wake in ahead of our waker registration.
        if r.tx_closed && (self.tail.0.load(Ordering::Acquire) >> T_SHIFT) == head {
            drop(r);
            drop(owned);
            return Poll::Ready(false);
        }
        if (self.tx_state.0.load(Ordering::Acquire) & TX_CLOSED) != 0
            && self.active_permits.load(Ordering::Acquire) == 0
            && (self.tail.0.load(Ordering::Acquire) >> T_SHIFT) == head
        {
            drop(r);
            drop(owned);
            return Poll::Ready(false);
        }
        drop(r);
        drop(owned);
        Poll::Pending
    }

    pub(super) fn close_rx(&self, dropping: bool) -> u64 {
        let mut wakes = WakeBatch::new();
        let (notify, final_tail) = {
            let mut w = self.waiters.0.lock();
            if dropping {
                w.rx_dropped = true;
            }
            let tail = self.tail.0.fetch_or(T_CLOSED, Ordering::AcqRel);
            let first_close = !w.rx_closed;
            if first_close {
                self.tx_state.0.store(TX_CLOSED, Ordering::Release);
                if w.len != 0 {
                    self.clear_waiter_hint();
                }
                // SAFETY: We hold `waiters.0`.
                unsafe { w.close_all(&mut wakes) };
            }
            (first_close, tail >> T_SHIFT)
        };
        wakes.wake_all();
        if notify {
            self.receiver_closed.notify_waiters();
        }
        final_tail
    }

    pub(super) fn drop_rx(&self, head: u64) {
        let end = self.close_rx(true);
        let stale_waker = self.reader.0.lock().waker.take();
        drop(stale_waker);

        // Unwind-safe drain: if a payload's `Drop` panics, `DrainGuard::drop`
        // still stamps `s_dropped` and drops every remaining committed slot.
        struct DrainGuard<'a, T> {
            ring: &'a Ring<T>,
            head: u64,
            end: u64,
        }
        impl<T> Drop for DrainGuard<'_, T> {
            fn drop(&mut self) {
                while self.head != self.end {
                    let h = self.head;
                    self.head = seq_add(h, 1);
                    let slot = self.ring.slot(h);
                    if slot.stamp.swap(s_dropped(h), Ordering::Acquire) == s_ready(h) {
                        // SAFETY: `s_ready(h)` transferred ownership of the
                        // initialized payload to the receiver.
                        drop(unsafe { slot.take() });
                    }
                }
            }
        }
        let mut guard = DrainGuard {
            ring: self,
            head,
            end,
        };
        while guard.head != guard.end {
            let h = guard.head;
            guard.head = seq_add(h, 1);
            let slot = guard.ring.slot(h);
            if slot.stamp.swap(s_dropped(h), Ordering::Acquire) == s_ready(h) {
                // SAFETY: `s_ready(h)` transferred ownership of `slot.value`.
                drop(unsafe { slot.take() });
            }
        }
    }

    #[inline(always)]
    pub(super) fn read_ready_one(&self, head: &mut u64) -> T {
        self.read_ready_slot(head, self.slot(*head))
    }

    #[inline(always)]
    fn read_ready_slot(&self, head: &mut u64, slot: &Slot<T>) -> T {
        let h = *head;
        // SAFETY: Caller verified `slot.stamp == s_ready(h)` with Acquire.
        let value = unsafe { slot.take() };
        slot.stamp
            .store(s_empty(seq_add(h, self.cap)), Ordering::Release);
        let next = seq_add(h, 1);
        *head = next;
        self.publish_head(next);
        value
    }

    pub(super) fn drain_ready_many(
        &self,
        head: &mut u64,
        buffer: &mut Vec<T>,
        limit: usize,
    ) -> usize {
        let start = *head;
        let mut count = 0usize;
        while count < limit {
            let h = seq_add(start, count as u64);
            if self.slot(h).stamp.load(Ordering::Relaxed) != s_ready(h) {
                break;
            }
            count += 1;
        }
        if count == 0 {
            return 0;
        }
        // One batched Acquire fence pairs with every writer's Release swap on
        // `start..start + count`.
        fence(Ordering::Acquire);
        buffer.reserve(count);
        let base_len = buffer.len();
        let spare = buffer.spare_capacity_mut();
        for (i, dst) in spare.iter_mut().take(count).enumerate() {
            let h = seq_add(start, i as u64);
            // SAFETY: `stamp == s_ready(h)` was observed before the Acquire fence.
            dst.write(unsafe { self.slot(h).take() });
        }
        // SAFETY: All `count` elements in `base_len..base_len + count` were just
        // initialized without any possible panic in between.
        unsafe { buffer.set_len(base_len + count) };
        // One batched Release fence ensures every `assume_init_read` completes
        // before any slot is marked `s_empty`.
        fence(Ordering::Release);
        let cap = self.cap;
        for i in 0..count {
            let h = seq_add(start, i as u64);
            self.slot(h)
                .stamp
                .store(s_empty(seq_add(h, cap)), Ordering::Relaxed);
        }
        let next = seq_add(start, count as u64);
        *head = next;
        self.publish_head(next);
        count
    }

    pub(super) fn try_recv(&self, head: &mut u64) -> Result<T, error::TryRecvError> {
        let h = *head;
        let slot = self.slot(h);
        let r_stamp = s_ready(h);
        if slot.stamp.load(Ordering::Acquire) == r_stamp {
            return Ok(self.read_ready_slot(head, slot));
        }
        // Distinguish genuinely empty from a mid-write synchronous reservation.
        if (self.tail.0.load(Ordering::Acquire) >> T_SHIFT) == h {
            let closed = {
                let r = self.reader.0.lock();
                r.tx_closed
                    || (self.is_rx_closed() && self.active_permits.load(Ordering::Acquire) == 0)
            };
            if closed && (self.tail.0.load(Ordering::Acquire) >> T_SHIFT) == h {
                return Err(error::TryRecvError::Disconnected);
            }
            if (self.tail.0.load(Ordering::Acquire) >> T_SHIFT) == h {
                return Err(error::TryRecvError::Empty);
            }
        }
        // A writer already claimed ticket `h`; wait briefly, then park.
        for _ in 0..TRY_RECV_SPINS {
            spin_loop();
            if slot.stamp.load(Ordering::Acquire) == r_stamp {
                return Ok(self.read_ready_slot(head, slot));
            }
        }
        // Wake any previously registered async `poll_recv` waker before
        // installing our temporary thread-unpark waker (matches Tokio).
        self.wake_reader();
        park_thread(|cx| {
            if slot.stamp.load(Ordering::Acquire) == r_stamp {
                return Poll::Ready(());
            }
            let _ = ready!(self.poll_park_rx(h, cx));
            Poll::Ready(())
        });
        Ok(self.read_ready_slot(head, slot))
    }

    /// The immediate send was full. Recheck capacity under the waiter lock
    /// when registering, so a dequeue between attempts is not missed.
    ///
    /// # Safety
    /// `node` is this send's initialized, pinned waiter. The caller must
    /// cancel it before its storage is freed.
    #[inline]
    pub(super) unsafe fn poll_send_inner(
        &self,
        node: NonNull<WaitNode>,
        cx: &Context<'_>,
    ) -> Poll<Result<u64, ()>> {
        // SAFETY: `node` is pinned for the lifetime of the future.
        let st = unsafe { (*node.as_ptr()).state.load(Ordering::Acquire) };
        if st == NODE_GRANTED {
            // SAFETY: Already unlinked by `rx`.
            unsafe { (*node.as_ptr()).state.store(NODE_IDLE, Ordering::Relaxed) };
            Poll::Ready(self.claim_granted_send())
        } else if st == NODE_CLOSED {
            // SAFETY: Already unlinked by `close_rx`.
            unsafe { (*node.as_ptr()).state.store(NODE_IDLE, Ordering::Relaxed) };
            Poll::Ready(Err(()))
        } else {
            // SAFETY: Caller guarantees `node` is pinned and cancelled on drop.
            unsafe { self.poll_wait_slow::<false>(node, cx, st) }
        }
    }

    #[inline]
    pub(super) fn poll_reserve_inner(
        &self,
        node: NonNull<WaitNode>,
        cx: &Context<'_>,
    ) -> Poll<Result<(), ()>> {
        // SAFETY: `node` is pinned for the lifetime of the future.
        let st = unsafe { (*node.as_ptr()).state.load(Ordering::Acquire) };
        if st == NODE_IDLE {
            match self.try_reserve() {
                Ok(()) => Poll::Ready(Ok(())),
                Err(error::TrySendError::Closed(())) => Poll::Ready(Err(())),
                Err(error::TrySendError::Full(())) => {
                    // SAFETY: Caller guarantees `node` is pinned and cancelled on drop.
                    unsafe { self.poll_wait_slow::<true>(node, cx, st) }.map_ok(|_| ())
                }
            }
        } else if st == NODE_GRANTED {
            // SAFETY: Already unlinked by `rx`.
            unsafe { (*node.as_ptr()).state.store(NODE_IDLE, Ordering::Relaxed) };
            Poll::Ready(self.claim_granted_permit())
        } else if st == NODE_CLOSED {
            // SAFETY: Already unlinked by `close_rx`.
            unsafe { (*node.as_ptr()).state.store(NODE_IDLE, Ordering::Relaxed) };
            Poll::Ready(Err(()))
        } else {
            // SAFETY: Caller guarantees `node` is pinned and cancelled on drop.
            unsafe { self.poll_wait_slow::<true>(node, cx, st) }.map_ok(|_| ())
        }
    }
}
