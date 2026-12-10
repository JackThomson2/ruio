//! A bounded multi-producer, single-consumer FIFO channel.
//!
//! Three capacity regimes share one public API:
//! - `buffer == 1` uses a single inline slot under one mutex so `cap = 1`
//!   allocates one `Arc` and keeps state on one cache line.
//! - Typical bounded capacities (`2..=2048` and `<= 512 KiB` of ring slots)
//!   use a lock-free Vyukov ring buffer with per-slot sequence/wait stamps,
//!   exponential `spin_loop` backoff on contended tail updates, batched
//!   `Acquire`/`Release` fences in `recv_many`, and pinned intrusive waiter
//!   nodes (zero heap allocation per blocked sender).
//! - Larger sparse bounds (such as `4096`-slot idle client outboxes or huge
//!   test bounds) use a lazily grown `VecDeque` capped at `buffer` so idle
//!   channels do not allocate full ring storage up front.

use std::fmt;
use std::future::{Future, poll_fn};
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::ptr::{NonNull, addr_of};
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use super::error;
use crate::blocking::park_thread;
use crate::coop::poll_proceed;
use crate::notify::Notify;
use crate::sync::atomic::{Ordering, fence};

use self::compact::Compact;
use self::ring::{Ring, Slot, T_SHIFT, s_ready, seq_diff};
use self::waiter::WaitNode;

mod compact;
mod ring;
mod waiter;

/// Largest accepted buffer bound. Mirrors Tokio's headroom while keeping
/// 62-bit sequence arithmetic well clear of wraparound.
const MAX_CAPACITY: usize = usize::MAX >> 3;

/// Upper limits for eager flat Vyukov ring allocation. Larger capacities
/// allocate lazily via [`Compact`] so idle sparse channels stay small.
const FLAT_MAX_CAP: usize = 2048;
const FLAT_MAX_BYTES: usize = 512 * 1024;

enum Inner<T> {
    Ring(Arc<Ring<T>>),
    Compact(Arc<Compact<T>>),
}

impl<T> Inner<T> {
    #[inline]
    fn clone_arc(&self) -> Self {
        match self {
            Self::Ring(r) => Self::Ring(r.clone()),
            Self::Compact(c) => Self::Compact(c.clone()),
        }
    }

    #[inline]
    fn ptr_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Ring(a), Self::Ring(b)) => Arc::ptr_eq(a, b),
            (Self::Compact(a), Self::Compact(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    #[inline]
    fn is_rx_closed(&self) -> bool {
        match self {
            Self::Ring(r) => r.is_rx_closed(),
            Self::Compact(c) => c.is_rx_closed(),
        }
    }

    #[inline]
    fn receiver_closed(&self) -> &Notify {
        match self {
            Self::Ring(r) => &r.receiver_closed,
            Self::Compact(c) => &c.receiver_closed,
        }
    }

    #[inline]
    unsafe fn cancel_waiter(&self, node: NonNull<WaitNode>) {
        match self {
            // SAFETY: Caller forwards valid pinned `node`.
            Self::Ring(r) => unsafe { r.cancel_waiter(node) },
            // SAFETY: Caller forwards valid pinned `node`.
            Self::Compact(c) => unsafe { c.cancel_waiter(node) },
        }
    }
}

/// The sending half of a bounded MPSC channel.
pub struct Sender<T> {
    inner: Inner<T>,
}

/// The receiving half of a bounded MPSC channel.
pub struct Receiver<T> {
    inner: Inner<T>,
    head: u64,
    ended: bool,
}

/// A reserved capacity slot on a bounded MPSC channel.
///
/// Consuming the permit with [`Permit::send`] delivers the message without
/// waiting (even if [`Receiver::close`] was called after reservation); dropping
/// it returns the capacity slot.
pub struct Permit<'a, T> {
    sender: &'a Sender<T>,
}

/// Create a bounded FIFO channel with capacity `buffer`.
///
/// # Panics
/// Panics if `buffer == 0` or exceeds the supported channel bound.
#[track_caller]
pub fn channel<T>(buffer: usize) -> (Sender<T>, Receiver<T>) {
    assert!(buffer > 0, "mpsc bounded channel requires buffer > 0");
    assert!(
        buffer <= MAX_CAPACITY,
        "mpsc bounded channel buffer exceeds maximum capacity ({MAX_CAPACITY})"
    );
    let slot_bytes = buffer.saturating_mul(std::mem::size_of::<Slot<T>>());
    let inner = if (2..=FLAT_MAX_CAP).contains(&buffer) && slot_bytes <= FLAT_MAX_BYTES {
        Inner::Ring(Ring::new(buffer))
    } else {
        Inner::Compact(Compact::new(buffer))
    };
    let rx_inner = inner.clone_arc();
    (
        Sender { inner },
        Receiver {
            inner: rx_inner,
            head: 0,
            ended: false,
        },
    )
}

impl<T> Clone for Sender<T> {
    #[inline]
    fn clone(&self) -> Self {
        match &self.inner {
            Inner::Ring(r) => {
                r.tx_count.0.fetch_add(1, Ordering::Relaxed);
                Self {
                    inner: Inner::Ring(r.clone()),
                }
            }
            Inner::Compact(c) => {
                c.tx_count.fetch_add(1, Ordering::Relaxed);
                Self {
                    inner: Inner::Compact(c.clone()),
                }
            }
        }
    }
}

impl<T> Drop for Sender<T> {
    #[inline]
    fn drop(&mut self) {
        match &self.inner {
            Inner::Ring(r) => {
                if r.tx_count.0.fetch_sub(1, Ordering::Release) == 1 {
                    fence(Ordering::Acquire);
                    r.close_tx();
                }
            }
            Inner::Compact(c) => {
                if c.tx_count.fetch_sub(1, Ordering::Release) == 1 {
                    fence(Ordering::Acquire);
                    c.close_tx();
                }
            }
        }
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender")
            .field("max_capacity", &self.max_capacity())
            .finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver")
            .field("max_capacity", &self.max_capacity())
            .finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for Permit<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Permit").finish_non_exhaustive()
    }
}

struct SendFuture<'a, T, const COOP: bool> {
    sender: &'a Sender<T>,
    value: Option<T>,
    /// Once installed on a full channel the node stays in place through drop.
    node: Option<WaitNode>,
}

impl<T, const COOP: bool> Drop for SendFuture<'_, T, COOP> {
    #[inline]
    fn drop(&mut self) {
        if let Some(node) = &self.node {
            // SAFETY: A linked node stays pinned until cancelled here.
            unsafe { self.sender.inner.cancel_waiter(NonNull::from(node)) };
        }
    }
}

impl<T, const COOP: bool> Future for SendFuture<'_, T, COOP> {
    type Output = Result<(), error::SendError<T>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let budget = if COOP {
            Some(ready!(poll_proceed(cx)))
        } else {
            None
        };
        let result = ready!(self.poll_send(cx));
        if let Some(budget) = budget {
            budget.made_progress();
        }
        Poll::Ready(result)
    }
}

impl<T, const COOP: bool> SendFuture<'_, T, COOP> {
    #[inline]
    fn poll_send(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), error::SendError<T>>> {
        let sender = self.sender;
        // SAFETY: Project the fields separately. Never mutably borrow a node
        // whose address may already have been published.
        let this = unsafe { Pin::into_inner_unchecked(self) as *mut Self };
        // SAFETY: Only the poller accesses the unpinned value.
        let value = unsafe { &mut (*this).value };
        // SAFETY: `this` is live and the node field stays pinned.
        let field = unsafe { &raw mut (*this).node };
        // SAFETY: Only the poller initializes the option. A published node
        // is shared and its mutable fields use interior mutability.
        let node = if let Some(node) = unsafe { &*field }.as_ref() {
            NonNull::from(node)
        } else {
            match sender.try_send(value.take().expect("SendFuture polled after ready")) {
                Ok(()) => return Poll::Ready(Ok(())),
                Err(error::TrySendError::Closed(v)) => {
                    return Poll::Ready(Err(error::SendError(v)));
                }
                Err(error::TrySendError::Full(v)) => *value = Some(v),
            }
            // SAFETY: The option was None, so no node is linked or borrowed.
            let node = unsafe { (&mut *field).insert(WaitNode::new()) };
            NonNull::from(&*node)
        };
        let result = match &sender.inner {
            Inner::Ring(r) => {
                // SAFETY: The initialized node is pinned and cancelled on drop.
                ready!(unsafe { r.poll_send_inner(node, cx) }).map(|seq| {
                    let val = value.take().expect("SendFuture polled after ready");
                    // SAFETY: `poll_send_inner` claimed `seq` exclusively and
                    // synchronized after any prior read of `seq - cap`.
                    unsafe { r.write_slot(seq, val) };
                })
            }
            Inner::Compact(c) => {
                // SAFETY: `node` is pinned and cancelled on drop.
                ready!(unsafe { c.poll_send::<false>(node, value, cx) })
            }
        };
        Poll::Ready(result.map_err(|()| error::SendError(value.take().expect("unsent value"))))
    }
}

struct ReserveFuture<'a, T> {
    sender: &'a Sender<T>,
    node: WaitNode,
}

impl<T> Drop for ReserveFuture<'_, T> {
    #[inline]
    fn drop(&mut self) {
        let node = NonNull::from(&self.node);
        // SAFETY: `self` was pinned whenever `node` was linked into a waitlist.
        unsafe { self.sender.inner.cancel_waiter(node) };
    }
}

impl<'a, T> Future for ReserveFuture<'a, T> {
    type Output = Result<Permit<'a, T>, error::SendError<()>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let budget = ready!(poll_proceed(cx));
        // SAFETY: `self` is `!Unpin` and pinned; project `node` via raw pointer.
        let this = unsafe { Pin::into_inner_unchecked(self) as *mut Self };
        // SAFETY: `this` is valid for the duration of `poll`.
        let sender = unsafe { (*this).sender };
        // SAFETY: `this` is valid for the duration of `poll`.
        let node_ptr = unsafe { addr_of!((*this).node) }.cast_mut();
        // SAFETY: `node_ptr` points to a field of live `this`.
        let node = unsafe { NonNull::new_unchecked(node_ptr) };
        let ready_res = match &sender.inner {
            Inner::Ring(r) => ready!(r.poll_reserve_inner(node, cx)),
            Inner::Compact(c) => {
                let mut none = None;
                // SAFETY: `node` is pinned and cancelled on drop.
                ready!(unsafe { c.poll_send::<true>(node, &mut none, cx) })
            }
        };
        budget.made_progress();
        Poll::Ready(match ready_res {
            Ok(()) => Ok(Permit { sender }),
            Err(()) => Err(error::SendError(())),
        })
    }
}

impl<T> Sender<T> {
    /// Send a value, waiting asynchronously for capacity if the channel is full.
    ///
    /// Cancellation safe: if dropped before completing, the value is not sent.
    #[inline]
    pub fn send(&self, value: T) -> impl Future<Output = Result<(), error::SendError<T>>> {
        crate::future::complete(SendFuture::<T, true> {
            sender: self,
            value: Some(value),
            node: None,
        })
    }

    /// Attempt to send immediately without waiting for capacity.
    #[inline]
    pub fn try_send(&self, message: T) -> Result<(), error::TrySendError<T>> {
        match &self.inner {
            Inner::Ring(r) => r.try_send(message),
            Inner::Compact(c) => c.try_send(message),
        }
    }

    /// Send a value, parking the calling OS thread until capacity is available.
    /// Intended for synchronous producers outside async tasks.
    pub fn blocking_send(&self, value: T) -> Result<(), error::SendError<T>> {
        match self.try_send(value) {
            Ok(()) => Ok(()),
            Err(error::TrySendError::Closed(v)) => Err(error::SendError(v)),
            Err(error::TrySendError::Full(v)) => {
                let mut fut = std::pin::pin!(SendFuture::<T, false> {
                    sender: self,
                    value: Some(v),
                    node: Some(WaitNode::new()),
                });
                park_thread(|cx| fut.as_mut().poll(cx))
            }
        }
    }

    /// Wait asynchronously for a capacity slot, returning a [`Permit`].
    pub async fn reserve(&self) -> Result<Permit<'_, T>, error::SendError<()>> {
        ReserveFuture {
            sender: self,
            node: WaitNode::new(),
        }
        .await
    }

    /// Attempt to reserve a capacity slot immediately without waiting.
    #[inline]
    pub fn try_reserve(&self) -> Result<Permit<'_, T>, error::TrySendError<()>> {
        let res = match &self.inner {
            Inner::Ring(r) => r.try_reserve(),
            Inner::Compact(c) => c.try_reserve(),
        };
        res.map(|()| Permit { sender: self })
    }

    /// Whether the receiver has been closed or dropped.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.inner.is_rx_closed()
    }

    /// Completes when the receiver is closed or dropped (sticky across callers).
    #[inline]
    pub async fn closed(&self) {
        if self.is_closed() {
            return;
        }
        // The flag is set before the broadcast. Snapshot its generation
        // before rechecking the flag so no close in between can be missed.
        let notified = self.inner.receiver_closed().notified();
        if !self.is_closed() {
            notified.await;
        }
    }

    /// Whether two senders address the same channel.
    #[inline]
    pub fn same_channel(&self, other: &Self) -> bool {
        self.inner.ptr_eq(&other.inner)
    }

    /// Currently available buffer capacity (excluding queued items and permits).
    #[inline]
    pub fn capacity(&self) -> usize {
        match &self.inner {
            Inner::Ring(r) => r.capacity_tx(),
            Inner::Compact(c) => c.capacity(),
        }
    }

    /// Fixed maximum capacity passed to [`channel`].
    #[inline]
    pub fn max_capacity(&self) -> usize {
        match &self.inner {
            Inner::Ring(r) => r.cap as usize,
            Inner::Compact(c) => c.cap,
        }
    }
}

impl<T> Permit<'_, T> {
    /// Send `value` using this reserved slot. Never waits and cannot fail.
    #[inline]
    pub fn send(self, value: T) {
        let this = ManuallyDrop::new(self);
        match &this.sender.inner {
            Inner::Ring(r) => r.send_with_permit(value),
            Inner::Compact(c) => c.send_with_permit(value),
        }
    }
}

impl<T> Drop for Permit<'_, T> {
    #[inline]
    fn drop(&mut self) {
        match &self.sender.inner {
            Inner::Ring(r) => r.drop_permit(),
            Inner::Compact(c) => c.drop_permit(),
        }
    }
}

impl<T> Receiver<T> {
    /// Receive the next value, waiting asynchronously until one arrives or the
    /// channel closes with no buffered messages or outstanding permits.
    #[inline]
    pub async fn recv(&mut self) -> Option<T> {
        match &self.inner {
            Inner::Ring(r) => {
                let head = self.head;
                let has_item = poll_fn(|cx| {
                    let budget = ready!(poll_proceed(cx));
                    if r.slot(head).stamp.load(Ordering::Acquire) == s_ready(head) {
                        budget.made_progress();
                        return Poll::Ready(true);
                    }
                    let ready = ready!(r.poll_park_rx(head, cx));
                    budget.made_progress();
                    Poll::Ready(ready)
                })
                .await;
                if has_item {
                    Some(r.read_ready_one(&mut self.head))
                } else {
                    None
                }
            }
            Inner::Compact(c) => {
                poll_fn(|cx| {
                    let budget = ready!(poll_proceed(cx));
                    let item = ready!(c.poll_recv_raw(cx));
                    budget.made_progress();
                    Poll::Ready(item)
                })
                .await
            }
        }
    }

    /// Receive up to `limit` values into `buffer`, returning the count pushed.
    /// Returns `0` immediately when `limit == 0` or once the channel is closed
    /// and drained.
    pub async fn recv_many(&mut self, buffer: &mut Vec<T>, limit: usize) -> usize {
        if limit == 0 {
            return 0;
        }
        match &self.inner {
            Inner::Ring(r) => {
                let head = self.head;
                let has_item = poll_fn(|cx| {
                    let budget = ready!(poll_proceed(cx));
                    if r.slot(head).stamp.load(Ordering::Acquire) == s_ready(head) {
                        budget.made_progress();
                        return Poll::Ready(true);
                    }
                    let ready = ready!(r.poll_park_rx(head, cx));
                    budget.made_progress();
                    Poll::Ready(ready)
                })
                .await;
                if has_item {
                    r.drain_ready_many(&mut self.head, buffer, limit)
                } else {
                    0
                }
            }
            Inner::Compact(c) => {
                poll_fn(|cx| {
                    let budget = ready!(poll_proceed(cx));
                    let count = ready!(c.poll_recv_many_raw(cx, buffer, limit));
                    budget.made_progress();
                    Poll::Ready(count)
                })
                .await
            }
        }
    }

    /// Poll for the next value.
    #[inline]
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let budget = ready!(poll_proceed(cx));
        let item = match &self.inner {
            Inner::Ring(r) => {
                let head = self.head;
                let has_item = if r.slot(head).stamp.load(Ordering::Acquire) == s_ready(head) {
                    true
                } else {
                    ready!(r.poll_park_rx(head, cx))
                };
                has_item.then(|| r.read_ready_one(&mut self.head))
            }
            Inner::Compact(c) => ready!(c.poll_recv_raw(cx)),
        };
        budget.made_progress();
        if item.is_none() {
            self.ended = true;
        }
        Poll::Ready(item)
    }

    /// Poll to receive up to `limit` values into `buffer`.
    pub fn poll_recv_many(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut Vec<T>,
        limit: usize,
    ) -> Poll<usize> {
        if limit == 0 {
            return Poll::Ready(0);
        }
        let budget = ready!(poll_proceed(cx));
        let count = match &self.inner {
            Inner::Ring(r) => {
                let head = self.head;
                let has_item = if r.slot(head).stamp.load(Ordering::Acquire) == s_ready(head) {
                    true
                } else {
                    ready!(r.poll_park_rx(head, cx))
                };
                if has_item {
                    r.drain_ready_many(&mut self.head, buffer, limit)
                } else {
                    0
                }
            }
            Inner::Compact(c) => ready!(c.poll_recv_many_raw(cx, buffer, limit)),
        };
        budget.made_progress();
        if count == 0 {
            self.ended = true;
        }
        Poll::Ready(count)
    }

    /// Attempt to receive immediately without blocking asynchronously.
    /// If a sender has already reserved the next slot and is mid-write, waits
    /// for that write to finish so drain-before-outcome loops never miss items.
    #[inline]
    pub fn try_recv(&mut self) -> Result<T, error::TryRecvError> {
        let res = match &self.inner {
            Inner::Ring(r) => r.try_recv(&mut self.head),
            Inner::Compact(c) => c.try_recv(),
        };
        if matches!(res, Err(error::TryRecvError::Disconnected)) {
            self.ended = true;
        }
        res
    }

    /// Wait on the calling OS thread; intended for synchronous consumers.
    pub fn blocking_recv(&mut self) -> Option<T> {
        match &self.inner {
            Inner::Ring(r) => {
                let head = self.head;
                if r.slot(head).stamp.load(Ordering::Acquire) == s_ready(head) {
                    return Some(r.read_ready_one(&mut self.head));
                }
                let has_item = park_thread(|cx| {
                    if r.slot(head).stamp.load(Ordering::Acquire) == s_ready(head) {
                        return Poll::Ready(true);
                    }
                    r.poll_park_rx(head, cx)
                });
                has_item.then(|| r.read_ready_one(&mut self.head))
            }
            Inner::Compact(c) => park_thread(|cx| c.poll_recv_raw(cx)),
        }
    }

    /// Stop accepting new sends; queued items and active [`Permit`]s still drain
    /// in FIFO order before EOF.
    pub fn close(&mut self) {
        match &self.inner {
            Inner::Ring(r) => {
                r.close_rx(false);
            }
            Inner::Compact(c) => c.close_rx(false),
        }
    }

    /// Whether [`Receiver::close`] was called or all [`Sender`]s were dropped.
    #[inline]
    pub fn is_closed(&self) -> bool {
        match &self.inner {
            Inner::Ring(r) => r.is_closed_for_rx(),
            Inner::Compact(c) => c.is_closed_for_rx(),
        }
    }

    /// Number of committed messages currently waiting in the channel.
    /// Does not include unconsumed [`Permit`] reservations.
    #[inline]
    pub fn len(&self) -> usize {
        match &self.inner {
            Inner::Ring(r) => {
                seq_diff(r.tail.0.load(Ordering::Acquire) >> T_SHIFT, self.head) as usize
            }
            Inner::Compact(c) => c.len(),
        }
    }

    /// Whether the receiver has observed the channel closed with no buffered
    /// items remaining.
    #[inline]
    #[cfg(feature = "futures")]
    pub(crate) fn is_ended(&self) -> bool {
        self.ended
    }

    /// Whether there are no committed messages currently buffered.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Currently available buffer capacity (excluding queued items and permits).
    #[inline]
    pub fn capacity(&self) -> usize {
        match &self.inner {
            Inner::Ring(r) => r.capacity_from_head(self.head),
            Inner::Compact(c) => c.capacity(),
        }
    }

    /// Fixed maximum capacity passed to [`channel`].
    #[inline]
    pub fn max_capacity(&self) -> usize {
        match &self.inner {
            Inner::Ring(r) => r.cap as usize,
            Inner::Compact(c) => c.cap,
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        match &self.inner {
            Inner::Ring(r) => r.drop_rx(self.head),
            Inner::Compact(c) => c.close_rx(true),
        }
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom)))]
mod tests;
