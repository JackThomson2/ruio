//! A single-value asynchronous one-shot channel.
//!
//! Replaces `tokio::sync::oneshot` with a raw pooled allocation driven by a
//! single 9-state `AtomicU8` machine (no `Arc` strong/weak refcounts,
//! `MaybeUninit<T>` instead of `Option<T>`, owned `Waker::wake()` consumption
//! via a 2-cycle transient `LOCKED` state, zero-RMW same-waker re-polls, and
//! an intrusive per-thread raw-memory cache with a bounded batched global depot
//! for cross-thread handoff).

use std::cell::UnsafeCell;
use std::fmt;
use std::future::{Future, poll_fn};
#[cfg(not(all(test, ruio_loom)))]
use std::hint::spin_loop;
use std::marker::PhantomData;
use std::mem::{ManuallyDrop, MaybeUninit};
use std::pin::Pin;
use std::ptr::{NonNull, addr_of_mut};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker, ready};

// Let Loom schedule the thread that owns LOCKED.
#[cfg(all(test, ruio_loom))]
use loom::hint::spin_loop;

use crate::coop::poll_proceed;
use crate::sync::atomic::{AtomicU8, Ordering, fence};

use self::pool::{alloc_slot, dealloc_slot};

#[cfg_attr(all(test, ruio_loom), path = "oneshot/model_pool.rs")]
mod pool;

pub mod error {
    //! One-shot channel error types.

    use std::fmt;

    /// Error returned by [`super::Receiver`] when the [`super::Sender`] is
    /// dropped without sending a value (or after [`super::Receiver::close`]).
    #[derive(Debug, Eq, PartialEq, Clone, Copy)]
    pub struct RecvError(pub(super) ());

    /// Error returned by [`super::Receiver::try_recv`].
    #[derive(Debug, Eq, PartialEq, Clone, Copy)]
    pub enum TryRecvError {
        /// The send half has not yet sent a value.
        Empty,
        /// The send half was dropped without sending, the receiver was closed
        /// before a value arrived, or the value was already received.
        Closed,
    }

    impl fmt::Display for RecvError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("channel closed")
        }
    }

    impl std::error::Error for RecvError {}

    impl fmt::Display for TryRecvError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                Self::Empty => f.write_str("channel empty"),
                Self::Closed => f.write_str("channel closed"),
            }
        }
    }

    impl std::error::Error for TryRecvError {}
}

pub use self::error::{RecvError, TryRecvError};

// Active states (both `Sender` and `Receiver` alive):
const EMPTY: u8 = 0;
const RX_WAIT: u8 = 1;
const TX_WAIT: u8 = 2;
const BOTH_WAIT: u8 = 3;

// Transient 2-cycle lock held strictly while moving `rx_waker` / `tx_waker`
// out via `ptr::read` before publishing a terminal/closed state with a plain
// `Release` store. Never held across `wake()`, `drop()`, or allocation.
const LOCKED: u8 = 4;

// `Receiver::close` ran before any send; `Receiver` is still alive.
const RX_CLOSED: u8 = 5;

// Sender finished (`Sender` will never touch `Inner` again; `Receiver` frees):
const TX_SENT: u8 = 6;
const TX_CLOSED: u8 = 7;

// Receiver finished before send (`Receiver` will never touch `Inner`; `Sender` frees):
const RX_DROPPED: u8 = 8;

struct Inner<T> {
    state: AtomicU8,
    rx_waker: UnsafeCell<MaybeUninit<Waker>>,
    tx_waker: UnsafeCell<MaybeUninit<Waker>>,
    value: UnsafeCell<MaybeUninit<T>>,
}

/// Sends a single value to the associated [`Receiver`].
pub struct Sender<T> {
    ptr: NonNull<Inner<T>>,
    _marker: PhantomData<T>,
}

/// Receives a single value from the associated [`Sender`].
///
/// Implements [`Future`] directly with `Output = Result<T, error::RecvError>`.
/// Awaiting `&mut Receiver<T>` inside `select!` is cancel safe.
pub struct Receiver<T> {
    ptr: Option<NonNull<Inner<T>>>,
    _marker: PhantomData<T>,
}

// SAFETY: `Sender<T>` transfers ownership of a single `T: Send` across threads
// with Release/Acquire synchronization.
unsafe impl<T: Send> Send for Sender<T> {}
// SAFETY: `&Sender<T>` only reads the atomic `state` word of `Inner<T>`.
unsafe impl<T: Send> Sync for Sender<T> {}
impl<T> Unpin for Sender<T> {}

// SAFETY: `Receiver<T>` receives ownership of a single `T: Send` across threads
// with Release/Acquire synchronization.
unsafe impl<T: Send> Send for Receiver<T> {}
// SAFETY: `&Receiver<T>` only inspects `ptr` and reads atomic `state`.
unsafe impl<T: Send> Sync for Receiver<T> {}
impl<T> Unpin for Receiver<T> {}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender")
            .field("closed", &self.is_closed())
            .finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver")
            .field("terminated", &self.is_terminated())
            .finish_non_exhaustive()
    }
}

/// Compare raw `(data, vtable)` words of a previously registered waker against
/// `current` without claiming `LOCKED` or dereferencing task memory.
///
/// # Safety
/// The caller must be the sole writer of `stored` (`Receiver` for `rx_waker`,
/// `Sender` for `tx_waker`), must keep the owning `Inner` alive for the call,
/// and the peer may only `ptr::read` (never overwrite) `stored`.
#[inline(always)]
unsafe fn waker_eq(stored: *const Waker, current: &Waker) -> bool {
    // SAFETY: Caller's side initialized `stored` prior to publishing its wait
    // state; `Waker` consists of `*const ()` and `&'static RawWakerVTable`,
    // both valid to read even if the peer concurrently copied `Waker` out.
    let stored = unsafe { &*stored };
    std::ptr::eq(stored.data(), current.data()) && std::ptr::eq(stored.vtable(), current.vtable())
}

/// Create a new one-shot channel returning `(Sender, Receiver)`.
#[inline]
pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let ptr: NonNull<Inner<T>> = alloc_slot();
    // SAFETY: `ptr` points to allocated storage sized and aligned for `Inner<T>`.
    let state_ptr = unsafe { addr_of_mut!((*ptr.as_ptr()).state) };
    // SAFETY: `ptr` is uniquely owned raw storage from `alloc_slot`; only
    // `state` needs initialization because `rx_waker`, `tx_waker`, and `value`
    // are `MaybeUninit` guarded by `state`.
    unsafe { state_ptr.write(AtomicU8::new(EMPTY)) };
    (
        Sender {
            ptr,
            _marker: PhantomData,
        },
        Receiver {
            ptr: Some(ptr),
            _marker: PhantomData,
        },
    )
}

#[cold]
unsafe fn finish_send_closed<T>(ptr: NonNull<Inner<T>>, value: T) -> Result<(), T> {
    // SAFETY: `Sender` keeps `Inner` alive while transitioning out of `RX_CLOSED`.
    let inner = unsafe { ptr.as_ref() };
    if inner
        .state
        .compare_exchange(RX_CLOSED, TX_CLOSED, Ordering::Release, Ordering::Relaxed)
        .is_err()
    {
        // Only `Receiver` can transition out of `RX_CLOSED`, exclusively to `RX_DROPPED`.
        fence(Ordering::Acquire);
        // SAFETY: `Receiver` already transitioned to `RX_DROPPED`; `Sender` owns dealloc.
        unsafe { dealloc_slot(ptr) };
    }
    Err(value)
}

#[cold]
unsafe fn finish_recv_closed<T>(ptr: NonNull<Inner<T>>) {
    // SAFETY: `Receiver` keeps `Inner` alive while transitioning out of `RX_CLOSED`.
    let inner = unsafe { ptr.as_ref() };
    if inner
        .state
        .compare_exchange(RX_CLOSED, RX_DROPPED, Ordering::Release, Ordering::Relaxed)
        .is_err()
    {
        // Only `Sender` can transition out of `RX_CLOSED`, exclusively to `TX_CLOSED`.
        fence(Ordering::Acquire);
        // SAFETY: `Sender` already transitioned to `TX_CLOSED`; `Receiver` owns dealloc.
        unsafe { dealloc_slot(ptr) };
    }
}

impl<T> Sender<T> {
    /// Attempt to send `value` to the paired [`Receiver`], returning `Err(value)`
    /// if the receiver has already been closed or dropped.
    #[inline]
    pub fn send(self, value: T) -> Result<(), T> {
        let this = ManuallyDrop::new(self);
        let ptr = this.ptr;
        // SAFETY: `Sender` has not yet transitioned `state` to a sender-done state.
        let inner = unsafe { ptr.as_ref() };
        let mut cur = inner.state.load(Ordering::Relaxed);
        if cur == RX_DROPPED {
            fence(Ordering::Acquire);
            // SAFETY: `Receiver` dropped before send; we are the sole owner.
            unsafe { dealloc_slot(ptr) };
            return Err(value);
        }
        if cur == RX_CLOSED {
            // SAFETY: Observed `RX_CLOSED`; finalize sender side without writing `value`.
            return unsafe { finish_send_closed(ptr, value) };
        }
        // SAFETY: `Sender` is consumed once and `TX_SENT` is not set yet, so we
        // have exclusive write access to `inner.value`.
        unsafe { (*inner.value.get()).write(value) };
        loop {
            match cur {
                EMPTY => {
                    match inner.state.compare_exchange_weak(
                        EMPTY,
                        TX_SENT,
                        Ordering::Release,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => return Ok(()),
                        Err(actual) => cur = actual,
                    }
                }
                RX_WAIT => {
                    match inner.state.compare_exchange_weak(
                        RX_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `RX_WAIT`; we own `rx_waker`.
                            let rw = unsafe { inner.rx_waker.get().cast::<Waker>().read() };
                            inner.state.store(TX_SENT, Ordering::Release);
                            rw.wake();
                            return Ok(());
                        }
                        Err(actual) => cur = actual,
                    }
                }
                TX_WAIT => {
                    match inner.state.compare_exchange_weak(
                        TX_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `TX_WAIT`; we own `tx_waker`.
                            let tw = unsafe { inner.tx_waker.get().cast::<Waker>().read() };
                            inner.state.store(TX_SENT, Ordering::Release);
                            drop(tw);
                            return Ok(());
                        }
                        Err(actual) => cur = actual,
                    }
                }
                BOTH_WAIT => {
                    match inner.state.compare_exchange_weak(
                        BOTH_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `BOTH_WAIT`; we own `rx_waker`.
                            let rw = unsafe { inner.rx_waker.get().cast::<Waker>().read() };
                            // SAFETY: `LOCKED` acquired `BOTH_WAIT`; we own `tx_waker`.
                            let tw = unsafe { inner.tx_waker.get().cast::<Waker>().read() };
                            inner.state.store(TX_SENT, Ordering::Release);
                            rw.wake();
                            drop(tw);
                            return Ok(());
                        }
                        Err(actual) => cur = actual,
                    }
                }
                LOCKED => {
                    spin_loop();
                    cur = inner.state.load(Ordering::Relaxed);
                }
                RX_CLOSED => {
                    // SAFETY: `RX_CLOSED` prevents `Receiver` from reading `value`.
                    let val = unsafe { inner.value.get().cast::<T>().read() };
                    // SAFETY: Finalize sender transition from `RX_CLOSED`.
                    return unsafe { finish_send_closed(ptr, val) };
                }
                RX_DROPPED => {
                    fence(Ordering::Acquire);
                    // SAFETY: `Receiver` dropped before `TX_SENT`; we own `value`.
                    let val = unsafe { inner.value.get().cast::<T>().read() };
                    // SAFETY: `Receiver` already dropped; `Sender` owns slot deallocation.
                    unsafe { dealloc_slot(ptr) };
                    return Err(val);
                }
                _ => unreachable!("invalid oneshot state during send"),
            }
        }
    }

    /// Wait asynchronously until the paired [`Receiver`] closes or drops.
    #[inline]
    pub fn closed(&mut self) -> impl Future<Output = ()> {
        poll_fn(move |cx| self.poll_closed(cx))
    }

    /// Return `true` if the paired [`Receiver`] has closed or dropped.
    #[inline]
    pub fn is_closed(&self) -> bool {
        // SAFETY: `Sender` is alive, so `Inner` cannot be deallocated.
        let inner = unsafe { self.ptr.as_ref() };
        let mut s = inner.state.load(Ordering::Acquire);
        while s == LOCKED {
            spin_loop();
            s = inner.state.load(Ordering::Acquire);
        }
        s == RX_CLOSED || s == RX_DROPPED
    }

    /// Poll whether the paired [`Receiver`] has closed or dropped, registering
    /// the current task's waker if still open.
    #[inline]
    pub fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: `Sender` is alive, so `Inner` cannot be deallocated.
        let inner = unsafe { self.ptr.as_ref() };
        let cur = inner.state.load(Ordering::Relaxed);
        if (cur == TX_WAIT || cur == BOTH_WAIT)
            // SAFETY: `Sender` is the sole writer of `tx_waker` and keeps `Inner` alive.
            && unsafe { waker_eq(inner.tx_waker.get().cast(), cx.waker()) }
        {
            return Poll::Pending;
        }
        if cur == RX_CLOSED || cur == RX_DROPPED {
            let coop = ready!(poll_proceed(cx));
            fence(Ordering::Acquire);
            coop.made_progress();
            return Poll::Ready(());
        }
        self.poll_closed_slow(cur, cx)
    }

    #[inline(never)]
    fn poll_closed_slow(&mut self, mut cur: u8, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: `Sender` is alive, so `Inner` cannot be deallocated.
        let inner = unsafe { self.ptr.as_ref() };
        loop {
            match cur {
                RX_CLOSED | RX_DROPPED => {
                    let coop = ready!(poll_proceed(cx));
                    fence(Ordering::Acquire);
                    coop.made_progress();
                    return Poll::Ready(());
                }
                TX_WAIT | BOTH_WAIT => {
                    // SAFETY: `Sender` is the sole writer of `tx_waker` and keeps `Inner` alive.
                    if unsafe { waker_eq(inner.tx_waker.get().cast(), cx.waker()) } {
                        return Poll::Pending;
                    }
                    let next = if cur == TX_WAIT { EMPTY } else { RX_WAIT };
                    match inner.state.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // Read `old` before cloning `fresh` so a panic in
                            // `Waker::clone` still drops `old` with `TX_WAIT` cleared.
                            // SAFETY: Clearing `TX_WAIT` returned exclusive ownership.
                            let old = unsafe { inner.tx_waker.get().cast::<Waker>().read() };
                            let fresh = cx.waker().clone();
                            // SAFETY: `TX_WAIT` is clear and `&mut self` prevents races.
                            unsafe { (*inner.tx_waker.get()).write(fresh) };
                            drop(old);
                            cur = next;
                            break;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                EMPTY | RX_WAIT => {
                    let fresh = cx.waker().clone();
                    // SAFETY: `TX_WAIT` is clear and `&mut self` prevents races.
                    unsafe { (*inner.tx_waker.get()).write(fresh) };
                    break;
                }
                LOCKED => {
                    spin_loop();
                    cur = inner.state.load(Ordering::Relaxed);
                }
                _ => unreachable!("invalid oneshot state during poll_closed"),
            }
        }
        loop {
            match cur {
                EMPTY | RX_WAIT => {
                    let next = if cur == EMPTY { TX_WAIT } else { BOTH_WAIT };
                    match inner.state.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::Release,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => return Poll::Pending,
                        Err(actual) => cur = actual,
                    }
                }
                RX_CLOSED | RX_DROPPED => {
                    // SAFETY: We wrote `tx_waker` above and never published `TX_WAIT`.
                    unsafe { inner.tx_waker.get().cast::<Waker>().drop_in_place() };
                    let coop = ready!(poll_proceed(cx));
                    fence(Ordering::Acquire);
                    coop.made_progress();
                    return Poll::Ready(());
                }
                LOCKED => {
                    spin_loop();
                    cur = inner.state.load(Ordering::Relaxed);
                }
                _ => unreachable!("invalid oneshot state publishing tx_waker"),
            }
        }
    }
}

impl<T> Drop for Sender<T> {
    #[inline]
    fn drop(&mut self) {
        let ptr = self.ptr;
        // SAFETY: `send()` wraps `self` in `ManuallyDrop`, so `drop()` runs
        // only when `Sender` has not yet published a terminal sender state.
        let inner = unsafe { ptr.as_ref() };
        let mut cur = inner.state.load(Ordering::Relaxed);
        loop {
            match cur {
                RX_DROPPED => {
                    fence(Ordering::Acquire);
                    // SAFETY: `Receiver` already dropped; we are the sole owner.
                    unsafe { dealloc_slot(ptr) };
                    return;
                }
                EMPTY | RX_CLOSED => {
                    match inner.state.compare_exchange_weak(
                        cur,
                        TX_CLOSED,
                        Ordering::Release,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => return,
                        Err(actual) => cur = actual,
                    }
                }
                RX_WAIT => {
                    match inner.state.compare_exchange_weak(
                        RX_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `RX_WAIT`; we own `rx_waker`.
                            let rw = unsafe { inner.rx_waker.get().cast::<Waker>().read() };
                            inner.state.store(TX_CLOSED, Ordering::Release);
                            rw.wake();
                            return;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                TX_WAIT => {
                    match inner.state.compare_exchange_weak(
                        TX_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `TX_WAIT`; we own `tx_waker`.
                            let tw = unsafe { inner.tx_waker.get().cast::<Waker>().read() };
                            inner.state.store(TX_CLOSED, Ordering::Release);
                            drop(tw);
                            return;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                BOTH_WAIT => {
                    match inner.state.compare_exchange_weak(
                        BOTH_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `BOTH_WAIT`; we own `rx_waker`.
                            let rw = unsafe { inner.rx_waker.get().cast::<Waker>().read() };
                            // SAFETY: `LOCKED` acquired `BOTH_WAIT`; we own `tx_waker`.
                            let tw = unsafe { inner.tx_waker.get().cast::<Waker>().read() };
                            inner.state.store(TX_CLOSED, Ordering::Release);
                            rw.wake();
                            drop(tw);
                            return;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                LOCKED => {
                    spin_loop();
                    cur = inner.state.load(Ordering::Relaxed);
                }
                _ => unreachable!("invalid oneshot state during sender drop"),
            }
        }
    }
}

impl<T> Receiver<T> {
    /// Prevent the paired [`Sender`] from sending a value. Any value sent
    /// before `close()` completed remains readable via [`Self::try_recv`] or
    /// awaiting this receiver.
    pub fn close(&mut self) {
        let Some(ptr) = self.ptr else {
            return;
        };
        // SAFETY: `Receiver` is alive with `self.ptr == Some(ptr)`.
        let inner = unsafe { ptr.as_ref() };
        let mut cur = inner.state.load(Ordering::Relaxed);
        loop {
            match cur {
                TX_SENT | TX_CLOSED | RX_CLOSED => {
                    fence(Ordering::Acquire);
                    return;
                }
                EMPTY => {
                    match inner.state.compare_exchange_weak(
                        EMPTY,
                        RX_CLOSED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => return,
                        Err(actual) => cur = actual,
                    }
                }
                RX_WAIT => {
                    match inner.state.compare_exchange_weak(
                        RX_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `RX_WAIT`; we own `rx_waker`.
                            let rw = unsafe { inner.rx_waker.get().cast::<Waker>().read() };
                            inner.state.store(RX_CLOSED, Ordering::Release);
                            drop(rw);
                            return;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                TX_WAIT => {
                    match inner.state.compare_exchange_weak(
                        TX_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `TX_WAIT`; we own `tx_waker`.
                            let tw = unsafe { inner.tx_waker.get().cast::<Waker>().read() };
                            inner.state.store(RX_CLOSED, Ordering::Release);
                            tw.wake();
                            return;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                BOTH_WAIT => {
                    match inner.state.compare_exchange_weak(
                        BOTH_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `BOTH_WAIT`; we own `rx_waker`.
                            let rw = unsafe { inner.rx_waker.get().cast::<Waker>().read() };
                            // SAFETY: `LOCKED` acquired `BOTH_WAIT`; we own `tx_waker`.
                            let tw = unsafe { inner.tx_waker.get().cast::<Waker>().read() };
                            inner.state.store(RX_CLOSED, Ordering::Release);
                            tw.wake();
                            drop(rw);
                            return;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                LOCKED => {
                    spin_loop();
                    cur = inner.state.load(Ordering::Relaxed);
                }
                _ => unreachable!("invalid oneshot state during receiver close"),
            }
        }
    }

    /// Return `true` if this receiver has already yielded a value or error.
    #[inline]
    pub fn is_terminated(&self) -> bool {
        self.ptr.is_none()
    }

    /// Return `true` if no value is currently buffered for reading.
    #[inline]
    pub fn is_empty(&self) -> bool {
        let Some(ptr) = self.ptr else {
            return true;
        };
        // SAFETY: `Receiver` is alive with `self.ptr == Some(ptr)`.
        let inner = unsafe { ptr.as_ref() };
        let mut s = inner.state.load(Ordering::Acquire);
        while s == LOCKED {
            spin_loop();
            s = inner.state.load(Ordering::Acquire);
        }
        s != TX_SENT
    }

    /// Attempt to receive the value immediately without registering a waker.
    #[inline]
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let Some(ptr) = self.ptr else {
            return Err(TryRecvError::Closed);
        };
        // SAFETY: `Receiver` is alive with `self.ptr == Some(ptr)`.
        let inner = unsafe { ptr.as_ref() };
        let s = inner.state.load(Ordering::Relaxed);
        if s == TX_SENT {
            fence(Ordering::Acquire);
            // SAFETY: `TX_SENT` published `value` and transferred ownership of `Inner`.
            let val = unsafe { inner.value.get().cast::<T>().read() };
            self.ptr = None;
            // SAFETY: `TX_SENT` transferred sole ownership of `Inner` and `value` was read out.
            unsafe { dealloc_slot(ptr) };
            return Ok(val);
        }
        if s == TX_CLOSED {
            fence(Ordering::Acquire);
            self.ptr = None;
            // SAFETY: `TX_CLOSED` transferred sole ownership of `Inner`.
            unsafe { dealloc_slot(ptr) };
            return Err(TryRecvError::Closed);
        }
        if s <= BOTH_WAIT {
            return Err(TryRecvError::Empty);
        }
        self.try_recv_slow(ptr, s)
    }

    #[cold]
    fn try_recv_slow(&mut self, ptr: NonNull<Inner<T>>, mut s: u8) -> Result<T, TryRecvError> {
        // SAFETY: `Receiver` is alive with `self.ptr == Some(ptr)`.
        let inner = unsafe { ptr.as_ref() };
        while s == LOCKED {
            spin_loop();
            s = inner.state.load(Ordering::Relaxed);
        }
        match s {
            TX_SENT => {
                fence(Ordering::Acquire);
                // SAFETY: `TX_SENT` published `value` and transferred ownership of `Inner`.
                let val = unsafe { inner.value.get().cast::<T>().read() };
                self.ptr = None;
                // SAFETY: `TX_SENT` transferred sole ownership of `Inner` and `value` was read out.
                unsafe { dealloc_slot(ptr) };
                Ok(val)
            }
            TX_CLOSED => {
                fence(Ordering::Acquire);
                self.ptr = None;
                // SAFETY: `TX_CLOSED` transferred sole ownership of `Inner`.
                unsafe { dealloc_slot(ptr) };
                Err(TryRecvError::Closed)
            }
            RX_CLOSED => {
                self.ptr = None;
                // SAFETY: Transitioning out of `RX_CLOSED` on receiver termination.
                unsafe { finish_recv_closed(ptr) };
                Err(TryRecvError::Closed)
            }
            _ => Err(TryRecvError::Empty),
        }
    }

    /// Block the calling OS thread until a value arrives or the sender drops.
    /// Intended for synchronous consumers outside async tasks.
    pub fn blocking_recv(mut self) -> Result<T, RecvError> {
        match self.try_recv() {
            Ok(val) => return Ok(val),
            Err(TryRecvError::Closed) => return Err(RecvError(())),
            Err(TryRecvError::Empty) => {}
        }
        let waker = thread_unpark_waker();
        let mut cx = Context::from_waker(&waker);
        loop {
            if let Poll::Ready(res) = self.poll_inner::<false>(&mut cx) {
                return res;
            }
            std::thread::park();
        }
    }

    #[inline]
    fn poll_inner<const COOP: bool>(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, RecvError>> {
        let ptr = self.ptr.expect("called after complete");
        // SAFETY: `Receiver` is alive with `self.ptr == Some(ptr)`.
        let inner = unsafe { ptr.as_ref() };
        let cur = inner.state.load(Ordering::Relaxed);
        if cur == TX_SENT {
            let coop = if COOP {
                Some(ready!(poll_proceed(cx)))
            } else {
                None
            };
            fence(Ordering::Acquire);
            // SAFETY: `TX_SENT` published `value` and transferred ownership of `Inner`.
            let val = unsafe { inner.value.get().cast::<T>().read() };
            self.ptr = None;
            // SAFETY: `TX_SENT` transferred sole ownership of `Inner` and `value` was read out.
            unsafe { dealloc_slot(ptr) };
            if let Some(c) = coop {
                c.made_progress();
            }
            return Poll::Ready(Ok(val));
        }
        if (cur == RX_WAIT || cur == BOTH_WAIT)
            // SAFETY: `Receiver` is the sole writer of `rx_waker` and keeps `Inner` alive.
            && unsafe { waker_eq(inner.rx_waker.get().cast(), cx.waker()) }
        {
            return Poll::Pending;
        }
        self.poll_slow::<COOP>(ptr, cur, cx)
    }

    #[inline]
    fn poll_slow<const COOP: bool>(
        &mut self,
        ptr: NonNull<Inner<T>>,
        mut cur: u8,
        cx: &mut Context<'_>,
    ) -> Poll<Result<T, RecvError>> {
        // SAFETY: `Receiver` is alive with `self.ptr == Some(ptr)`.
        let inner = unsafe { ptr.as_ref() };
        loop {
            match cur {
                TX_SENT => {
                    let coop = if COOP {
                        Some(ready!(poll_proceed(cx)))
                    } else {
                        None
                    };
                    fence(Ordering::Acquire);
                    // SAFETY: `TX_SENT` published `value` and transferred ownership of `Inner`.
                    let val = unsafe { inner.value.get().cast::<T>().read() };
                    self.ptr = None;
                    // SAFETY: `TX_SENT` transferred sole ownership of `Inner` and `value` was read out.
                    unsafe { dealloc_slot(ptr) };
                    if let Some(c) = coop {
                        c.made_progress();
                    }
                    return Poll::Ready(Ok(val));
                }
                TX_CLOSED => {
                    let coop = if COOP {
                        Some(ready!(poll_proceed(cx)))
                    } else {
                        None
                    };
                    fence(Ordering::Acquire);
                    self.ptr = None;
                    // SAFETY: `TX_CLOSED` transferred sole ownership of `Inner`.
                    unsafe { dealloc_slot(ptr) };
                    if let Some(c) = coop {
                        c.made_progress();
                    }
                    return Poll::Ready(Err(RecvError(())));
                }
                RX_CLOSED => {
                    let coop = if COOP {
                        Some(ready!(poll_proceed(cx)))
                    } else {
                        None
                    };
                    self.ptr = None;
                    // SAFETY: Transitioning out of `RX_CLOSED` on receiver termination.
                    unsafe { finish_recv_closed(ptr) };
                    if let Some(c) = coop {
                        c.made_progress();
                    }
                    return Poll::Ready(Err(RecvError(())));
                }
                RX_WAIT | BOTH_WAIT => {
                    // SAFETY: `Receiver` is the sole writer of `rx_waker` and keeps `Inner` alive.
                    if unsafe { waker_eq(inner.rx_waker.get().cast(), cx.waker()) } {
                        return Poll::Pending;
                    }
                    let next = if cur == RX_WAIT { EMPTY } else { TX_WAIT };
                    match inner.state.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // Read `old` before cloning `fresh` so a panic in
                            // `Waker::clone` still drops `old` with `RX_WAIT` cleared.
                            // SAFETY: Clearing `RX_WAIT` returned exclusive ownership.
                            let old = unsafe { inner.rx_waker.get().cast::<Waker>().read() };
                            let fresh = cx.waker().clone();
                            // SAFETY: `RX_WAIT` is clear and `&mut self` prevents races.
                            unsafe { (*inner.rx_waker.get()).write(fresh) };
                            drop(old);
                            cur = next;
                            break;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                EMPTY | TX_WAIT => {
                    let fresh = cx.waker().clone();
                    // SAFETY: `RX_WAIT` is clear and `&mut self` prevents races.
                    unsafe { (*inner.rx_waker.get()).write(fresh) };
                    break;
                }
                LOCKED => {
                    spin_loop();
                    cur = inner.state.load(Ordering::Relaxed);
                }
                _ => unreachable!("invalid oneshot state during poll"),
            }
        }
        loop {
            match cur {
                EMPTY | TX_WAIT => {
                    let next = if cur == EMPTY { RX_WAIT } else { BOTH_WAIT };
                    match inner.state.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::Release,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => return Poll::Pending,
                        Err(actual) => cur = actual,
                    }
                }
                TX_SENT => {
                    // Drop the unpublished waker before checking `poll_proceed`,
                    // leaving `state == TX_SENT` and `value` intact if we yield.
                    // SAFETY: We wrote `rx_waker` above and never published `RX_WAIT`.
                    let w = unsafe { inner.rx_waker.get().cast::<Waker>().read() };
                    drop(w);
                    let coop = if COOP {
                        Some(ready!(poll_proceed(cx)))
                    } else {
                        None
                    };
                    fence(Ordering::Acquire);
                    // SAFETY: `TX_SENT` published `value` and transferred ownership of `Inner`.
                    let val = unsafe { inner.value.get().cast::<T>().read() };
                    self.ptr = None;
                    // SAFETY: `TX_SENT` transferred sole ownership of `Inner` and `value` was read out.
                    unsafe { dealloc_slot(ptr) };
                    if let Some(c) = coop {
                        c.made_progress();
                    }
                    return Poll::Ready(Ok(val));
                }
                TX_CLOSED => {
                    // SAFETY: We wrote `rx_waker` above and never published `RX_WAIT`.
                    let w = unsafe { inner.rx_waker.get().cast::<Waker>().read() };
                    drop(w);
                    let coop = if COOP {
                        Some(ready!(poll_proceed(cx)))
                    } else {
                        None
                    };
                    fence(Ordering::Acquire);
                    self.ptr = None;
                    // SAFETY: `TX_CLOSED` transferred sole ownership of `Inner`.
                    unsafe { dealloc_slot(ptr) };
                    if let Some(c) = coop {
                        c.made_progress();
                    }
                    return Poll::Ready(Err(RecvError(())));
                }
                LOCKED => {
                    spin_loop();
                    cur = inner.state.load(Ordering::Relaxed);
                }
                _ => unreachable!("invalid oneshot state publishing rx_waker"),
            }
        }
    }
}

impl<T> Future for Receiver<T> {
    type Output = Result<T, RecvError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().poll_inner::<true>(cx)
    }
}

impl<T> Drop for Receiver<T> {
    #[inline]
    fn drop(&mut self) {
        let Some(ptr) = self.ptr.take() else {
            return;
        };
        // SAFETY: `self.ptr` was `Some(ptr)`, so `Receiver` has not yet finished.
        let inner = unsafe { ptr.as_ref() };
        let mut cur = inner.state.load(Ordering::Relaxed);
        loop {
            match cur {
                TX_SENT => {
                    fence(Ordering::Acquire);
                    // SAFETY: `TX_SENT` published `value` and transferred ownership of `Inner`.
                    let val = unsafe { inner.value.get().cast::<T>().read() };
                    // SAFETY: `TX_SENT` transferred sole ownership of `Inner` and `value` was read out.
                    unsafe { dealloc_slot(ptr) };
                    drop(val);
                    return;
                }
                TX_CLOSED => {
                    fence(Ordering::Acquire);
                    // SAFETY: `TX_CLOSED` transferred sole ownership of `Inner`.
                    unsafe { dealloc_slot(ptr) };
                    return;
                }
                EMPTY | RX_CLOSED => {
                    match inner.state.compare_exchange_weak(
                        cur,
                        RX_DROPPED,
                        Ordering::Release,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => return,
                        Err(actual) => cur = actual,
                    }
                }
                RX_WAIT => {
                    match inner.state.compare_exchange_weak(
                        RX_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `RX_WAIT`; we own `rx_waker`.
                            let rw = unsafe { inner.rx_waker.get().cast::<Waker>().read() };
                            inner.state.store(RX_DROPPED, Ordering::Release);
                            drop(rw);
                            return;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                TX_WAIT => {
                    match inner.state.compare_exchange_weak(
                        TX_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `TX_WAIT`; we own `tx_waker`.
                            let tw = unsafe { inner.tx_waker.get().cast::<Waker>().read() };
                            inner.state.store(RX_DROPPED, Ordering::Release);
                            tw.wake();
                            return;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                BOTH_WAIT => {
                    match inner.state.compare_exchange_weak(
                        BOTH_WAIT,
                        LOCKED,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            // SAFETY: `LOCKED` acquired `BOTH_WAIT`; we own `rx_waker`.
                            let rw = unsafe { inner.rx_waker.get().cast::<Waker>().read() };
                            // SAFETY: `LOCKED` acquired `BOTH_WAIT`; we own `tx_waker`.
                            let tw = unsafe { inner.tx_waker.get().cast::<Waker>().read() };
                            inner.state.store(RX_DROPPED, Ordering::Release);
                            tw.wake();
                            drop(rw);
                            return;
                        }
                        Err(actual) => cur = actual,
                    }
                }
                LOCKED => {
                    spin_loop();
                    cur = inner.state.load(Ordering::Relaxed);
                }
                _ => unreachable!("invalid oneshot state during receiver drop"),
            }
        }
    }
}

fn thread_unpark_waker() -> Waker {
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }
    thread_local! {
        static WAKER: Waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    }
    WAKER
        .try_with(Clone::clone)
        .unwrap_or_else(|_| Waker::from(Arc::new(Unpark(std::thread::current()))))
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom)))]
mod tests;
