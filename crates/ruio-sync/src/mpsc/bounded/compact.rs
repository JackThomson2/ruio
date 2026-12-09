//! Compact single-mutex bounded backend for `cap == 1` inline slots and large
//! sparse bounds backed by a lazily grown `VecDeque`.

use std::collections::VecDeque;
use std::ptr::NonNull;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use super::super::error;
use crate::notify::Notify;
use crate::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use crate::sync::lock::WaitMutex as Mutex;

use super::super::wake;
use super::waiter::{
    NODE_CLOSED, NODE_GRANTED, NODE_IDLE, NODE_WAITING, WaitList, WaitNode, WakeBatch,
};

const TX_FULL: u8 = 1;
const TX_CLOSED: u8 = 4;

enum Buf<T> {
    One(Option<T>),
    Many(VecDeque<T>),
}

impl<T> Buf<T> {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::One(slot) => usize::from(slot.is_some()),
            Self::Many(q) => q.len(),
        }
    }

    #[inline]
    fn push(&mut self, value: T) {
        match self {
            Self::One(slot) => {
                debug_assert!(slot.is_none());
                *slot = Some(value);
            }
            Self::Many(q) => q.push_back(value),
        }
    }

    #[inline]
    fn pop(&mut self) -> Option<T> {
        match self {
            Self::One(slot) => slot.take(),
            Self::Many(q) => q.pop_front(),
        }
    }

    #[inline]
    fn drain_into(&mut self, out: &mut Vec<T>, limit: usize) -> usize {
        match self {
            Self::One(slot) => {
                if let Some(value) = slot.take() {
                    out.push(value);
                    1
                } else {
                    0
                }
            }
            Self::Many(q) => {
                let n = q.len().min(limit);
                out.extend(q.drain(..n));
                n
            }
        }
    }

    fn take_all(&mut self) -> Self {
        match self {
            Self::One(slot) => Self::One(slot.take()),
            Self::Many(q) => Self::Many(std::mem::take(q)),
        }
    }
}

struct CompactState<T> {
    buf: Buf<T>,
    reader: Option<Waker>,
    waiters: WaitList,
    tx_closed: bool,
}

impl<T> CompactState<T> {
    #[inline]
    fn used(&self) -> usize {
        self.buf.len() + self.waiters.reserved()
    }

    #[inline]
    fn is_eof(&self) -> bool {
        self.buf.len() == 0
            && (self.tx_closed || (self.waiters.rx_closed && self.waiters.active_permits == 0))
    }
}

pub(super) struct Compact<T> {
    pub(super) cap: usize,
    // Strictly updated under `state.lock()` (100% linearizable fast-reject).
    hint: AtomicU8,
    pub(super) tx_count: AtomicUsize,
    state: Mutex<CompactState<T>>,
    pub(super) receiver_closed: Notify,
}

impl<T> Compact<T> {
    pub(super) fn new(cap: usize) -> Arc<Self> {
        let buf = if cap == 1 {
            Buf::One(None)
        } else {
            Buf::Many(VecDeque::new())
        };
        Arc::new(Self {
            cap,
            hint: AtomicU8::new(0),
            tx_count: AtomicUsize::new(1),
            state: Mutex::new(CompactState {
                buf,
                reader: None,
                waiters: WaitList::new(),
                tx_closed: false,
            }),
            receiver_closed: Notify::new(),
        })
    }

    #[inline]
    fn refresh_hint(&self, s: &CompactState<T>) {
        let val = if s.waiters.rx_closed {
            TX_CLOSED
        } else if s.waiters.len > 0 || s.used() >= self.cap {
            TX_FULL
        } else {
            0
        };
        self.hint.store(val, Ordering::Release);
    }

    #[inline]
    pub(super) fn is_rx_closed(&self) -> bool {
        self.hint.load(Ordering::Acquire) == TX_CLOSED
    }

    #[inline]
    pub(super) fn is_closed_for_rx(&self) -> bool {
        self.is_rx_closed() || self.tx_count.load(Ordering::Acquire) == 0
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.state.lock().buf.len()
    }

    #[inline]
    pub(super) fn capacity(&self) -> usize {
        let s = self.state.lock();
        self.cap.saturating_sub(s.used())
    }

    pub(super) fn close_tx(&self) {
        let reader = {
            let mut s = self.state.lock();
            s.tx_closed = true;
            s.reader.take()
        };
        wake(reader);
    }

    #[inline]
    pub(super) fn try_send(&self, value: T) -> Result<(), error::TrySendError<T>> {
        let h = self.hint.load(Ordering::Acquire);
        if h == TX_CLOSED {
            return Err(error::TrySendError::Closed(value));
        }
        if h == TX_FULL {
            return Err(error::TrySendError::Full(value));
        }
        let mut s = self.state.lock();
        if s.waiters.rx_closed {
            return Err(error::TrySendError::Closed(value));
        }
        if s.waiters.len > 0 || s.used() >= self.cap {
            return Err(error::TrySendError::Full(value));
        }
        s.buf.push(value);
        if s.used() >= self.cap {
            self.hint.store(TX_FULL, Ordering::Release);
        }
        let reader = s.reader.take();
        drop(s);
        wake(reader);
        Ok(())
    }

    pub(super) fn try_reserve(&self) -> Result<(), error::TrySendError<()>> {
        let h = self.hint.load(Ordering::Acquire);
        if h == TX_CLOSED {
            return Err(error::TrySendError::Closed(()));
        }
        if h == TX_FULL {
            return Err(error::TrySendError::Full(()));
        }
        let mut s = self.state.lock();
        if s.waiters.rx_closed {
            return Err(error::TrySendError::Closed(()));
        }
        if s.waiters.len > 0 || s.used() >= self.cap {
            return Err(error::TrySendError::Full(()));
        }
        s.waiters.active_permits += 1;
        if s.used() >= self.cap {
            self.hint.store(TX_FULL, Ordering::Release);
        }
        Ok(())
    }

    pub(super) fn send_with_permit(&self, value: T) {
        let mut abandoned = None;
        let reader = {
            let mut s = self.state.lock();
            s.waiters.active_permits -= 1;
            if s.waiters.rx_dropped {
                abandoned = Some(value);
                None
            } else {
                s.buf.push(value);
                self.refresh_hint(&s);
                s.reader.take()
            }
        };
        drop(abandoned);
        wake(reader);
    }

    pub(super) fn drop_permit(&self) {
        let (sender_wake, reader_wake) = {
            let mut s = self.state.lock();
            s.waiters.active_permits -= 1;
            if !s.waiters.rx_closed
                // SAFETY: We hold `self.state`.
                && let Some(sw) = unsafe { s.waiters.pop_grant() }
            {
                s.waiters.granted += 1;
                (Some(sw), None)
            } else {
                self.refresh_hint(&s);
                let rw = if s.waiters.rx_closed
                    && !s.waiters.rx_dropped
                    && s.waiters.active_permits == 0
                {
                    s.reader.take()
                } else {
                    None
                };
                (None, rw)
            }
        };
        wake(sender_wake);
        wake(reader_wake);
    }

    /// Poll a `send` or `reserve` operation against `Compact`.
    ///
    /// # Safety
    /// `node` points to a pinned `WaitNode` that cancels before being dropped.
    pub(super) unsafe fn poll_send<const FOR_PERMIT: bool>(
        &self,
        node: NonNull<WaitNode>,
        value: &mut Option<T>,
        cx: &Context<'_>,
    ) -> Poll<Result<(), ()>> {
        // SAFETY: `node` is pinned for this poll.
        let initial = unsafe { (*node.as_ptr()).state.load(Ordering::Acquire) };
        if initial == NODE_CLOSED {
            // SAFETY: Already unlinked by `close_rx`.
            unsafe { (*node.as_ptr()).state.store(NODE_IDLE, Ordering::Relaxed) };
            return Poll::Ready(Err(()));
        }
        // Prepare a waker before locking when `hint == TX_FULL` so blocking
        // sends never lock twice, and ready sends never clone a waker.
        let mut owned = (initial == NODE_IDLE && self.hint.load(Ordering::Relaxed) == TX_FULL)
            .then(|| cx.waker().clone());
        loop {
            let mut s = self.state.lock();
            // SAFETY: We hold `self.state`.
            match unsafe { (*node.as_ptr()).state.load(Ordering::Relaxed) } {
                NODE_GRANTED => {
                    // SAFETY: Already unlinked by `rx`.
                    unsafe { (*node.as_ptr()).state.store(NODE_IDLE, Ordering::Relaxed) };
                    s.waiters.granted -= 1;
                    if s.waiters.rx_closed {
                        drop(s);
                        drop(owned);
                        return Poll::Ready(Err(()));
                    }
                    let reader = if FOR_PERMIT {
                        s.waiters.active_permits += 1;
                        None
                    } else {
                        s.buf
                            .push(value.take().expect("value missing on ready send"));
                        s.reader.take()
                    };
                    self.refresh_hint(&s);
                    drop(s);
                    drop(owned);
                    wake(reader);
                    return Poll::Ready(Ok(()));
                }
                NODE_CLOSED => {
                    // SAFETY: Already unlinked by `close_rx`.
                    unsafe { (*node.as_ptr()).state.store(NODE_IDLE, Ordering::Relaxed) };
                    drop(s);
                    drop(owned);
                    return Poll::Ready(Err(()));
                }
                NODE_WAITING => {
                    // SAFETY: We hold `self.state` and `node` is `NODE_WAITING`.
                    if unsafe { WaitList::update_waker(node, cx.waker(), &mut owned) }.is_err() {
                        drop(s);
                        owned = Some(cx.waker().clone());
                        continue;
                    }
                    drop(s);
                    drop(owned);
                    return Poll::Pending;
                }
                _ => {}
            }
            if s.waiters.rx_closed {
                drop(s);
                drop(owned);
                return Poll::Ready(Err(()));
            }
            if s.waiters.len == 0 && s.used() < self.cap {
                let reader = if FOR_PERMIT {
                    s.waiters.active_permits += 1;
                    None
                } else {
                    s.buf
                        .push(value.take().expect("value missing on ready send"));
                    s.reader.take()
                };
                if s.used() >= self.cap {
                    self.hint.store(TX_FULL, Ordering::Release);
                }
                drop(s);
                drop(owned);
                wake(reader);
                return Poll::Ready(Ok(()));
            }
            let Some(fresh) = owned.take() else {
                drop(s);
                owned = Some(cx.waker().clone());
                continue;
            };
            // SAFETY: We hold `self.state`, `node` is pinned and `NODE_IDLE`.
            unsafe { s.waiters.push_back(node, fresh) };
            self.hint.store(TX_FULL, Ordering::Release);
            drop(s);
            return Poll::Pending;
        }
    }

    /// # Safety
    /// `node` points to the pinned `WaitNode` owned by the dropping future.
    pub(super) unsafe fn cancel_waiter(&self, node: NonNull<WaitNode>) {
        // SAFETY: `node` is alive inside its owner's `Drop`.
        let st = unsafe { (*node.as_ptr()).state.load(Ordering::Acquire) };
        if st == NODE_IDLE || st == NODE_CLOSED {
            return;
        }
        let (next_sender, old_waker) = {
            let mut s = self.state.lock();
            // SAFETY: We hold `self.state`.
            match unsafe { (*node.as_ptr()).state.load(Ordering::Relaxed) } {
                NODE_WAITING => {
                    // SAFETY: We hold `self.state` and `node` is `NODE_WAITING`.
                    let ow = unsafe { s.waiters.unlink(node) };
                    self.refresh_hint(&s);
                    (None, ow)
                }
                NODE_GRANTED => {
                    // SAFETY: Already unlinked by `rx`.
                    unsafe { (*node.as_ptr()).state.store(NODE_IDLE, Ordering::Relaxed) };
                    s.waiters.granted -= 1;
                    let nw = if !s.waiters.rx_closed {
                        // SAFETY: We hold `self.state`.
                        let w = unsafe { s.waiters.pop_grant() };
                        if w.is_some() {
                            s.waiters.granted += 1;
                        }
                        w
                    } else {
                        None
                    };
                    self.refresh_hint(&s);
                    (nw, None)
                }
                _ => (None, None),
            }
        };
        drop(old_waker);
        wake(next_sender);
    }

    pub(super) fn poll_recv_raw(&self, cx: &Context<'_>) -> Poll<Option<T>> {
        // For `cap == 1`, `hint == 0` means the single slot is empty, so cloning
        // once before locking eliminates double-locking without wasting clones.
        let mut owned =
            (self.cap == 1 && self.hint.load(Ordering::Relaxed) == 0).then(|| cx.waker().clone());
        loop {
            let mut s = self.state.lock();
            if let Some(value) = s.buf.pop() {
                let sw = if !s.waiters.rx_closed {
                    // SAFETY: We hold `self.state`.
                    let w = unsafe { s.waiters.pop_grant() };
                    if w.is_some() {
                        s.waiters.granted += 1;
                    }
                    w
                } else {
                    None
                };
                self.refresh_hint(&s);
                drop(s);
                drop(owned);
                wake(sw);
                return Poll::Ready(Some(value));
            }
            if s.is_eof() {
                drop(s);
                drop(owned);
                return Poll::Ready(None);
            }
            if !s
                .reader
                .as_ref()
                .is_some_and(|old| old.will_wake(cx.waker()))
            {
                if let Some(fresh) = owned.take() {
                    owned = s.reader.replace(fresh);
                } else {
                    drop(s);
                    owned = Some(cx.waker().clone());
                    continue;
                }
            }
            drop(s);
            drop(owned);
            return Poll::Pending;
        }
    }

    pub(super) fn poll_recv_many_raw(
        &self,
        cx: &Context<'_>,
        out: &mut Vec<T>,
        limit: usize,
    ) -> Poll<usize> {
        let mut owned =
            (self.cap == 1 && self.hint.load(Ordering::Relaxed) == 0).then(|| cx.waker().clone());
        let mut wakes = WakeBatch::new();
        loop {
            let mut s = self.state.lock();
            let count = s.buf.drain_into(out, limit);
            if count > 0 {
                if !s.waiters.rx_closed {
                    let mut granted = 0;
                    for _ in 0..count {
                        // SAFETY: We hold `self.state`.
                        let Some(sw) = (unsafe { s.waiters.pop_grant() }) else {
                            break;
                        };
                        wakes.push(sw);
                        granted += 1;
                    }
                    s.waiters.granted += granted;
                }
                self.refresh_hint(&s);
                drop(s);
                drop(owned);
                wakes.wake_all();
                return Poll::Ready(count);
            }
            if s.is_eof() {
                drop(s);
                drop(owned);
                return Poll::Ready(0);
            }
            if !s
                .reader
                .as_ref()
                .is_some_and(|old| old.will_wake(cx.waker()))
            {
                if let Some(fresh) = owned.take() {
                    owned = s.reader.replace(fresh);
                } else {
                    drop(s);
                    owned = Some(cx.waker().clone());
                    continue;
                }
            }
            drop(s);
            drop(owned);
            return Poll::Pending;
        }
    }

    pub(super) fn try_recv(&self) -> Result<T, error::TryRecvError> {
        let (res, sw) = {
            let mut s = self.state.lock();
            if let Some(value) = s.buf.pop() {
                let sw = if !s.waiters.rx_closed {
                    // SAFETY: We hold `self.state`.
                    let w = unsafe { s.waiters.pop_grant() };
                    if w.is_some() {
                        s.waiters.granted += 1;
                    }
                    w
                } else {
                    None
                };
                self.refresh_hint(&s);
                (Ok(value), sw)
            } else if s.is_eof() {
                (Err(error::TryRecvError::Disconnected), None)
            } else {
                (Err(error::TryRecvError::Empty), None)
            }
        };
        wake(sw);
        res
    }

    pub(super) fn close_rx(&self, dropping: bool) {
        let mut wakes = WakeBatch::new();
        let (notify, abandoned, reader) = {
            let mut s = self.state.lock();
            if dropping {
                s.waiters.rx_dropped = true;
            }
            let first = !s.waiters.rx_closed;
            if first {
                self.hint.store(TX_CLOSED, Ordering::Release);
                // SAFETY: We hold `self.state`.
                unsafe { s.waiters.close_all(&mut wakes) };
            }
            let abandoned = dropping.then(|| s.buf.take_all());
            let reader = dropping.then(|| s.reader.take()).flatten();
            (first, abandoned, reader)
        };
        wakes.wake_all();
        if notify {
            self.receiver_closed.notify_waiters();
        }
        drop(reader);
        drop(abandoned);
    }
}
