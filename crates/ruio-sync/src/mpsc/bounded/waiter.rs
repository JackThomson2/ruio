//! Pinned intrusive FIFO waitlist for blocked senders, waker batching, and
//! synchronous thread parking (zero heap allocation per blocked waiter).

use std::cell::UnsafeCell;
use std::marker::PhantomPinned;
use std::ptr::NonNull;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use crate::sync::atomic::{AtomicU8, Ordering};

pub(super) const NODE_IDLE: u8 = 0;
pub(super) const NODE_WAITING: u8 = 1;
pub(super) const NODE_GRANTED: u8 = 2;
pub(super) const NODE_CLOSED: u8 = 3;

pub(super) struct WaitNode {
    pub(super) state: AtomicU8,
    waker: UnsafeCell<Option<Waker>>,
    prev: UnsafeCell<Option<NonNull<WaitNode>>>,
    next: UnsafeCell<Option<NonNull<WaitNode>>>,
    _pin: PhantomPinned,
}

// SAFETY: `state` is atomic; `waker`, `prev`, and `next` are accessed only
// while holding the owning channel's waitlist mutex, and a `Waker` is `Send`.
unsafe impl Send for WaitNode {}
// SAFETY: Shared references only read `state` atomically; waitlist links and
// `waker` are mutated exclusively under the owning waitlist mutex.
unsafe impl Sync for WaitNode {}

impl WaitNode {
    #[inline]
    pub(super) fn new() -> Self {
        Self {
            state: AtomicU8::new(NODE_IDLE),
            waker: UnsafeCell::new(None),
            prev: UnsafeCell::new(None),
            next: UnsafeCell::new(None),
            _pin: PhantomPinned,
        }
    }
}

pub(super) struct WaitList {
    head: Option<NonNull<WaitNode>>,
    tail: Option<NonNull<WaitNode>>,
    pub(super) len: usize,
    pub(super) granted: usize,
    pub(super) active_permits: usize,
    pub(super) rx_closed: bool,
    pub(super) rx_dropped: bool,
}

// SAFETY: All `NonNull<WaitNode>` pointers refer to pinned futures that unlink
// themselves under the same mutex before being dropped or deallocated.
unsafe impl Send for WaitList {}

impl WaitList {
    pub(super) fn new() -> Self {
        Self {
            head: None,
            tail: None,
            len: 0,
            granted: 0,
            active_permits: 0,
            rx_closed: false,
            rx_dropped: false,
        }
    }

    #[inline]
    pub(super) fn reserved(&self) -> usize {
        self.granted + self.active_permits
    }

    /// Link an idle pinned `node` at the tail of the FIFO.
    ///
    /// # Safety
    /// Caller holds the owning waitlist mutex; `node` is pinned, currently
    /// `NODE_IDLE`, and will remain valid until popped (`NODE_GRANTED` /
    /// `NODE_CLOSED`) or unlinked by `Drop`.
    #[inline]
    pub(super) unsafe fn push_back(&mut self, node: NonNull<WaitNode>, waker: Waker) {
        // SAFETY: Exclusive access via waitlist mutex; `node` is pinned & idle.
        let node_ref = unsafe { node.as_ref() };
        // SAFETY: Waitlist mutex grants exclusive access to `node.waker`.
        unsafe { *node_ref.waker.get() = Some(waker) };
        // SAFETY: Waitlist mutex grants exclusive access to `node.prev`.
        unsafe { *node_ref.prev.get() = self.tail };
        // SAFETY: Waitlist mutex grants exclusive access to `node.next`.
        unsafe { *node_ref.next.get() = None };
        node_ref.state.store(NODE_WAITING, Ordering::Relaxed);
        if let Some(tail) = self.tail {
            // SAFETY: `tail` is linked in this list under the waitlist mutex.
            let tail_ref = unsafe { tail.as_ref() };
            // SAFETY: Waitlist mutex grants exclusive access to `tail.next`.
            unsafe { *tail_ref.next.get() = Some(node) };
        } else {
            self.head = Some(node);
        }
        self.tail = Some(node);
        self.len += 1;
    }

    /// Unlink a currently `NODE_WAITING` node and return its stored `Waker`
    /// so the caller can drop it outside the lock.
    ///
    /// # Safety
    /// Caller holds the owning waitlist mutex and verified `node` is currently
    /// `NODE_WAITING` in this list.
    #[inline]
    pub(super) unsafe fn unlink(&mut self, node: NonNull<WaitNode>) -> Option<Waker> {
        // SAFETY: Exclusive access via waitlist mutex; `node` is linked here.
        let node_ref = unsafe { node.as_ref() };
        // SAFETY: Waitlist mutex grants exclusive access to `node.prev`.
        let prev = unsafe { &mut *node_ref.prev.get() }.take();
        // SAFETY: Waitlist mutex grants exclusive access to `node.next`.
        let next = unsafe { &mut *node_ref.next.get() }.take();
        if let Some(p) = prev {
            // SAFETY: `p` is linked in this list under the waitlist mutex.
            let p_ref = unsafe { p.as_ref() };
            // SAFETY: Waitlist mutex grants exclusive access to `p.next`.
            unsafe { *p_ref.next.get() = next };
        } else {
            self.head = next;
        }
        if let Some(n) = next {
            // SAFETY: `n` is linked in this list under the waitlist mutex.
            let n_ref = unsafe { n.as_ref() };
            // SAFETY: Waitlist mutex grants exclusive access to `n.prev`.
            unsafe { *n_ref.prev.get() = prev };
        } else {
            self.tail = prev;
        }
        self.len -= 1;
        // SAFETY: Waitlist mutex grants exclusive access to `node.waker`.
        let waker = unsafe { &mut *node_ref.waker.get() }.take();
        node_ref.state.store(NODE_IDLE, Ordering::Relaxed);
        waker
    }

    /// Pop the oldest waiting sender, mark it `NODE_GRANTED`, and return its
    /// `Waker` to wake outside the lock. Does not modify `self.granted`.
    ///
    /// # Safety
    /// Caller holds the owning waitlist mutex.
    #[inline]
    pub(super) unsafe fn pop_grant(&mut self) -> Option<Waker> {
        let node = self.head?;
        // SAFETY: Exclusive access via waitlist mutex; `node` is valid while
        // linked. We never touch `node` after the Release store of `NODE_GRANTED`.
        let node_ref = unsafe { node.as_ref() };
        // SAFETY: Waitlist mutex grants exclusive access to `node.next`.
        let next = unsafe { &mut *node_ref.next.get() }.take();
        // SAFETY: Waitlist mutex grants exclusive access to `node.prev`.
        unsafe { *node_ref.prev.get() = None };
        self.head = next;
        if let Some(n) = next {
            // SAFETY: `n` is linked in this list under the waitlist mutex.
            let n_ref = unsafe { n.as_ref() };
            // SAFETY: Waitlist mutex grants exclusive access to `n.prev`.
            unsafe { *n_ref.prev.get() = None };
        } else {
            self.tail = None;
        }
        self.len -= 1;
        // SAFETY: Waitlist mutex grants exclusive access to `node.waker`.
        let waker = unsafe { &mut *node_ref.waker.get() }.take();
        node_ref.state.store(NODE_GRANTED, Ordering::Release);
        waker
    }

    /// Replace a `NODE_WAITING` node's waker if `!old.will_wake(current)`.
    /// Returns `Err(())` if `owned` was `None` and the caller needs to clone
    /// outside the lock; any displaced old waker is placed back into `owned`.
    ///
    /// # Safety
    /// Caller holds the owning waitlist mutex and `node` is `NODE_WAITING`.
    #[inline]
    pub(super) unsafe fn update_waker(
        node: NonNull<WaitNode>,
        current: &Waker,
        owned: &mut Option<Waker>,
    ) -> Result<(), ()> {
        // SAFETY: Exclusive access via waitlist mutex while `node` is linked.
        let node_ref = unsafe { node.as_ref() };
        // SAFETY: Waitlist mutex grants exclusive access to `node.waker`.
        let slot = unsafe { &mut *node_ref.waker.get() };
        if !slot.as_ref().is_some_and(|old| old.will_wake(current)) {
            if let Some(fresh) = owned.take() {
                *owned = slot.replace(fresh);
            } else {
                return Err(());
            }
        }
        Ok(())
    }

    /// Mark the list closed and pop every `NODE_WAITING` entry as `NODE_CLOSED`.
    ///
    /// # Safety
    /// Caller holds the owning waitlist mutex.
    pub(super) unsafe fn close_all(&mut self, out: &mut WakeBatch) {
        self.rx_closed = true;
        while let Some(node) = self.head {
            // SAFETY: Exclusive access via waitlist mutex. `node` is never
            // touched again after storing `NODE_CLOSED` with Release.
            let node_ref = unsafe { node.as_ref() };
            // SAFETY: Waitlist mutex grants exclusive access to `node.next`.
            let next = unsafe { &mut *node_ref.next.get() }.take();
            // SAFETY: Waitlist mutex grants exclusive access to `node.prev`.
            unsafe { *node_ref.prev.get() = None };
            self.head = next;
            // SAFETY: Waitlist mutex grants exclusive access to `node.waker`.
            if let Some(waker) = unsafe { &mut *node_ref.waker.get() }.take() {
                out.push(waker);
            }
            node_ref.state.store(NODE_CLOSED, Ordering::Release);
        }
        self.tail = None;
        self.len = 0;
    }
}

pub(super) struct WakeBatch {
    inline: [Option<Waker>; 16],
    len: usize,
    overflow: Vec<Waker>,
}

impl WakeBatch {
    #[inline]
    pub(super) fn new() -> Self {
        Self {
            inline: [const { None }; 16],
            len: 0,
            overflow: Vec::new(),
        }
    }

    #[inline]
    pub(super) fn push(&mut self, waker: Waker) {
        if self.len < self.inline.len() {
            self.inline[self.len] = Some(waker);
            self.len += 1;
        } else {
            self.overflow.push(waker);
        }
    }

    #[inline]
    pub(super) fn wake_all(mut self) {
        for slot in &mut self.inline[..self.len] {
            if let Some(waker) = slot.take() {
                waker.wake();
            }
        }
        for waker in self.overflow {
            waker.wake();
        }
    }
}

pub(super) fn park_thread<R>(mut poll: impl FnMut(&mut Context<'_>) -> Poll<R>) -> R {
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(value) = poll(&mut cx) {
            return value;
        }
        std::thread::park();
    }
}
