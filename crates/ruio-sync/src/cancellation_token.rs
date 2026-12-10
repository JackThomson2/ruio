//! Hierarchical asynchronous cancellation tokens.
//!
//! Drop-in replacement for `tokio_util::sync::CancellationToken`
//! ([`CancellationToken`], [`DropGuard`], [`DropGuardRef`],
//! [`WaitForCancellationFuture`], [`WaitForCancellationFutureOwned`]):
//!
//! - Single 64-byte cache-line `TreeNode` allocation (`1` heap allocation,
//!   `64` bytes total, no `Arc` header, no lazy OS lock boxes, no separate
//!   `Notify` mutex).
//! - Packed 64-bit `(refs, handles)` counter: `clone()` is a single relaxed
//!   `fetch_add`, non-last and standalone `drop()` are a single release
//!   `fetch_sub`, and standalone drops skip locking without an extra flag read.
//! - Lock-free `is_cancelled()` via a single `Acquire` bit test on `flags`.
//! - Lock-free `cancel()` via an atomic `compare_exchange` on `flags` until
//!   a waiter or child first registers. The first cancellation then takes
//!   the node lock even if no registrations remain. In exchange, repeated
//!   registrations and removals need no flag updates.
//! - Embedded intrusive waiter list under the node's 1-byte `RawWaitLock`:
//!   `WaitForCancellationFuture` and `WaitForCancellationFutureOwned` are 56
//!   bytes, leave link pointers uninitialized until actually parking, take
//!   zero locks when already cancelled or on same-waker re-polls, and never
//!   need self-referential lifetime erasure.
//! - Deadlock-free hierarchical cancellation and reparenting using strict
//!   parent-before-child creation-order locking, leaf-grandchild fast-path
//!   cancellation, and a small capacity floor on parent child vectors so
//!   repeated `child_token()` / `drop()` cycles do not thrash the allocator.

use std::cell::UnsafeCell;
use std::fmt;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::marker::PhantomPinned;
use std::mem::MaybeUninit;
use std::ops::{Deref, DerefMut};
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::ptr::{NonNull, addr_of};
use std::task::{Context, Poll, Waker, ready};

use crate::notify::{WakeBatch, waker_eq};
use crate::sync::atomic::{AtomicU8, AtomicU64, Ordering, fence};
use crate::sync::lock::RawWaitLock;

/// Bit 0: set monotonically once this node is cancelled.
const FLAG_CANCELLED: u8 = 1 << 0;
/// Bit 1: set under the node lock before linking the first waiter or child.
/// Never cleared: once set, only a canceller holding the lock may set bit 0.
const FLAG_SERIALIZED: u8 = 1 << 1;

/// Packed `TreeNode::counts` layout:
/// - Bits 0..32: number of live `CancellationToken` handles (`HANDLE_ONE`).
/// - Bits 32..64: number of owning references (`REF_ONE`): `1` for the entire
///   handle group while `handles >= 1` (released after `drop_last_linked`),
///   plus `1` per parent/child `NodeRef` link.
const REF_SHIFT: u32 = 32;
const REF_ONE: u64 = 1u64 << REF_SHIFT;
const HANDLE_ONE: u64 = 1u64;
const HANDLE_MASK: u64 = (1u64 << REF_SHIFT) - 1;
/// Abort well before 32-bit wraparound, matching `Arc`'s overflow guard.
const MAX_COUNT: u64 = 1u64 << 31;

/// Retain a small capacity floor on `parent.children` so parents that
/// repeatedly spawn and drop short-lived child tokens avoid reallocating on
/// every 0 <-> 1 transition, while still shrinking large peaks back down.
const CHILDREN_SHRINK_FLOOR: usize = 8;

const STAGE_INIT: u8 = 0;
const STAGE_PARKED: u8 = 1;
const STAGE_DONE: u8 = 2;

struct Waiter {
    /// `0` while waiting, `1` once unlinked and woken by `cancel()`.
    woken: AtomicU8,
    waker: UnsafeCell<MaybeUninit<Waker>>,
    prev: UnsafeCell<MaybeUninit<Option<NonNull<Waiter>>>>,
    next: UnsafeCell<MaybeUninit<Option<NonNull<Waiter>>>>,
    _pin: PhantomPinned,
}

// SAFETY: `woken` is atomic; `waker`, `prev`, and `next` are mutated
// exclusively under the owning `TreeNode::lock` (and `Waker: Send`).
unsafe impl Send for Waiter {}
// SAFETY: `woken` is atomic and all interior-mutable fields are accessed
// exclusively under the owning `TreeNode::lock`.
unsafe impl Sync for Waiter {}

impl Waiter {
    crate::sync::const_fn! {
        #[inline(always)]
        const fn new() -> Self {
            Self {
                woken: AtomicU8::new(0),
                waker: UnsafeCell::new(MaybeUninit::uninit()),
                prev: UnsafeCell::new(MaybeUninit::uninit()),
                next: UnsafeCell::new(MaybeUninit::uninit()),
                _pin: PhantomPinned,
            }
        }
    }
}

/// Owning `REF_ONE` reference to a heap-allocated `TreeNode`, held by
/// `Inner::parent`, `Inner::children`, and `drop_last_linked`.
#[repr(transparent)]
struct NodeRef(NonNull<TreeNode>);

// SAFETY: `TreeNode` is `Send + Sync` and `NodeRef` owns one `REF_ONE`.
unsafe impl Send for NodeRef {}
// SAFETY: `TreeNode` is `Send + Sync` and `NodeRef` owns one `REF_ONE`.
unsafe impl Sync for NodeRef {}

impl NodeRef {
    /// Increment `REF_ONE` on an already-live `TreeNode` pointer.
    ///
    /// # Safety
    /// `ptr` must point to a live `TreeNode` whose `refs >= 1` for the
    /// duration of this call.
    #[inline]
    unsafe fn clone_from_ptr(ptr: NonNull<TreeNode>) -> Self {
        // SAFETY: Caller guarantees `ptr` is live with `refs >= 1`.
        let prev = unsafe { ptr.as_ref().counts.fetch_add(REF_ONE, Ordering::Relaxed) };
        if (prev >> REF_SHIFT) >= MAX_COUNT {
            std::process::abort();
        }
        Self(ptr)
    }

    #[inline(always)]
    fn ptr_eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }

    #[inline(always)]
    fn as_ptr(&self) -> *const TreeNode {
        self.0.as_ptr()
    }
}

impl Clone for NodeRef {
    #[inline]
    fn clone(&self) -> Self {
        // SAFETY: `self` owns a `REF_ONE` keeping `self.0` alive.
        unsafe { Self::clone_from_ptr(self.0) }
    }
}

impl Deref for NodeRef {
    type Target = TreeNode;

    #[inline(always)]
    fn deref(&self) -> &TreeNode {
        // SAFETY: `self` owns a `REF_ONE` keeping `self.0` alive.
        unsafe { self.0.as_ref() }
    }
}

impl Drop for NodeRef {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `self` owns a `REF_ONE` keeping `self.0` alive until now.
        let prev = unsafe { self.0.as_ref().counts.fetch_sub(REF_ONE, Ordering::Release) };
        if (prev >> REF_SHIFT) == 1 {
            debug_assert_eq!(prev & HANDLE_MASK, 0);
            fence(Ordering::Acquire);
            // SAFETY: `refs` reached 0, which guarantees `handles == 0` too
            // (the handle group holds its own `REF_ONE` until `handles == 0`).
            unsafe { drop(Box::from_raw(self.0.as_ptr())) };
        }
    }
}

struct Inner {
    parent: Option<NodeRef>,
    parent_idx: usize,
    children: Vec<NodeRef>,
    waiters_head: Option<NonNull<Waiter>>,
}

// SAFETY: Access to `Inner` and its linked `Waiter` nodes is synchronized by
// the owning `TreeNode::lock`.
unsafe impl Send for Inner {}

impl Inner {
    #[inline]
    const fn new() -> Self {
        Self {
            parent: None,
            parent_idx: 0,
            children: Vec::new(),
            waiters_head: None,
        }
    }

    /// Push `node` onto the front of the doubly-linked waiter list.
    ///
    /// # Safety
    /// Caller holds `TreeNode::lock`; `node` is pinned and currently unlinked.
    #[inline]
    unsafe fn push_waiter_front(&mut self, node: NonNull<Waiter>) {
        // SAFETY: Caller guarantees `node` is pinned, live, and unlinked under `TreeNode::lock`.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Exclusive access to `waiter.prev` under `TreeNode::lock`.
        unsafe { (*waiter.prev.get()).write(None) };
        // SAFETY: Exclusive access to `waiter.next` under `TreeNode::lock`.
        unsafe { (*waiter.next.get()).write(self.waiters_head) };
        if let Some(head) = self.waiters_head {
            // SAFETY: `head` is linked in `self` and live while holding `TreeNode::lock`.
            let head_waiter = unsafe { head.as_ref() };
            // SAFETY: Exclusive access to `head_waiter.prev` under `TreeNode::lock`.
            unsafe { (*head_waiter.prev.get()).write(Some(node)) };
        }
        self.waiters_head = Some(node);
    }

    /// Unlink `node` from anywhere in the waiter list in O(1).
    ///
    /// # Safety
    /// Caller holds `TreeNode::lock` and verified `node` is currently linked.
    #[inline]
    unsafe fn remove_waiter(&mut self, node: NonNull<Waiter>) {
        // SAFETY: Caller guarantees `node` is live and linked under `TreeNode::lock`.
        let waiter = unsafe { node.as_ref() };
        // SAFETY: Exclusive access under `TreeNode::lock`; `prev` was initialized by `push_waiter_front`.
        let prev = unsafe { waiter.prev.get().cast::<Option<NonNull<Waiter>>>().read() };
        // SAFETY: Exclusive access under `TreeNode::lock`; `next` was initialized by `push_waiter_front`.
        let next = unsafe { waiter.next.get().cast::<Option<NonNull<Waiter>>>().read() };
        match prev {
            Some(pr) => {
                // SAFETY: `pr` is linked in `self` and live while holding `TreeNode::lock`.
                let prev_waiter = unsafe { pr.as_ref() };
                // SAFETY: Exclusive access to `prev_waiter.next` under `TreeNode::lock`.
                unsafe { (*prev_waiter.next.get()).write(next) };
            }
            None => self.waiters_head = next,
        }
        if let Some(nx) = next {
            // SAFETY: `nx` is linked in `self` and live while holding `TreeNode::lock`.
            let next_waiter = unsafe { nx.as_ref() };
            // SAFETY: Exclusive access to `next_waiter.prev` under `TreeNode::lock`.
            unsafe { (*next_waiter.prev.get()).write(prev) };
        }
    }
}

/// Tree node shared by all clones of a [`CancellationToken`].
///
/// # Tree locking invariants
///
/// 1. A node with no parent and `handles == 0` can never be cancelled.
/// 2. If node B is or was a child of node A, B was created strictly after A.
///    Locks are always acquired in creation order (parent before child),
///    preventing deadlocks.
/// 3. Whenever both nodes are unlocked and A is B's parent, B is at
///    `A.children[B.parent_idx]`.
/// 4. Nodes with linked children or waiters have `FLAG_SERIALIZED` set.
///    Reparenting only moves children to a node that was already a parent.
struct TreeNode {
    flags: AtomicU8,
    lock: RawWaitLock,
    counts: AtomicU64,
    inner: UnsafeCell<Inner>,
    // Box itself is not tracked by Loom. A leaked reference or link cycle
    // must still fail the model.
    #[cfg(all(test, ruio_loom))]
    _allocation: loom::alloc::Track<()>,
}

// SAFETY: `flags`, `lock`, and `counts` are atomic; `inner` is exclusively
// accessed under `lock` (or via unique ownership before publication).
unsafe impl Send for TreeNode {}
// SAFETY: `flags`, `lock`, and `counts` are atomic; `inner` is synchronized by `lock`.
unsafe impl Sync for TreeNode {}

struct NodeGuard<'a>(&'a TreeNode);

impl NodeGuard<'_> {
    /// Prepare to link a waiter or child under this guard. Returns false if
    /// cancellation already won.
    #[inline]
    fn prepare_registration(&self) -> bool {
        let flags = &self.0.flags;
        let cur = flags.load(Ordering::Acquire);
        if cur != 0 {
            return cur & FLAG_CANCELLED == 0;
        }

        // Only pristine fast cancellation can race this update. The lock
        // publishes the links, but if we lose, acquire the cancellation.
        flags
            .compare_exchange(0, FLAG_SERIALIZED, Ordering::Relaxed, Ordering::Acquire)
            .is_ok()
    }
}

impl Deref for NodeGuard<'_> {
    type Target = Inner;

    #[inline(always)]
    fn deref(&self) -> &Inner {
        // SAFETY: Holding `NodeGuard` grants exclusive access to `inner`.
        unsafe { &*self.0.inner.get() }
    }
}

impl DerefMut for NodeGuard<'_> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Inner {
        // SAFETY: Holding `NodeGuard` grants exclusive access to `inner`.
        unsafe { &mut *self.0.inner.get() }
    }
}

impl Drop for NodeGuard<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        // SAFETY: `NodeGuard` currently holds `self.0.lock`.
        unsafe { self.0.lock.unlock() };
    }
}

impl TreeNode {
    crate::sync::const_fn! {
        #[inline]
        const fn new(flags: u8) -> Self {
            Self {
                flags: AtomicU8::new(flags),
                lock: RawWaitLock::new(),
                counts: AtomicU64::new(REF_ONE | HANDLE_ONE),
                inner: UnsafeCell::new(Inner::new()),
                #[cfg(all(test, ruio_loom))]
                _allocation: loom::alloc::Track::new(()),
            }
        }
    }

    #[inline]
    fn alloc(node: Self) -> NonNull<Self> {
        NonNull::from(Box::leak(Box::new(node)))
    }

    #[inline(always)]
    fn lock(&self) -> NodeGuard<'_> {
        self.lock.lock();
        NodeGuard(self)
    }

    #[inline(always)]
    fn try_lock(&self) -> Option<NodeGuard<'_>> {
        if self.lock.try_lock() {
            Some(NodeGuard(self))
        } else {
            None
        }
    }
}

/// Drain an already-detached linked list of waiters into `batch`, setting
/// `woken = 1` (`Release`) as the final touch on each waiter node.
///
/// # Safety
/// Caller holds the owning `TreeNode::lock` and took sole ownership of the
/// detached chain starting at `cur`.
#[inline]
unsafe fn drain_waiters_into_batch(mut cur: Option<NonNull<Waiter>>, batch: &mut WakeBatch) {
    while let Some(w) = cur {
        // SAFETY: Sole ownership of detached chain under `TreeNode::lock`;
        // waiter stays live until its final `woken.store(1, Release)`.
        let waiter = unsafe { w.as_ref() };
        // SAFETY: `next` was initialized when parked; exclusive access under lock.
        cur = unsafe { waiter.next.get().cast::<Option<NonNull<Waiter>>>().read() };
        // SAFETY: `waker` was initialized when parked; moved out once before setting `woken = 1`.
        let waker = unsafe { waiter.waker.get().cast::<Waker>().read() };
        waiter.woken.store(1, Ordering::Release);
        batch.push(waker);
    }
}

/// Create a child node attached to `parent`, or an independent pre-cancelled
/// node if `parent` is already cancelled.
#[inline]
fn child_node(parent_ptr: NonNull<TreeNode>) -> NonNull<TreeNode> {
    // SAFETY: Caller holds a live `&CancellationToken`, keeping `parent_ptr`
    // alive with `handles >= 1` and `refs >= 1`.
    let parent = unsafe { parent_ptr.as_ref() };
    if (parent.flags.load(Ordering::Acquire) & FLAG_CANCELLED) != 0 {
        return TreeNode::alloc(TreeNode::new(FLAG_CANCELLED));
    }

    // Allocate outside `parent.lock` to keep the critical section minimal.
    let mut child = Box::new(TreeNode::new(0));
    let mut locked_parent = parent.lock();
    if !locked_parent.prepare_registration() {
        drop(locked_parent);
        child.flags.store(FLAG_CANCELLED, Ordering::Relaxed);
        return NonNull::from(Box::leak(child));
    }

    // Child starts with 2 refs (handle group + `parent.children`) and 1 handle,
    // written non-atomically before publication.
    child.counts = AtomicU64::new((2 * REF_ONE) | HANDLE_ONE);
    let inner = child.inner.get_mut();
    // SAFETY: `parent_ptr` is live (`refs >= 1`).
    inner.parent = Some(unsafe { NodeRef::clone_from_ptr(parent_ptr) });
    inner.parent_idx = locked_parent.children.len();
    let child_ptr = NonNull::from(Box::leak(child));
    locked_parent.children.push(NodeRef(child_ptr));
    child_ptr
}

/// Disconnect all children from a root node whose last handle was dropped.
fn disconnect_children(node: &mut Inner) {
    for child in std::mem::take(&mut node.children) {
        let mut locked_child = child.lock();
        locked_child.parent = None;
        locked_child.parent_idx = 0;
    }
}

/// Move all children from `node` to `parent` while holding both locks in
/// creation order (`parent`, then `node`).
fn move_children_to_parent(node: &mut Inner, parent: &mut Inner) {
    if node.children.is_empty() {
        return;
    }
    parent.children.reserve(node.children.len());
    for child in std::mem::take(&mut node.children) {
        {
            let mut locked_child = child.lock();
            locked_child.parent.clone_from(&node.parent);
            locked_child.parent_idx = parent.children.len();
        }
        parent.children.push(child);
    }
}

/// Remove `node` from `parent.children` in O(1), unlocking `node` before
/// touching any replacement sibling so sibling creation order is never needed.
fn remove_child_from_parent(parent: &mut Inner, mut node: NodeGuard<'_>) -> Option<NodeRef> {
    let pos = node.parent_idx;
    let old_parent = node.parent.take();
    node.parent_idx = 0;
    drop(node);

    if parent.children.len() == pos + 1 {
        parent.children.pop();
    } else if let Some(replacement) = parent.children.pop() {
        replacement.lock().parent_idx = pos;
        parent.children[pos] = replacement;
    }

    let len = parent.children.len();
    let cap = parent.children.capacity();
    if cap > CHILDREN_SHRINK_FLOOR && 4 * len <= cap {
        parent
            .children
            .shrink_to((2 * len).max(CHILDREN_SHRINK_FLOOR));
    }
    old_parent
}

/// Detach a linked node from its parent and/or children once its last handle
/// has been dropped, then release the handle group's `REF_ONE`.
#[cold]
fn drop_last_linked(ptr: NonNull<TreeNode>) {
    // Synchronize with prior handle drops; wrap `ptr` in a `NodeRef` that owns
    // the handle group's `REF_ONE` so the node stays alive throughout cleanup
    // and releases `REF_ONE` automatically on return or unwind.
    fence(Ordering::Acquire);
    let node = NodeRef(ptr);

    let mut locked_node = node.lock();

    // Fast path: uncontended parent `try_lock` avoids cloning the parent ref.
    // `hold_parent` is declared BEFORE `locked_parent` so `locked_parent`
    // always unlocks before the parent `NodeRef` is dropped (even on unwind).
    let hold_parent: Option<NodeRef>;
    if let Some(parent_ref) = locked_node.parent.as_ref() {
        let parent_ptr: *const TreeNode = parent_ref.as_ptr();
        // SAFETY: `locked_node.parent` owns a `NodeRef` pointing to
        // `parent_ptr`, and ownership transfers into `hold_parent` before
        // `locked_node` drops and before `locked_parent` unlocks.
        if let Some(mut locked_parent) = unsafe { (*parent_ptr).try_lock() } {
            move_children_to_parent(&mut locked_node, &mut locked_parent);
            hold_parent = remove_child_from_parent(&mut locked_parent, locked_node);
            drop(locked_parent);
            drop(hold_parent);
            return;
        }
    } else {
        disconnect_children(&mut locked_node);
        return;
    }

    // Contended path: drop `node`'s lock and re-acquire in strict
    // parent-before-child creation order, re-verifying parenthood.
    loop {
        let Some(potential_parent) = locked_node.parent.as_ref().cloned() else {
            disconnect_children(&mut locked_node);
            return;
        };
        drop(locked_node);

        let mut locked_parent = potential_parent.lock();
        locked_node = node.lock();

        if locked_node
            .parent
            .as_ref()
            .is_some_and(|actual| actual.ptr_eq(&potential_parent))
        {
            move_children_to_parent(&mut locked_node, &mut locked_parent);
            let old_parent = remove_child_from_parent(&mut locked_parent, locked_node);
            drop(locked_parent);
            drop(old_parent);
            return;
        }
        // Parent changed while unlocked; retry with the updated parent
        // (number of ancestors strictly decreases on every failure).
    }
}

/// Slow path of [`CancellationToken::cancel`] for a node known to have
/// `FLAG_SERIALIZED` set. Descendants may still race pristine fast cancels,
/// but this node only needs a Release store under the lock.
#[inline(never)]
fn cancel_slow(node_ptr: NonNull<TreeNode>) {
    // SAFETY: Caller holds `&CancellationToken`, keeping `node_ptr` alive.
    let node = unsafe { node_ptr.as_ref() };
    let mut locked_node = node.lock();
    if (node.flags.load(Ordering::Acquire) & FLAG_CANCELLED) != 0 {
        return;
    }

    // No children: avoid touching `WakeBatch` when there are 0 or 1 waiters.
    if locked_node.children.is_empty() {
        node.flags
            .store(FLAG_SERIALIZED | FLAG_CANCELLED, Ordering::Release);
        let Some(head) = locked_node.waiters_head.take() else {
            return;
        };
        // SAFETY: Holding `node.lock`, sole owner of detached waiter chain;
        // `head` stays live until its final `woken.store(1, Release)`.
        let head_waiter = unsafe { head.as_ref() };
        // SAFETY: `next` was initialized when parked; exclusive access under lock.
        let second = unsafe {
            head_waiter
                .next
                .get()
                .cast::<Option<NonNull<Waiter>>>()
                .read()
        };
        // SAFETY: `waker` was initialized when parked; moved out once before setting `woken = 1`.
        let first_waker = unsafe { head_waiter.waker.get().cast::<Waker>().read() };
        head_waiter.woken.store(1, Ordering::Release);
        if second.is_none() {
            drop(locked_node);
            first_waker.wake();
            return;
        }
        let mut batch = WakeBatch::new();
        batch.push(first_waker);
        // SAFETY: Holding `node.lock`, sole owner of remaining chain.
        unsafe { drain_waiters_into_batch(second, &mut batch) };
        drop(locked_node);
        batch.wake_all();
        return;
    }

    // Hierarchical cancellation: cancel and detach every descendant iteratively
    // under strict creation-order locking (at most 3 locks deep: node -> child
    // -> grandchild), draining waiters directly into a single batch.
    let mut batch = WakeBatch::new();
    while let Some(child) = locked_node.children.pop() {
        let mut locked_child = child.lock();
        locked_child.parent = None;
        locked_child.parent_idx = 0;

        if locked_child.children.is_empty() {
            // Leaf child fast path: single `fetch_or` checks and cancels.
            let child_prev = child.flags.fetch_or(FLAG_CANCELLED, Ordering::AcqRel);
            if (child_prev & FLAG_CANCELLED) == 0
                && let Some(head) = locked_child.waiters_head.take()
            {
                // SAFETY: Holding `child.lock`, sole owner of detached chain.
                unsafe { drain_waiters_into_batch(Some(head), &mut batch) };
            }
            locked_child.children = Vec::new();
            continue;
        }

        if (child.flags.load(Ordering::Acquire) & FLAG_CANCELLED) != 0 {
            continue;
        }

        // Adopt non-leaf grandchildren; cancel leaf grandchildren inline so
        // they are never pushed onto `locked_node.children` or locked twice.
        while let Some(grandchild) = locked_child.children.pop() {
            let mut locked_gc = grandchild.lock();
            locked_gc.parent = None;
            locked_gc.parent_idx = 0;

            if locked_gc.children.is_empty() {
                let gc_prev = grandchild.flags.fetch_or(FLAG_CANCELLED, Ordering::AcqRel);
                if (gc_prev & FLAG_CANCELLED) == 0
                    && let Some(head) = locked_gc.waiters_head.take()
                {
                    // SAFETY: Holding `grandchild.lock`, sole owner of chain.
                    unsafe { drain_waiters_into_batch(Some(head), &mut batch) };
                }
                locked_gc.children = Vec::new();
                continue;
            }

            if (grandchild.flags.load(Ordering::Acquire) & FLAG_CANCELLED) != 0 {
                continue;
            }

            // SAFETY: `node_ptr` is live (`refs >= 1`).
            locked_gc.parent = Some(unsafe { NodeRef::clone_from_ptr(node_ptr) });
            locked_gc.parent_idx = locked_node.children.len();
            drop(locked_gc);
            locked_node.children.push(grandchild);
        }

        let child_prev = child.flags.fetch_or(FLAG_CANCELLED, Ordering::AcqRel);
        if (child_prev & FLAG_CANCELLED) == 0
            && let Some(head) = locked_child.waiters_head.take()
        {
            // SAFETY: Holding `child.lock`, sole owner of detached chain.
            unsafe { drain_waiters_into_batch(Some(head), &mut batch) };
        }
        locked_child.children = Vec::new();
    }

    // Mark `node` itself cancelled only after all descendants are cancelled so
    // any reader observing `parent.is_cancelled() == true` also sees every
    // descendant cancelled.
    node.flags
        .store(FLAG_SERIALIZED | FLAG_CANCELLED, Ordering::Release);
    if let Some(head) = locked_node.waiters_head.take() {
        // SAFETY: Holding `node.lock`, sole owner of detached chain.
        unsafe { drain_waiters_into_batch(Some(head), &mut batch) };
    }
    locked_node.children = Vec::new();
    drop(locked_node);

    batch.wake_all();
}

/// Shared polling logic for [`WaitForCancellationFuture`] and
/// [`WaitForCancellationFutureOwned`].
///
/// # Safety
/// `waiter` points to a pinned `Waiter` owned by the caller, which unlinks it
/// via [`drop_wait`] before deallocation.
#[inline]
unsafe fn poll_wait(
    node: &TreeNode,
    stage: &mut u8,
    waiter: NonNull<Waiter>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    if *stage == STAGE_DONE {
        return Poll::Ready(());
    }

    if *stage == STAGE_INIT {
        if (node.flags.load(Ordering::Acquire) & FLAG_CANCELLED) != 0 {
            let coop = ready!(crate::coop::poll_proceed(cx));
            *stage = STAGE_DONE;
            coop.made_progress();
            return Poll::Ready(());
        }

        // Clone the waker outside `node.lock` so arbitrary waker code never
        // executes while holding the lock.
        let cloned = cx.waker().clone();
        let mut locked = node.lock();
        if !locked.prepare_registration() {
            drop(locked);
            drop(cloned);
            *stage = STAGE_DONE;
            return Poll::Ready(());
        }
        // SAFETY: `waiter` is pinned and live for the duration of this poll.
        let waiter_ref = unsafe { waiter.as_ref() };
        // SAFETY: Holding `node.lock` and `waiter` is unlinked; exclusive access to `waker`.
        unsafe { (*waiter_ref.waker.get()).write(cloned) };
        // SAFETY: Holding `node.lock`; `waiter` is pinned and unlinked.
        unsafe { locked.push_waiter_front(waiter) };
        *stage = STAGE_PARKED;
        return Poll::Pending;
    }

    // `STAGE_PARKED`: lock-free check for wake or unchanged waker.
    // SAFETY: `waiter` is pinned and alive for this poll.
    let waiter_ref = unsafe { waiter.as_ref() };
    if waiter_ref.woken.load(Ordering::Acquire) != 0 {
        *stage = STAGE_DONE;
        return Poll::Ready(());
    }
    let waker_ptr = waiter_ref.waker.get().cast::<Waker>().cast_const();
    // SAFETY: We initialized `waker`, keep `waiter` alive, and `cancel()` only
    // reads `waker` by value without mutating its memory.
    if unsafe { waker_eq(waker_ptr, cx.waker()) } {
        return Poll::Pending;
    }

    // Waker changed while parked: swap under `node.lock`.
    let fresh = cx.waker().clone();
    let old = {
        let _locked = node.lock();
        if waiter_ref.woken.load(Ordering::Relaxed) != 0 {
            drop(_locked);
            drop(fresh);
            *stage = STAGE_DONE;
            return Poll::Ready(());
        }
        let slot = waiter_ref.waker.get();
        // SAFETY: Holding `node.lock` and verified `woken == 0` (still parked with initialized `waker`).
        let prev = unsafe { slot.cast::<Waker>().read() };
        // SAFETY: Holding `node.lock` and verified `woken == 0`; exclusive access to `waker`.
        unsafe { (*slot).write(fresh) };
        prev
    };
    drop(old);
    Poll::Pending
}

/// Shared drop cleanup for [`WaitForCancellationFuture`] and
/// [`WaitForCancellationFutureOwned`].
///
/// # Safety
/// `waiter` points to the pinned `Waiter` owned by the dropping future.
#[inline]
unsafe fn drop_wait(node: &TreeNode, stage: u8, waiter: NonNull<Waiter>) {
    if stage != STAGE_PARKED {
        return;
    }
    // Lock-free drop when `cancel()` already detached and woke this waiter.
    // SAFETY: `waiter` is alive inside its owner's `Drop`.
    let waiter_ref = unsafe { waiter.as_ref() };
    if waiter_ref.woken.load(Ordering::Acquire) != 0 {
        return;
    }

    let old_waker = {
        let mut locked = node.lock();
        if waiter_ref.woken.load(Ordering::Relaxed) != 0 {
            None
        } else {
            // SAFETY: Holding `node.lock` with `woken == 0`; `waiter` is still linked.
            unsafe { locked.remove_waiter(waiter) };
            // SAFETY: Holding `node.lock` with `woken == 0`; `waiter` is unlinked
            // and owns its initialized `waker`.
            Some(unsafe { waiter_ref.waker.get().cast::<Waker>().read() })
        }
    };
    drop(old_waker);
}

/// A token which can be used to signal a cancellation request to one or more
/// tasks.
///
/// Tasks can call [`CancellationToken::cancelled`] or
/// [`CancellationToken::cancelled_owned`] to obtain a future that resolves when
/// cancellation is requested, or check [`CancellationToken::is_cancelled`]
/// directly.
///
/// Child tokens created with [`CancellationToken::child_token`] are cancelled
/// whenever their parent (or any ancestor) is cancelled, whereas cancelling a
/// child token does not cancel its parent.
pub struct CancellationToken {
    inner: NonNull<TreeNode>,
}

// SAFETY: `TreeNode` is `Send + Sync`, and `CancellationToken` owns a
// `HANDLE_ONE` count keeping the handle group's `REF_ONE` alive.
unsafe impl Send for CancellationToken {}
// SAFETY: `TreeNode` is `Send + Sync`, and `CancellationToken` owns a
// `HANDLE_ONE` count keeping the handle group's `REF_ONE` alive.
unsafe impl Sync for CancellationToken {}
impl UnwindSafe for CancellationToken {}
impl RefUnwindSafe for CancellationToken {}

impl CancellationToken {
    #[inline(always)]
    fn node(&self) -> &TreeNode {
        // SAFETY: `self` owns a `HANDLE_ONE` count keeping `self.inner` alive.
        unsafe { self.inner.as_ref() }
    }
}

impl fmt::Debug for CancellationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancellationToken")
            .field("is_cancelled", &self.is_cancelled())
            .finish()
    }
}

impl Clone for CancellationToken {
    /// Creates a clone of the [`CancellationToken`] which will get cancelled
    /// whenever the current token gets cancelled, and vice versa.
    #[inline]
    fn clone(&self) -> Self {
        let prev = self.node().counts.fetch_add(HANDLE_ONE, Ordering::Relaxed);
        let handles = prev & HANDLE_MASK;
        debug_assert!(handles > 0, "cloned a CancellationToken with zero handles");
        if handles >= MAX_COUNT {
            std::process::abort();
        }
        Self { inner: self.inner }
    }
}

impl PartialEq for CancellationToken {
    /// Checks if two tokens refer to the same underlying cancellation node.
    ///
    /// Two tokens are equal if and only if one is a clone of the other (not for
    /// tokens in a parent-child relationship).
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

impl Eq for CancellationToken {}

impl Hash for CancellationToken {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.inner.as_ptr().hash(state);
    }
}

impl Drop for CancellationToken {
    #[inline]
    fn drop(&mut self) {
        let prev = self.node().counts.fetch_sub(HANDLE_ONE, Ordering::Release);
        if (prev & HANDLE_MASK) == 1 {
            if prev == (REF_ONE | HANDLE_ONE) {
                fence(Ordering::Acquire);
                // SAFETY: Sole remaining reference; `Acquire` fence
                // synchronizes with every prior `Release` decrement.
                unsafe { drop(Box::from_raw(self.inner.as_ptr())) };
            } else {
                drop_last_linked(self.inner);
            }
        }
    }
}

impl Default for CancellationToken {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl CancellationToken {
    /// Creates a new [`CancellationToken`] in the non-cancelled state.
    #[inline]
    pub fn new() -> Self {
        Self {
            inner: TreeNode::alloc(TreeNode::new(0)),
        }
    }

    /// Creates a [`CancellationToken`] which will get cancelled whenever the
    /// current token gets cancelled. Unlike a cloned [`CancellationToken`],
    /// cancelling a child token does not cancel the parent token.
    ///
    /// If the current token is already cancelled, the child token is returned
    /// in the cancelled state.
    #[inline]
    pub fn child_token(&self) -> Self {
        Self {
            inner: child_node(self.inner),
        }
    }

    /// Cancels this [`CancellationToken`] and all child tokens derived from it.
    ///
    /// Wakes all tasks currently waiting for cancellation.
    #[inline]
    pub fn cancel(&self) {
        let flags = &self.node().flags;
        let mut cur = flags.load(Ordering::Acquire);
        loop {
            if (cur & FLAG_CANCELLED) != 0 {
                return;
            }
            if (cur & FLAG_SERIALIZED) != 0 {
                cancel_slow(self.inner);
                return;
            }
            match flags.compare_exchange_weak(
                0,
                FLAG_CANCELLED,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Returns `true` if this [`CancellationToken`] has been cancelled.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        (self.node().flags.load(Ordering::Acquire) & FLAG_CANCELLED) != 0
    }

    /// Returns a [`Future`] that completes when cancellation is requested.
    ///
    /// Completes immediately if the token is already cancelled.
    ///
    /// # Cancellation safety
    ///
    /// This method is cancel safe.
    #[inline]
    pub fn cancelled(&self) -> WaitForCancellationFuture<'_> {
        WaitForCancellationFuture {
            token: self,
            stage: STAGE_INIT,
            waiter: Waiter::new(),
        }
    }

    /// Returns an owned `'static` [`Future`] that completes when cancellation
    /// is requested.
    ///
    /// Completes immediately if the token is already cancelled.
    ///
    /// # Cancellation safety
    ///
    /// This method is cancel safe.
    #[inline]
    pub fn cancelled_owned(self) -> WaitForCancellationFutureOwned {
        WaitForCancellationFutureOwned {
            token: self,
            stage: STAGE_INIT,
            waiter: Waiter::new(),
        }
    }

    /// Creates a [`DropGuard`] that cancels this token (and all its children)
    /// when dropped unless [`DropGuard::disarm`] is called.
    #[inline]
    pub fn drop_guard(self) -> DropGuard {
        DropGuard { inner: Some(self) }
    }

    /// Creates a [`DropGuardRef`] that cancels this token (and all its
    /// children) when dropped unless [`DropGuardRef::disarm`] is called.
    #[inline]
    pub fn drop_guard_ref(&self) -> DropGuardRef<'_> {
        DropGuardRef { inner: Some(self) }
    }

    /// Runs `fut` to completion and returns `Some(output)` unless this token is
    /// cancelled, in which case `fut` is dropped and `None` is returned.
    ///
    /// If the token is already cancelled on the first poll, this returns
    /// `None` without polling `fut`.
    /// On subsequent polls, if `fut` and cancellation become ready together,
    /// completion of `fut` takes precedence.
    #[inline]
    pub fn run_until_cancelled<F>(&self, fut: F) -> impl Future<Output = Option<F::Output>>
    where
        F: Future,
    {
        until_cancelled(self.cancelled(), fut)
    }

    /// Owned counterpart to [`CancellationToken::run_until_cancelled`].
    #[inline]
    pub fn run_until_cancelled_owned<F>(self, fut: F) -> impl Future<Output = Option<F::Output>>
    where
        F: Future,
    {
        until_cancelled(self.cancelled_owned(), fut)
    }
}

/// A [`Future`] resolved once its corresponding [`CancellationToken`] is
/// cancelled.
#[must_use = "futures do nothing unless polled"]
pub struct WaitForCancellationFuture<'a> {
    token: &'a CancellationToken,
    stage: u8,
    waiter: Waiter,
}

impl fmt::Debug for WaitForCancellationFuture<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WaitForCancellationFuture").finish()
    }
}

impl Future for WaitForCancellationFuture<'_> {
    type Output = ();

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: `self` is pinned; `waiter` is projected by raw pointer only.
        let this = unsafe { Pin::into_inner_unchecked(self) as *mut Self };
        // SAFETY: `this` is valid for the duration of `poll`.
        let waiter_ptr = unsafe { addr_of!((*this).waiter) }.cast_mut();
        // SAFETY: `waiter_ptr` points to the `waiter` field of live `this`.
        let waiter = unsafe { NonNull::new_unchecked(waiter_ptr) };
        // SAFETY: `token` is not pinned and disjoint from `stage` and `waiter`.
        let node = unsafe { (*this).token }.node();
        // SAFETY: `stage` is not pinned and disjoint from `token` and `waiter`.
        let stage = unsafe { &mut (*this).stage };
        // SAFETY: `waiter` is pinned inside `self` and unlinked in `Drop`.
        unsafe { poll_wait(node, stage, waiter, cx) }
    }
}

impl Drop for WaitForCancellationFuture<'_> {
    #[inline]
    fn drop(&mut self) {
        let waiter = NonNull::from(&self.waiter);
        // SAFETY: `self` was pinned before `stage` could transition to
        // `STAGE_PARKED`.
        unsafe { drop_wait(self.token.node(), self.stage, waiter) };
    }
}

/// An owned [`Future`] resolved once its [`CancellationToken`] is cancelled.
#[must_use = "futures do nothing unless polled"]
pub struct WaitForCancellationFutureOwned {
    token: CancellationToken,
    stage: u8,
    waiter: Waiter,
}

impl fmt::Debug for WaitForCancellationFutureOwned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WaitForCancellationFutureOwned").finish()
    }
}

impl Future for WaitForCancellationFutureOwned {
    type Output = ();

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: `self` is pinned; `waiter` is projected by raw pointer only.
        let this = unsafe { Pin::into_inner_unchecked(self) as *mut Self };
        // SAFETY: `this` is valid for the duration of `poll`.
        let waiter_ptr = unsafe { addr_of!((*this).waiter) }.cast_mut();
        // SAFETY: `waiter_ptr` points to the `waiter` field of live `this`.
        let waiter = unsafe { NonNull::new_unchecked(waiter_ptr) };
        // SAFETY: `token` is not pinned and disjoint from `stage` and `waiter`.
        let node = unsafe { &(*this).token }.node();
        // SAFETY: `stage` is not pinned and disjoint from `token` and `waiter`.
        let stage = unsafe { &mut (*this).stage };
        // SAFETY: `waiter` is pinned inside `self` and unlinked in `Drop`.
        unsafe { poll_wait(node, stage, waiter, cx) }
    }
}

impl Drop for WaitForCancellationFutureOwned {
    #[inline]
    fn drop(&mut self) {
        let waiter = NonNull::from(&self.waiter);
        // SAFETY: `Drop::drop` runs before `self.token` is dropped, so
        // `self.token.node()` is alive and `self.waiter` is unlinked before
        // `self.token` drops.
        unsafe { drop_wait(self.token.node(), self.stage, waiter) };
    }
}

trait CancellationWait: Future<Output = ()> {
    fn token(&self) -> &CancellationToken;
}

impl CancellationWait for WaitForCancellationFuture<'_> {
    #[inline]
    fn token(&self) -> &CancellationToken {
        self.token
    }
}

impl CancellationWait for WaitForCancellationFutureOwned {
    #[inline]
    fn token(&self) -> &CancellationToken {
        &self.token
    }
}

/// Work and waiter each occupy one slot from construction through completion.
/// Keep the waiter first so it unlinks before running the work's destructor.
struct RunUntilCancelled<C, F> {
    cancellation: C,
    future: F,
    started: bool,
}

#[inline]
fn until_cancelled<C: CancellationWait, F: Future>(
    cancellation: C,
    future: F,
) -> impl Future<Output = Option<F::Output>> {
    crate::future::complete(RunUntilCancelled {
        cancellation,
        future,
        started: false,
    })
}

impl<C: CancellationWait, F: Future> Future for RunUntilCancelled<C, F> {
    type Output = Option<F::Output>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: both futures are pinned with the wrapper and neither moves.
        let this = unsafe { self.get_unchecked_mut() };
        if !std::mem::replace(&mut this.started, true) && this.cancellation.token().is_cancelled() {
            return Poll::Ready(None);
        }
        // SAFETY: `future` is structurally pinned.
        let future = unsafe { Pin::new_unchecked(&mut this.future) };
        if let Poll::Ready(output) = future.poll(cx) {
            return Poll::Ready(Some(output));
        }
        // SAFETY: the waiter stays pinned until dropped and unlinked.
        let cancellation = unsafe { Pin::new_unchecked(&mut this.cancellation) };
        cancellation.poll(cx).map(|()| None)
    }
}

/// Wrapper around [`CancellationToken`] that cancels it on drop unless
/// [`DropGuard::disarm`] is called.
#[derive(Debug)]
pub struct DropGuard {
    inner: Option<CancellationToken>,
}

impl DropGuard {
    /// Returns a reference to the cancellation token wrapped by this guard.
    #[inline]
    pub fn token(&self) -> &CancellationToken {
        self.inner
            .as_ref()
            .expect("`inner` can only be None in DropGuard::drop")
    }

    /// Consumes the guard and returns the wrapped token without cancelling it.
    #[inline]
    pub fn disarm(mut self) -> CancellationToken {
        self.inner
            .take()
            .expect("`inner` can only be None in DropGuard::drop")
    }
}

impl Drop for DropGuard {
    #[inline]
    fn drop(&mut self) {
        if let Some(inner) = &self.inner {
            inner.cancel();
        }
    }
}

/// Borrowed wrapper around [`CancellationToken`] that cancels it on drop unless
/// [`DropGuardRef::disarm`] is called.
#[derive(Debug)]
pub struct DropGuardRef<'a> {
    inner: Option<&'a CancellationToken>,
}

impl<'a> DropGuardRef<'a> {
    /// Returns a reference to the cancellation token wrapped by this guard.
    #[inline]
    pub fn token(&self) -> &CancellationToken {
        self.inner
            .as_ref()
            .expect("`inner` can only be None in DropGuardRef::drop")
    }

    /// Consumes the guard and returns the wrapped token reference without
    /// cancelling it.
    #[inline]
    pub fn disarm(mut self) -> &'a CancellationToken {
        self.inner
            .take()
            .expect("`inner` can only be None in DropGuardRef::drop")
    }
}

impl Drop for DropGuardRef<'_> {
    #[inline]
    fn drop(&mut self) {
        if let Some(inner) = self.inner {
            inner.cancel();
        }
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom)))]
mod tests;
