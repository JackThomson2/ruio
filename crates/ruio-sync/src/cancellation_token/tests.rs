use std::cell::Cell;
use std::collections::HashSet;
use std::future::Future;
use std::marker::PhantomPinned;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use super::{
    CancellationToken, DropGuard, DropGuardRef, TreeNode, WaitForCancellationFuture,
    WaitForCancellationFutureOwned,
};

struct CountingWaker(AtomicUsize);

impl Wake for CountingWaker {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn counting_waker() -> (Arc<CountingWaker>, Waker) {
    let counter = Arc::new(CountingWaker(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&counter));
    (counter, waker)
}

#[test]
fn trait_bounds_and_compact_layout() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_unwind_safe<T: UnwindSafe + RefUnwindSafe>() {}

    assert_send_sync::<CancellationToken>();
    assert_send_sync::<DropGuard>();
    assert_send_sync::<DropGuardRef<'_>>();
    assert_send_sync::<WaitForCancellationFuture<'_>>();
    assert_send_sync::<WaitForCancellationFutureOwned>();

    assert_unwind_safe::<CancellationToken>();
    assert_unwind_safe::<DropGuard>();
    assert_unwind_safe::<DropGuardRef<'_>>();

    assert_eq!(
        std::mem::size_of::<CancellationToken>(),
        std::mem::size_of::<usize>()
    );
    assert_eq!(
        std::mem::size_of::<DropGuard>(),
        std::mem::size_of::<usize>()
    );
    assert_eq!(
        std::mem::size_of::<DropGuardRef<'_>>(),
        std::mem::size_of::<usize>()
    );
    #[cfg(target_pointer_width = "64")]
    {
        assert_eq!(std::mem::size_of::<TreeNode>(), 64);
        assert_eq!(std::mem::size_of::<WaitForCancellationFuture<'_>>(), 56);
        assert_eq!(std::mem::size_of::<WaitForCancellationFutureOwned>(), 56);
    }
}

#[test]
fn basic_cancel_clone_eq_hash_and_debug() {
    let token = CancellationToken::default();
    assert!(!token.is_cancelled());
    assert_eq!(
        format!("{token:?}"),
        "CancellationToken { is_cancelled: false }"
    );

    let clone = token.clone();
    let other = CancellationToken::new();
    let child = token.child_token();

    assert_eq!(token, clone);
    assert_ne!(token, other);
    assert_ne!(token, child);

    #[allow(clippy::mutable_key_type)]
    let mut set = HashSet::new();
    assert!(set.insert(token.clone()));
    assert!(!set.insert(clone.clone()));
    assert!(set.insert(other.clone()));
    assert!(set.insert(child.clone()));
    assert_eq!(set.len(), 3);

    clone.cancel();
    clone.cancel(); // idempotent
    assert!(token.is_cancelled());
    assert!(clone.is_cancelled());
    assert!(child.is_cancelled());
    assert!(!other.is_cancelled());
    assert_eq!(
        format!("{token:?}"),
        "CancellationToken { is_cancelled: true }"
    );

    // Independent children created from an already-cancelled token are distinct.
    let c1 = token.child_token();
    let c2 = token.child_token();
    assert!(c1.is_cancelled());
    assert!(c2.is_cancelled());
    assert_ne!(c1, c2);
    assert_ne!(c1, token);

    let fut = token.cancelled();
    assert_eq!(format!("{fut:?}"), "WaitForCancellationFuture");
    drop(fut);
    let owned = c1.cancelled_owned();
    assert_eq!(format!("{owned:?}"), "WaitForCancellationFutureOwned");
    drop(owned);
}

#[test]
fn drop_guard_and_drop_guard_ref() {
    let token = CancellationToken::new();
    let child = token.child_token();
    {
        let guard = token.clone().drop_guard();
        assert_eq!(guard.token(), &token);
        assert!(!token.is_cancelled());
        let recovered = guard.disarm();
        assert_eq!(recovered, token);
    }
    assert!(!token.is_cancelled());
    assert!(!child.is_cancelled());

    {
        let guard = token.drop_guard_ref();
        assert_eq!(guard.token(), &token);
        let recovered = guard.disarm();
        assert_eq!(recovered, &token);
    }
    assert!(!token.is_cancelled());

    {
        let _guard = token.drop_guard_ref();
        assert!(!token.is_cancelled());
    }
    assert!(token.is_cancelled());
    assert!(child.is_cancelled());

    let token2 = CancellationToken::new();
    let child2 = token2.child_token();
    {
        let _guard = token2.clone().drop_guard();
    }
    assert!(token2.is_cancelled());
    assert!(child2.is_cancelled());
}

#[test]
fn child_cancel_does_not_cancel_parent_or_sibling() {
    let parent = CancellationToken::new();
    let child1 = parent.child_token();
    let child2 = parent.child_token();
    let grandchild1 = child1.child_token();

    child1.cancel();
    assert!(child1.is_cancelled());
    assert!(grandchild1.is_cancelled());
    assert!(!parent.is_cancelled());
    assert!(!child2.is_cancelled());

    parent.cancel();
    assert!(parent.is_cancelled());
    assert!(child2.is_cancelled());
}

#[test]
fn deep_hierarchy_reparenting_and_root_disconnect() {
    // 4-level tree exercises non-leaf grandchild adoption on cancel.
    let root = CancellationToken::new();
    let l1 = root.child_token();
    let l2 = l1.child_token();
    let l3 = l2.child_token();
    let l4 = l3.child_token();

    // Drop an intermediate node (`l2`): `l3` and `l4` must stay linked to `l1`.
    drop(l2);
    assert!(!root.is_cancelled());
    assert!(!l3.is_cancelled());
    assert!(!l4.is_cancelled());

    root.cancel();
    assert!(root.is_cancelled());
    assert!(l1.is_cancelled());
    assert!(l3.is_cancelled());
    assert!(l4.is_cancelled());

    // Dropping the root disconnects children cleanly without cancelling them.
    let root2 = CancellationToken::new();
    let c1 = root2.child_token();
    let c2 = root2.child_token();
    drop(root2);
    assert!(!c1.is_cancelled());
    assert!(!c2.is_cancelled());
    c1.cancel();
    assert!(c1.is_cancelled());
    assert!(!c2.is_cancelled());
}

#[test]
fn many_children_arbitrary_drop_order_and_shrink() {
    let parent = CancellationToken::new();
    let mut children: Vec<CancellationToken> = (0..128).map(|_| parent.child_token()).collect();

    // Drop every even-indexed child (exercises swap-remove replacement updates).
    for idx in (0..children.len()).rev().step_by(2) {
        children.remove(idx);
    }
    // Drop from the front until only 4 remain (exercises shrink_to floor).
    while children.len() > 4 {
        children.remove(0);
    }
    for c in &children {
        assert!(!c.is_cancelled());
    }

    parent.cancel();
    for c in &children {
        assert!(c.is_cancelled());
    }
}

#[test]
fn manual_poll_ready_repoll_waker_swap_and_drop_cleanup() {
    // Already cancelled completes on first poll and stays fused.
    let done = CancellationToken::new();
    done.cancel();
    let (cw, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let mut fut = pin!(done.cancelled());
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(()));
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(()));
    assert_eq!(cw.0.load(Ordering::Relaxed), 0);

    // Same-waker re-poll and waker replacement while parked.
    let token = CancellationToken::new();
    let (cw1, waker1) = counting_waker();
    let (cw2, waker2) = counting_waker();
    let mut cx1 = Context::from_waker(&waker1);
    let mut cx2 = Context::from_waker(&waker2);

    let mut fut = pin!(token.cancelled());
    assert_eq!(fut.as_mut().poll(&mut cx1), Poll::Pending);
    // Same waker re-poll fast path.
    assert_eq!(fut.as_mut().poll(&mut cx1), Poll::Pending);
    // Swap to waker2.
    assert_eq!(fut.as_mut().poll(&mut cx2), Poll::Pending);

    token.cancel();
    assert_eq!(cw1.0.load(Ordering::Relaxed), 0);
    assert_eq!(cw2.0.load(Ordering::Relaxed), 1);
    assert_eq!(fut.as_mut().poll(&mut cx2), Poll::Ready(()));

    // Drop the last parked future before cancel; there is no waker left to call.
    let token2 = CancellationToken::new();
    let (cw3, waker3) = counting_waker();
    let mut cx3 = Context::from_waker(&waker3);
    {
        let mut parked = pin!(token2.cancelled());
        assert_eq!(parked.as_mut().poll(&mut cx3), Poll::Pending);
    }
    token2.cancel();
    assert!(token2.is_cancelled());
    assert_eq!(cw3.0.load(Ordering::Relaxed), 0);

    // Drop woken future without re-polling (lock-free woken-drop fast path).
    let token3 = CancellationToken::new();
    let (cw4, waker4) = counting_waker();
    let mut cx4 = Context::from_waker(&waker4);
    {
        let mut parked = pin!(token3.cancelled());
        assert_eq!(parked.as_mut().poll(&mut cx4), Poll::Pending);
        token3.cancel();
        assert_eq!(cw4.0.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn cancelled_owned_keeps_tree_link_alive() {
    let parent = CancellationToken::new();
    let child = parent.child_token();
    let (cw, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);

    // Moving `child` into `cancelled_owned()` must keep `handles >= 1` so
    // `parent.cancel()` still propagates to the owned future.
    let mut fut = pin!(child.cancelled_owned());
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);

    parent.cancel();
    assert_eq!(cw.0.load(Ordering::Relaxed), 1);
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(()));
}

#[test]
fn run_until_cancelled_stores_work_once() {
    struct Work<const N: usize>([u8; N]);

    impl<const N: usize> Future for Work<N> {
        type Output = u8;

        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<u8> {
            Poll::Ready(self.0[0])
        }
    }

    let token = CancellationToken::new();
    let small = token.run_until_cancelled(Work([0; 1]));
    let large = token.run_until_cancelled(Work([0; 1025]));
    assert_eq!(size_of_val(&large), size_of_val(&small) + 1024);

    let small = CancellationToken::new().run_until_cancelled_owned(Work([0; 1]));
    let large = CancellationToken::new().run_until_cancelled_owned(Work([0; 1025]));
    assert_eq!(size_of_val(&large), size_of_val(&small) + 1024);
}

#[test]
fn run_until_cancelled_bias() {
    // Cancellation after construction but before the first poll skips work.
    let cancelled = CancellationToken::new();
    let polled = Arc::new(AtomicBool::new(false));
    let polled_clone = Arc::clone(&polled);
    let (_, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let mut run = pin!(cancelled.run_until_cancelled(async move {
        polled_clone.store(true, Ordering::Relaxed);
        42
    }));
    cancelled.cancel();
    assert_eq!(run.as_mut().poll(&mut cx), Poll::Ready(None));
    assert!(!polled.load(Ordering::Relaxed));

    // Biased toward future completion when both become ready on a subsequent poll.
    struct ReadyAfterOnce {
        ready: Arc<AtomicBool>,
    }
    impl Future for ReadyAfterOnce {
        type Output = usize;
        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<usize> {
            if self.ready.load(Ordering::Acquire) {
                Poll::Ready(7)
            } else {
                Poll::Pending
            }
        }
    }

    let token = CancellationToken::new();
    let ready = Arc::new(AtomicBool::new(false));
    let mut run = pin!(token.run_until_cancelled(ReadyAfterOnce {
        ready: Arc::clone(&ready),
    }));
    assert_eq!(run.as_mut().poll(&mut cx), Poll::Pending);

    // Cancel token AND mark inner future ready before next poll -> Some(7)!
    token.cancel();
    ready.store(true, Ordering::Release);
    assert_eq!(run.as_mut().poll(&mut cx), Poll::Ready(Some(7)));

    // Pending future cancelled mid-flight returns None.
    let token2 = CancellationToken::new();
    let mut run2 = pin!(
        token2
            .clone()
            .run_until_cancelled_owned(std::future::pending::<usize>())
    );
    assert_eq!(run2.as_mut().poll(&mut cx), Poll::Pending);
    token2.cancel();
    assert_eq!(run2.as_mut().poll(&mut cx), Poll::Ready(None));
}

#[test]
fn run_until_cancelled_owned_retires_both_halves() {
    struct Work<'a> {
        first_poll: Cell<Option<*const Self>>,
        dropped: &'a Cell<bool>,
        panic_on_ready: bool,
        _pin: PhantomPinned,
    }

    impl Future for Work<'_> {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            let addr = std::ptr::from_ref(&*self);
            match self.first_poll.replace(Some(addr)) {
                None => Poll::Pending,
                Some(first) => {
                    assert_eq!(addr, first);
                    assert!(!self.panic_on_ready, "work panicked");
                    Poll::Ready(())
                }
            }
        }
    }

    impl Drop for Work<'_> {
        fn drop(&mut self) {
            assert_eq!(self.first_poll.get(), Some(std::ptr::from_ref(self)));
            self.dropped.set(true);
        }
    }

    for panic_on_ready in [false, true] {
        let parent = CancellationToken::new();
        let dropped = Cell::new(false);
        let mut run = pin!(parent.child_token().run_until_cancelled_owned(Work {
            first_poll: Cell::new(None),
            dropped: &dropped,
            panic_on_ready,
            _pin: PhantomPinned,
        }));
        let (counter, waker) = counting_waker();
        let mut cx = Context::from_waker(&waker);
        assert_eq!(run.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(Arc::strong_count(&counter), 3);

        if panic_on_ready {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                run.as_mut().poll(&mut cx)
            }));
            assert!(result.is_err());
        } else {
            assert_eq!(run.as_mut().poll(&mut cx), Poll::Ready(Some(())));
        }
        // The still-live wrapper no longer owns the work, waiter, or child.
        assert!(dropped.get());
        assert_eq!(Arc::strong_count(&counter), 2);
        assert!(parent.node().lock().children.is_empty());
    }
}

#[test]
fn concurrent_tree_mutations_and_cancel_deadlock_free() {
    for round in 0..crate::test_rt::repetitions(200, 2) {
        let root = CancellationToken::new();
        let branches: Vec<CancellationToken> = (0..4).map(|_| root.child_token()).collect();
        let leaves: Vec<CancellationToken> = branches
            .iter()
            .flat_map(|b| (0..4).map(|_| b.child_token()))
            .collect();

        thread::scope(|s| {
            // Thread 0: spawns grandchildren & drops intermediate branches concurrently.
            let b0 = branches[0].clone();
            let b1 = branches[1].clone();
            s.spawn(move || {
                let mut tmp = Vec::with_capacity(16);
                for _ in 0..16 {
                    tmp.push(b0.child_token());
                    tmp.push(b1.child_token());
                }
                drop(b0);
                drop(b1);
                drop(tmp);
            });

            // Thread 1: cancels one branch and clones/drops siblings.
            let b2 = branches[2].clone();
            let b3 = branches[3].clone();
            s.spawn(move || {
                let g = b2.child_token();
                let _gg = g.child_token();
                b2.cancel();
                for _ in 0..16 {
                    let c = b3.clone();
                    let _ = c.is_cancelled();
                }
            });

            // Thread 2: observes `root.is_cancelled() => all leaves cancelled`.
            let root_obs = root.clone();
            let leaves_obs = leaves.clone();
            s.spawn(move || {
                for _ in 0..64 {
                    if root_obs.is_cancelled() {
                        for leaf in &leaves_obs {
                            assert!(
                                leaf.is_cancelled(),
                                "round {round}: root cancelled before descendant"
                            );
                        }
                        break;
                    }
                    thread::yield_now();
                }
            });

            // Thread 3: cancels root while tree is mutating.
            let root_cancel = root.clone();
            s.spawn(move || {
                if round % 2 == 0 {
                    thread::yield_now();
                }
                root_cancel.cancel();
            });

            // Drop caller's branch handles mid-flight to trigger reparenting races.
            drop(branches);
        });

        assert!(root.is_cancelled());
        for leaf in &leaves {
            assert!(leaf.is_cancelled());
        }
    }
}

#[test]
fn async_multi_worker_fanout_and_cancel_safety() {
    crate::test_rt::block_on_mt(4, async {
        for round in 0..crate::test_rt::repetitions(100, 3) {
            let root = CancellationToken::new();
            let woken = Arc::new(AtomicUsize::new(0));
            let mut handles = Vec::with_capacity(24);

            for i in 0..16 {
                let child = root.child_token();
                let target = if i % 3 == 0 {
                    child.child_token()
                } else {
                    child
                };
                let woken_c = Arc::clone(&woken);
                handles.push(tokio::spawn(async move {
                    if i % 2 == 0 {
                        target.cancelled().await;
                        assert!(target.is_cancelled());
                    } else {
                        target.cancelled_owned().await;
                    }
                    woken_c.fetch_add(1, Ordering::Relaxed);
                }));
            }

            // Also spawn tasks that race `cancelled()` against an immediate yield
            // so parked waiters are dropped concurrently with `root.cancel()`.
            for _ in 0..8 {
                let child = root.child_token();
                handles.push(tokio::spawn(async move {
                    let _ =
                        crate::test_rt::race_biased(child.cancelled(), tokio::task::yield_now())
                            .await;
                }));
            }

            if round % 3 == 0 {
                tokio::task::yield_now().await;
            }
            root.cancel();

            for h in handles {
                h.await.expect("task panicked");
            }
            assert_eq!(woken.load(Ordering::Relaxed), 16);
        }
    });
}
