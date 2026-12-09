use std::future::Future;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

use super::{
    TaskTracker, TaskTrackerInner, TaskTrackerToken, TaskTrackerWaitFuture, TrackedFuture,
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
fn trait_bounds_layout_tokens_and_close_reopen() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_unwind_safe<T: UnwindSafe + RefUnwindSafe>() {}

    assert_send_sync::<TaskTracker>();
    assert_send_sync::<TaskTrackerToken>();
    assert_send_sync::<TaskTrackerWaitFuture<'_>>();
    assert_send_sync::<TrackedFuture<std::future::Ready<()>>>();
    assert_unwind_safe::<TaskTracker>();

    assert_eq!(
        std::mem::size_of::<TaskTracker>(),
        std::mem::size_of::<usize>()
    );
    assert_eq!(
        std::mem::size_of::<TaskTrackerToken>(),
        std::mem::size_of::<usize>()
    );
    #[cfg(target_pointer_width = "64")]
    {
        assert_eq!(std::mem::size_of::<TaskTrackerInner>(), 40);
        assert_eq!(std::mem::size_of::<TaskTrackerWaitFuture<'_>>(), 64);
    }

    let tracker = TaskTracker::default();
    let clone = tracker.clone();
    let other = TaskTracker::new();
    assert!(TaskTracker::ptr_eq(&tracker, &clone));
    assert!(!TaskTracker::ptr_eq(&tracker, &other));
    assert!(tracker.is_empty());
    assert_eq!(tracker.len(), 0);
    assert!(!tracker.is_closed());

    let tok1 = tracker.token();
    let tok2 = tok1.clone();
    assert!(TaskTracker::ptr_eq(tok1.task_tracker(), &tracker));
    assert_eq!(tracker.len(), 2);
    assert!(!tracker.is_empty());
    let _ = format!("{tracker:?} {tok1:?}");

    assert!(tracker.close());
    assert!(!tracker.close());
    assert!(tracker.is_closed());

    assert!(tracker.reopen());
    assert!(!tracker.reopen());
    assert!(!tracker.is_closed());

    let mut cx = Context::from_waker(Waker::noop());
    let mut w = pin!(tracker.wait());
    let _ = format!("{w:?}");
    assert!(w.as_mut().poll(&mut cx).is_pending());

    drop(tok1);
    assert_eq!(tracker.len(), 1);
    assert!(w.as_mut().poll(&mut cx).is_pending());

    tracker.close();
    assert!(w.as_mut().poll(&mut cx).is_pending());

    drop(tok2);
    assert_eq!(tracker.len(), 0);
    assert_eq!(w.as_mut().poll(&mut cx), Poll::Ready(()));
    assert_eq!(w.as_mut().poll(&mut cx), Poll::Ready(()));
}

#[test]
fn token_outliving_all_tracker_handles_deallocates_cleanly() {
    // Open tracker dropped before last token (hits fast CAS dealloc path).
    let tracker = TaskTracker::new();
    let tok = tracker.token();
    drop(tracker);
    assert_eq!(tok.task_tracker().len(), 1);
    drop(tok);

    // Closed tracker dropped before last token (hits slow path dealloc).
    let tracker = TaskTracker::new();
    let tok = tracker.token();
    tracker.close();
    drop(tracker);
    assert!(tok.task_tracker().is_closed());
    drop(tok);
}

#[test]
fn wait_is_aba_resistant_across_reopen() {
    let tracker = TaskTracker::new();
    let tok = tracker.token();

    // Create wait future before the brief closed+empty window.
    let mut cx = Context::from_waker(Waker::noop());
    let mut wait = pin!(tracker.wait());

    tracker.close();
    drop(tok); // Briefly closed & empty -> bumps epoch.

    // Reopen and add a new task before `wait` is ever polled!
    tracker.reopen();
    let _tok2 = tracker.token();

    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(()));
}

#[test]
fn manual_poll_waker_swap_and_drop_cleanup() {
    // Already closed and empty completes immediately without waking.
    let done = TaskTracker::new();
    done.close();
    let (cw0, w0) = counting_waker();
    let mut cx0 = Context::from_waker(&w0);
    let mut fut0 = pin!(done.wait());
    assert_eq!(fut0.as_mut().poll(&mut cx0), Poll::Ready(()));
    assert_eq!(cw0.0.load(Ordering::Relaxed), 0);

    // Same-waker re-poll and waker replacement while parked.
    let tracker = TaskTracker::new();
    let tok = tracker.token();
    let (cw1, w1) = counting_waker();
    let (cw2, w2) = counting_waker();
    let mut cx1 = Context::from_waker(&w1);
    let mut cx2 = Context::from_waker(&w2);

    let mut fut = pin!(tracker.wait());
    assert!(fut.as_mut().poll(&mut cx1).is_pending());
    assert!(fut.as_mut().poll(&mut cx1).is_pending());
    assert!(fut.as_mut().poll(&mut cx2).is_pending());

    tracker.close();
    drop(tok);
    assert_eq!(cw1.0.load(Ordering::Relaxed), 0);
    assert_eq!(cw2.0.load(Ordering::Relaxed), 1);
    assert_eq!(fut.as_mut().poll(&mut cx2), Poll::Ready(()));

    // Dropping a parked waiter unlinks cleanly and clears HAS_WAITERS.
    let tracker2 = TaskTracker::new();
    let tok2 = tracker2.token();
    let (cw3, w3) = counting_waker();
    let mut cx3 = Context::from_waker(&w3);
    {
        let mut parked = pin!(tracker2.wait());
        assert!(parked.as_mut().poll(&mut cx3).is_pending());
    }
    tracker2.close();
    drop(tok2);
    assert_eq!(cw3.0.load(Ordering::Relaxed), 0);

    // Dropping a woken waiter without re-polling does not double-drop waker.
    let tracker3 = TaskTracker::new();
    let tok3 = tracker3.token();
    let (cw4, w4) = counting_waker();
    let mut cx4 = Context::from_waker(&w4);
    {
        let mut parked = pin!(tracker3.wait());
        assert!(parked.as_mut().poll(&mut cx4).is_pending());
        tracker3.close();
        drop(tok3);
        assert_eq!(cw4.0.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn track_future_stays_tracked_until_dropped() {
    let tracker = TaskTracker::new();
    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut tracked = pin!(tracker.track_future(std::future::ready(99usize)));
        assert_eq!(tracker.len(), 1);
        assert_eq!(tracked.as_mut().poll(&mut cx), Poll::Ready(99));
        // Still tracked until `tracked` is dropped!
        assert_eq!(tracker.len(), 1);
        let _ = format!("{tracked:?}");
    }
    assert!(tracker.is_empty());
}

#[test]
fn concurrent_tokens_close_reopen_and_handle_drops() {
    for _ in 0..crate::test_rt::repetitions(100, 2) {
        let tracker = TaskTracker::new();
        thread::scope(|s| {
            for t in 0..4 {
                let tr = tracker.clone();
                s.spawn(move || {
                    for i in 0..128 {
                        let tok = tr.token();
                        if (i + t) % 3 == 0 {
                            let tok2 = tok.clone();
                            drop(tok2);
                        }
                        if i % 17 == 0 {
                            tr.close();
                            tr.reopen();
                        }
                        drop(tok);
                    }
                });
            }
        });
        assert!(tracker.is_empty());
    }
}

#[test]
fn spawn_spawn_blocking_and_concurrent_wait() {
    crate::test_rt::block_on_mt(4, async {
        let tracker = TaskTracker::new();
        let done = Arc::new(AtomicUsize::new(0));
        let handle = tokio::runtime::Handle::current();

        for i in 0..32 {
            let done_c = Arc::clone(&done);
            if i % 4 == 0 {
                drop(tokio::spawn(tracker.track_future(async move {
                    tokio::task::yield_now().await;
                    done_c.fetch_add(1, Ordering::Relaxed);
                })));
            } else if i % 4 == 1 {
                drop(handle.spawn(tracker.track_future(async move {
                    tokio::task::yield_now().await;
                    done_c.fetch_add(1, Ordering::Relaxed);
                })));
            } else if i % 4 == 2 {
                let token = tracker.token();
                drop(tokio::task::spawn_blocking(move || {
                    done_c.fetch_add(1, Ordering::Relaxed);
                    drop(token);
                }));
            } else {
                let token = tracker.token();
                drop(handle.spawn_blocking(move || {
                    done_c.fetch_add(1, Ordering::Relaxed);
                    drop(token);
                }));
            }
        }

        // Also race a cancel-safe wait future dropped via race_biased.
        let cancel_wait = {
            let tr = tracker.clone();
            tokio::spawn(async move {
                let _ = crate::test_rt::race_biased(tr.wait(), tokio::task::yield_now()).await;
            })
        };

        tracker.close();
        let w1 = tracker.wait();
        let w2 = tracker.wait();
        let ((), ()) = crate::test_rt::join_biased(w1, w2).await;
        cancel_wait.await.unwrap();

        assert!(tracker.is_empty());
        assert_eq!(done.load(Ordering::Relaxed), 32);
    });
}
