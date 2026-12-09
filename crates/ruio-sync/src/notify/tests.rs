use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use tokio::task::JoinSet;

use super::*;

#[derive(Default)]
struct WakeCounter(AtomicUsize);
impl Wake for WakeCounter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn marker_traits_and_const_new() {
    static STATIC_NOTIFY: Notify = Notify::const_new();
    STATIC_NOTIFY.notify_one();

    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Notify>();
    assert_send_sync::<Notified<'_>>();
    assert_send_sync::<OwnedNotified>();
}

#[test]
fn stored_permit_coalesces_and_is_consumed_once() {
    let n = Notify::new();
    n.notify_one();
    n.notify_one();

    let w = Waker::from(Arc::new(WakeCounter::default()));
    let mut cx = Context::from_waker(&w);

    let mut f1 = pin!(n.notified());
    assert_eq!(f1.as_mut().poll(&mut cx), Poll::Ready(()));
    // Fused: polling again still returns Ready.
    assert_eq!(f1.as_mut().poll(&mut cx), Poll::Ready(()));

    let mut f2 = pin!(n.notified());
    assert_eq!(f2.as_mut().poll(&mut cx), Poll::Pending);
}

#[test]
fn fifo_lifo_and_cancelled_permit_forwarding() {
    let n = Notify::new();
    let w1 = Arc::new(WakeCounter::default());
    let w2 = Arc::new(WakeCounter::default());
    let w3 = Arc::new(WakeCounter::default());
    let wk1 = Waker::from(w1.clone());
    let wk2 = Waker::from(w2.clone());
    let wk3 = Waker::from(w3.clone());

    {
        let mut f1 = Box::pin(n.notified());
        let mut f2 = Box::pin(n.notified());
        let mut f3 = Box::pin(n.notified());
        assert_eq!(
            f1.as_mut().poll(&mut Context::from_waker(&wk1)),
            Poll::Pending
        );
        assert_eq!(
            f2.as_mut().poll(&mut Context::from_waker(&wk2)),
            Poll::Pending
        );
        assert_eq!(
            f3.as_mut().poll(&mut Context::from_waker(&wk3)),
            Poll::Pending
        );

        // FIFO wakes f1 first.
        n.notify_one();
        assert_eq!(w1.0.load(Ordering::Relaxed), 1);
        assert_eq!(w2.0.load(Ordering::Relaxed), 0);
        assert_eq!(w3.0.load(Ordering::Relaxed), 0);

        // Drop f1 WITHOUT polling -> forwards FIFO permit to f2!
        drop(f1);
        assert_eq!(w2.0.load(Ordering::Relaxed), 1);
        assert_eq!(w3.0.load(Ordering::Relaxed), 0);
        assert_eq!(
            f2.as_mut().poll(&mut Context::from_waker(&wk2)),
            Poll::Ready(())
        );

        // LIFO wakes f3.
        let mut f4 = Box::pin(n.notified());
        let w4 = Arc::new(WakeCounter::default());
        let wk4 = Waker::from(w4.clone());
        assert_eq!(
            f4.as_mut().poll(&mut Context::from_waker(&wk4)),
            Poll::Pending
        );
        n.notify_last();
        assert_eq!(w4.0.load(Ordering::Relaxed), 1);
        assert_eq!(w3.0.load(Ordering::Relaxed), 0);
        // Drop f4 without polling -> forwards LIFO permit to f3!
        drop(f4);
        assert_eq!(w3.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            f3.as_mut().poll(&mut Context::from_waker(&wk3)),
            Poll::Ready(())
        );
    }

    // Forwarded permit with no remaining waiters stores a permit for the next caller.
    {
        let mut f = Box::pin(n.notified());
        assert_eq!(
            f.as_mut().poll(&mut Context::from_waker(&wk1)),
            Poll::Pending
        );
        n.notify_one();
        drop(f);
    }
    let mut next = pin!(n.notified());
    assert!(next.as_mut().enable());
}

#[test]
fn enable_registers_before_first_poll_and_updates_waker() {
    let n = Notify::new();
    let mut f1 = pin!(n.notified());
    let mut f2 = pin!(n.notified());
    assert!(!f1.as_mut().enable());
    assert!(!f1.as_mut().enable()); // idempotent
    assert!(!f2.as_mut().enable());

    // Two notify_one calls wake both enabled futures instead of coalescing.
    n.notify_one();
    n.notify_one();
    let w = Waker::from(Arc::new(WakeCounter::default()));
    let mut cx = Context::from_waker(&w);
    assert_eq!(f1.as_mut().poll(&mut cx), Poll::Ready(()));
    assert_eq!(f2.as_mut().poll(&mut cx), Poll::Ready(()));

    // Enable followed by poll registers a waker, then waker replacement drops old one.
    let mut f3 = pin!(n.notified());
    assert!(!f3.as_mut().enable());
    let old = Arc::new(WakeCounter::default());
    let cur = Arc::new(WakeCounter::default());
    let ow = Waker::from(old.clone());
    let cw = Waker::from(cur.clone());
    assert_eq!(
        f3.as_mut().poll(&mut Context::from_waker(&ow)),
        Poll::Pending
    );
    assert_eq!(Arc::strong_count(&old), 3);
    // Same-waker re-poll does not clone.
    assert_eq!(
        f3.as_mut().poll(&mut Context::from_waker(&ow)),
        Poll::Pending
    );
    assert_eq!(Arc::strong_count(&old), 3);
    // Replacement drops old immediately.
    assert_eq!(
        f3.as_mut().poll(&mut Context::from_waker(&cw)),
        Poll::Pending
    );
    assert_eq!(Arc::strong_count(&old), 2);
    assert_eq!(Arc::strong_count(&cur), 3);
    n.notify_one();
    assert_eq!(old.0.load(Ordering::Relaxed), 0);
    assert_eq!(cur.0.load(Ordering::Relaxed), 1);
    assert_eq!(Arc::strong_count(&cur), 2);
    assert_eq!(
        f3.as_mut().poll(&mut Context::from_waker(&cw)),
        Poll::Ready(())
    );
}

#[test]
fn notify_waiters_wakes_unpolled_preserves_permit_and_overflows_inline_batch() {
    let n = Notify::new();
    // The increment wraps the generation without carrying into the queue
    // bit or consuming the pre-existing permit.
    n.state.store(!ST_MASK, Ordering::Relaxed);
    n.notify_one();
    let mut unpolled = pin!(n.notified());
    n.notify_waiters();
    let w = Waker::from(Arc::new(WakeCounter::default()));
    let mut cx = Context::from_waker(&w);
    // `unpolled` sees the notify_waiters generation bump, leaving the stored permit!
    assert_eq!(unpolled.as_mut().poll(&mut cx), Poll::Ready(()));
    let mut after = pin!(n.notified());
    assert_eq!(after.as_mut().poll(&mut cx), Poll::Ready(()));
    // Permit is now gone.
    {
        let mut empty = pin!(n.notified());
        assert_eq!(empty.as_mut().poll(&mut cx), Poll::Pending);
    }

    // Wake 48 waiters (> 32 inline WakeBatch capacity) + owned waiters.
    let arc_n = Arc::new(Notify::new());
    arc_n.state.store(!ST_MASK, Ordering::Relaxed);
    let mut counters = Vec::new();
    let mut futs = Vec::new();
    for i in 0..48usize {
        let c = Arc::new(WakeCounter::default());
        let wk = Waker::from(c.clone());
        let mut f = Box::pin(arc_n.clone().notified_owned());
        if i.is_multiple_of(2) {
            assert!(!f.as_mut().enable());
        }
        assert_eq!(
            f.as_mut().poll(&mut Context::from_waker(&wk)),
            Poll::Pending
        );
        counters.push(c);
        futs.push(f);
    }
    arc_n.notify_waiters();
    assert_eq!(arc_n.state.load(Ordering::Relaxed), ST_EMPTY);
    for (i, (c, mut f)) in counters.into_iter().zip(futs).enumerate() {
        assert_eq!(c.0.load(Ordering::Relaxed), 1, "waiter {i} missed wake");
        if i.is_multiple_of(3) {
            // Drop without re-polling (lock-free NOTIF_ALL drop path).
            drop(f);
        } else {
            assert_eq!(f.as_mut().poll(&mut cx), Poll::Ready(()));
        }
    }
}

#[test]
fn concurrent_notify_stress_never_stalls_or_leaks() {
    crate::test_rt::block_on_mt(4, async {
        let n = Arc::new(Notify::new());
        let received = Arc::new(AtomicUsize::new(0));
        let target = crate::test_rt::repetitions(2_000usize, 32);
        let mut tasks = JoinSet::new();

        for _ in 0..4 {
            let (n, received) = (n.clone(), received.clone());
            tasks.spawn(async move {
                loop {
                    let mut f = pin!(n.notified());
                    f.as_mut().enable();
                    if received.load(Ordering::Acquire) >= target {
                        break;
                    }
                    f.await;
                    if received.fetch_add(1, Ordering::AcqRel) + 1 >= target {
                        n.notify_waiters();
                        break;
                    }
                }
            });
        }

        let prod = {
            let (n, received) = (n.clone(), received.clone());
            tokio::spawn(async move {
                let mut i = 0usize;
                while received.load(Ordering::Acquire) < target {
                    if i.is_multiple_of(17) {
                        n.notify_waiters();
                    } else if i.is_multiple_of(5) {
                        n.notify_last();
                    } else {
                        n.notify_one();
                    }
                    i += 1;
                    if i.is_multiple_of(32) {
                        tokio::task::yield_now().await;
                    }
                }
                n.notify_waiters();
            })
        };

        tokio::time::timeout(Duration::from_secs(15), async {
            prod.await.unwrap();
            while let Some(res) = tasks.join_next().await {
                res.unwrap();
            }
        })
        .await
        .expect("notify stress test timed out");
    });
}
