use std::future::Future;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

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
fn trait_bounds_zero_one_repoll_and_cancel_unlink() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_unwind<T: UnwindSafe + RefUnwindSafe>() {}
    fn assert_future_send<F: Future + Send>(_: F) {}

    assert_send_sync::<Barrier>();
    assert_send_sync::<BarrierWait<'_>>();
    assert_send_sync::<BarrierWaitResult>();
    assert_unwind::<Barrier>();

    let b0 = Barrier::new(0);
    let b1 = Barrier::new(1);
    assert_future_send(b0.wait());

    let c1 = Arc::new(WakeCounter::default());
    let c2 = Arc::new(WakeCounter::default());
    let w1 = Waker::from(c1.clone());
    let w2 = Waker::from(c2.clone());
    let mut cx1 = Context::from_waker(&w1);
    let mut cx2 = Context::from_waker(&w2);

    let mut f0 = Box::pin(b0.wait());
    let Poll::Ready(r0) = f0.as_mut().poll(&mut cx1) else {
        panic!("n=0 barrier should resolve immediately");
    };
    assert!(r0.is_leader());

    let mut f1 = Box::pin(b1.wait());
    let Poll::Ready(r1) = f1.as_mut().poll(&mut cx1) else {
        panic!("n=1 barrier should resolve immediately");
    };
    assert!(r1.is_leader());

    // Repoll same waker + replace waker + safe cancel unlink.
    let b3 = Barrier::new(3);
    let mut w_a = Box::pin(b3.wait());
    let mut w_b = Box::pin(b3.wait());
    assert!(w_a.as_mut().poll(&mut cx1).is_pending());
    assert!(w_b.as_mut().poll(&mut cx1).is_pending());

    let rc = Arc::strong_count(&c1);
    for _ in 0..5 {
        assert!(w_a.as_mut().poll(&mut cx1).is_pending());
    }
    assert_eq!(Arc::strong_count(&c1), rc);

    // Replace w_b's waker with w2, cancel w_a safely (taking its arrival back),
    // then arrive twice more to release the 3-party generation.
    assert!(w_b.as_mut().poll(&mut cx2).is_pending());
    drop(w_a);

    let mut w_c = Box::pin(b3.wait());
    assert!(
        w_c.as_mut().poll(&mut cx1).is_pending(),
        "dropped w_a took its arrival back"
    );

    let mut w_d = Box::pin(b3.wait());
    let Poll::Ready(rd_res) = w_d.as_mut().poll(&mut cx1) else {
        panic!("3rd live arrival should release barrier");
    };
    assert!(rd_res.is_leader());
    assert_eq!(c2.0.load(Ordering::Relaxed), 1);

    let Poll::Ready(rb_res) = w_b.as_mut().poll(&mut cx2) else {
        panic!("w_b should be released");
    };
    assert!(!rb_res.is_leader());
    let Poll::Ready(rc_res) = w_c.as_mut().poll(&mut cx1) else {
        panic!("w_c should be released");
    };
    assert!(!rc_res.is_leader());
}

#[test]
fn reusable_multi_generation_barrier_elects_one_leader_per_gen() {
    crate::test_rt::block_on_mt(4, async {
        const PARTIES: usize = 8;
        const ROUNDS: usize = crate::test_rt::repetitions(200, 4);

        let barrier = Arc::new(Barrier::new(PARTIES));
        let leaders_per_round: Arc<Vec<AtomicUsize>> =
            Arc::new((0..ROUNDS).map(|_| AtomicUsize::new(0)).collect());
        let phase_counter = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();

        for _ in 0..PARTIES {
            let b = barrier.clone();
            let leaders = leaders_per_round.clone();
            let phase = phase_counter.clone();
            handles.push(tokio::spawn(async move {
                for r in 0..ROUNDS {
                    phase.fetch_add(1, Ordering::AcqRel);
                    let res = b.wait().await;
                    if res.is_leader() {
                        leaders[r].fetch_add(1, Ordering::Relaxed);
                    }
                    // Every party must have incremented `phase` before anyone leaves this generation.
                    assert!(phase.load(Ordering::Acquire) >= (r + 1) * PARTIES);
                }
            }));
        }

        tokio::time::timeout(Duration::from_secs(10), async {
            for h in handles {
                h.await.unwrap();
            }
        })
        .await
        .expect("multi-generation barrier stress stalled");

        for (r, count) in leaders_per_round.iter().enumerate() {
            assert_eq!(
                count.load(Ordering::Relaxed),
                1,
                "generation {r} must have exactly one leader"
            );
        }
        assert_eq!(phase_counter.load(Ordering::Acquire), PARTIES * ROUNDS);
    });
}

#[test]
fn large_party_barrier_overflows_inline_wake_batch() {
    crate::test_rt::block_on_mt(4, async {
        const PARTIES: usize = 48;
        let barrier = Arc::new(Barrier::new(PARTIES));
        let leaders = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();

        for _ in 0..PARTIES {
            let b = barrier.clone();
            let l = leaders.clone();
            handles.push(tokio::spawn(async move {
                if b.wait().await.is_leader() {
                    l.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }

        tokio::time::timeout(Duration::from_secs(10), async {
            for h in handles {
                h.await.unwrap();
            }
        })
        .await
        .expect("48-party barrier stalled");

        assert_eq!(leaders.load(Ordering::Relaxed), 1);
    });
}
