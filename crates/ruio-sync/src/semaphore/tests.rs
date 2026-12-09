use std::future::Future;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::pin;
use std::sync::Arc;
#[cfg(feature = "tokio-coop")]
use std::sync::atomic::AtomicBool;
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
fn trait_bounds_const_new_and_errors() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_unwind<T: UnwindSafe + RefUnwindSafe>() {}
    fn assert_future_send<F: Future + Send>(_: F) {}

    static STATIC_SEM: Semaphore = Semaphore::const_new(2);
    assert_eq!(STATIC_SEM.available_permits(), 2);

    assert_send_sync::<Semaphore>();
    assert_send_sync::<SemaphorePermit<'_>>();
    assert_send_sync::<OwnedSemaphorePermit>();
    assert_send_sync::<Acquire<'_>>();
    assert_send_sync::<AcquireOwned>();
    assert_unwind::<Semaphore>();

    let sem = Arc::new(Semaphore::new(1));
    assert_future_send(sem.acquire());
    assert_future_send(sem.clone().acquire_owned());

    assert_eq!(TryAcquireError::Closed.to_string(), "semaphore closed");
    assert_eq!(
        TryAcquireError::NoPermits.to_string(),
        "no permits available"
    );
    assert_eq!(AcquireError(()).to_string(), "semaphore closed");
}

#[test]
fn try_acquire_forget_merge_split_and_close() {
    let sem = Arc::new(Semaphore::new(5));
    assert_eq!(sem.available_permits(), 5);

    let mut p1 = sem.try_acquire_many(3).unwrap();
    assert_eq!(p1.num_permits(), 3);
    assert_eq!(sem.available_permits(), 2);

    let p2 = sem.try_acquire().unwrap();
    p1.merge(p2);
    assert_eq!(p1.num_permits(), 4);
    assert_eq!(sem.available_permits(), 1);

    assert!(p1.split(5).is_none());
    let p3 = p1.split(2).unwrap();
    assert_eq!(p1.num_permits(), 2);
    assert_eq!(p3.num_permits(), 2);
    drop(p3);
    assert_eq!(sem.available_permits(), 3);

    p1.forget();
    assert_eq!(sem.available_permits(), 3);

    assert_eq!(sem.forget_permits(2), 2);
    assert_eq!(sem.available_permits(), 1);
    assert_eq!(sem.forget_permits(10), 1);
    assert_eq!(sem.available_permits(), 0);
    assert_eq!(sem.try_acquire().unwrap_err(), TryAcquireError::NoPermits);

    sem.add_permits(3);
    let mut op1 = sem.clone().try_acquire_many_owned(2).unwrap();
    assert!(Arc::ptr_eq(op1.semaphore(), &sem));
    let op2 = sem.clone().try_acquire_owned().unwrap();
    op1.merge(op2);
    assert_eq!(op1.num_permits(), 3);
    let op3 = op1.split(1).unwrap();
    op3.forget();
    drop(op1);
    assert_eq!(sem.available_permits(), 2);

    sem.close();
    assert!(sem.is_closed());
    assert_eq!(sem.try_acquire().unwrap_err(), TryAcquireError::Closed);
}

#[test]
fn fifo_fairness_partial_cancel_repoll_and_close_wake() {
    let sem = Semaphore::new(1);
    let c1 = Arc::new(WakeCounter::default());
    let c2 = Arc::new(WakeCounter::default());
    let w1 = Waker::from(c1.clone());
    let w2 = Waker::from(c2.clone());
    let mut cx1 = Context::from_waker(&w1);
    let mut cx2 = Context::from_waker(&w2);

    // Waiter 1 needs 3 permits; absorbs the 1 available permit and parks needing 2.
    let mut f1 = Box::pin(sem.acquire_many(3));
    assert!(f1.as_mut().poll(&mut cx1).is_pending());
    assert_eq!(sem.available_permits(), 0);

    // Same-waker repoll must not re-clone waker.
    let rc = Arc::strong_count(&c1);
    for _ in 0..6 {
        assert!(f1.as_mut().poll(&mut cx1).is_pending());
    }
    assert_eq!(Arc::strong_count(&c1), rc);

    // Waiter 2 needs 1 permit; parks behind Waiter 1 (strict FIFO!).
    let mut f2 = pin!(sem.acquire());
    assert!(f2.as_mut().poll(&mut cx2).is_pending());

    // Adding 1 permit goes to Waiter 1 (still needs 1 more), NOT Waiter 2.
    sem.add_permits(1);
    assert_eq!(c1.0.load(Ordering::Relaxed), 0);
    assert_eq!(c2.0.load(Ordering::Relaxed), 0);

    // Cancel Waiter 1: its 2 partially assigned permits flow to Waiter 2 (+1 left in state)!
    drop(f1);
    assert_eq!(c2.0.load(Ordering::Relaxed), 1);
    assert_eq!(sem.available_permits(), 1);
    let p2 = match f2.as_mut().poll(&mut cx2) {
        Poll::Ready(Ok(p)) => p,
        other => panic!("expected Waiter 2 permit, got {other:?}"),
    };
    drop(p2);
    assert_eq!(sem.available_permits(), 2);

    // Cancel an already-granted (unpolled) waiter -> permits return to semaphore.
    let hold = sem.try_acquire_many(2).unwrap();
    {
        let mut granted_then_dropped = pin!(sem.acquire());
        assert!(granted_then_dropped.as_mut().poll(&mut cx1).is_pending());
        drop(hold); // hands 1 permit to `granted_then_dropped`, leaves 1 in `sem`.
        assert_eq!(sem.available_permits(), 1);
    }
    assert_eq!(sem.available_permits(), 2);

    // Closing wakes > 32 parked waiters (overflowing inline WakeBatch).
    let hold = sem.try_acquire_many(2).unwrap();
    let arc_sem = Arc::new(Semaphore::new(0));
    let mut counters = Vec::new();
    let mut futs = Vec::new();
    for _ in 0..48 {
        let c = Arc::new(WakeCounter::default());
        let w = Waker::from(c.clone());
        let mut f = Box::pin(arc_sem.clone().acquire_owned());
        assert!(f.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
        counters.push(c);
        futs.push(f);
    }
    arc_sem.close();
    for (i, (c, mut f)) in counters.into_iter().zip(futs).enumerate() {
        assert_eq!(
            c.0.load(Ordering::Relaxed),
            1,
            "waiter {i} missed close wake"
        );
        assert!(matches!(
            f.as_mut().poll(&mut cx1),
            Poll::Ready(Err(AcquireError(())))
        ));
    }
    drop(hold);
}

#[cfg(feature = "tokio-coop")]
#[test]
fn ready_acquire_loop_yields_cooperatively() {
    crate::test_rt::block_on(async {
        let sem = Semaphore::new(1);
        let peer_ran = Arc::new(AtomicBool::new(false));
        let p = peer_ran.clone();
        let peer = tokio::spawn(async move {
            p.store(true, Ordering::Release);
        });
        let mut iters = 0usize;
        while !peer_ran.load(Ordering::Acquire) {
            let _permit = sem.acquire().await.unwrap();
            iters += 1;
            assert!(iters < 10_000, "ready acquire loop starved peer task");
        }
        peer.await.unwrap();
    });
}

#[test]
fn concurrent_semaphore_stress_preserves_permits() {
    crate::test_rt::block_on_mt(4, async {
        const INITIAL: usize = 4;
        let sem = Arc::new(Semaphore::new(INITIAL));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();

        for id in 0..16usize {
            let s = sem.clone();
            let active = in_flight.clone();
            handles.push(tokio::spawn(async move {
                for round in 0..crate::test_rt::repetitions(250usize, 16) {
                    let need = if id.is_multiple_of(5) && round.is_multiple_of(4) {
                        2u32
                    } else {
                        1u32
                    };
                    if id.is_multiple_of(3) && round.is_multiple_of(11) {
                        let _ =
                            tokio::time::timeout(Duration::from_micros(5), s.acquire_many(need))
                                .await;
                        continue;
                    }
                    let permit = s.clone().acquire_many_owned(need).await.unwrap();
                    let cur = active.fetch_add(need as usize, Ordering::AcqRel) + need as usize;
                    assert!(cur <= INITIAL, "semaphore exceeded max concurrency: {cur}");
                    if round.is_multiple_of(16) {
                        tokio::task::yield_now().await;
                    }
                    active.fetch_sub(need as usize, Ordering::AcqRel);
                    drop(permit);
                }
            }));
        }

        tokio::time::timeout(Duration::from_secs(10), async {
            for h in handles {
                h.await.unwrap();
            }
        })
        .await
        .expect("concurrent semaphore stress stalled");

        assert_eq!(in_flight.load(Ordering::Acquire), 0);
        assert_eq!(sem.available_permits(), INITIAL);
        assert_eq!(sem.state.load(Ordering::Acquire) & HAS_WAITERS, 0);
    });
}
