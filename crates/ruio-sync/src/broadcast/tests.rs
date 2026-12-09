use std::cell::Cell;
use std::future::Future;
use std::panic::{AssertUnwindSafe, RefUnwindSafe, UnwindSafe, catch_unwind};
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

#[derive(Debug)]
struct TrackDrop {
    id: u64,
    live: Arc<AtomicUsize>,
    clones: Arc<AtomicUsize>,
}

impl TrackDrop {
    fn new(id: u64, live: &Arc<AtomicUsize>, clones: &Arc<AtomicUsize>) -> Self {
        live.fetch_add(1, Ordering::Relaxed);
        Self {
            id,
            live: live.clone(),
            clones: clones.clone(),
        }
    }
}

impl Clone for TrackDrop {
    fn clone(&self) -> Self {
        self.live.fetch_add(1, Ordering::Relaxed);
        self.clones.fetch_add(1, Ordering::Relaxed);
        Self {
            id: self.id,
            live: self.live.clone(),
            clones: self.clones.clone(),
        }
    }
}

impl Drop for TrackDrop {
    fn drop(&mut self) {
        let prev = self.live.fetch_sub(1, Ordering::Relaxed);
        assert!(prev > 0, "double drop detected");
    }
}

#[test]
fn trait_bounds_send_without_sync_and_error_impls() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_unwind<T: UnwindSafe + RefUnwindSafe>() {}
    fn assert_future_send<F: Future + Send>(_: F) {}

    // `Cell<u64>` is `Send` but `!Sync`, proving `T: Send` suffices.
    assert_send_sync::<Sender<Cell<u64>>>();
    assert_send_sync::<WeakSender<Cell<u64>>>();
    assert_send_sync::<Receiver<Cell<u64>>>();
    assert_send_sync::<Recv<'_, Cell<u64>>>();

    assert_unwind::<Sender<u64>>();
    assert_unwind::<WeakSender<u64>>();
    assert_unwind::<Receiver<u64>>();

    let (tx, mut rx) = channel::<u64>(4);
    assert_future_send(tx.closed());
    assert_future_send(rx.recv());
    assert_eq!(format!("{tx:?}"), "broadcast::Sender");
    assert_eq!(format!("{:?}", tx.downgrade()), "broadcast::WeakSender");
    assert_eq!(format!("{rx:?}"), "broadcast::Receiver");

    let se = error::SendError(7u64);
    assert_eq!(se, error::SendError(7u64));
    assert_eq!(se.to_string(), "channel closed");
    assert_eq!(error::RecvError::Closed.to_string(), "channel closed");
    assert_eq!(
        error::RecvError::Lagged(3).to_string(),
        "channel lagged by 3"
    );
    assert_eq!(error::TryRecvError::Empty.to_string(), "channel empty");
    assert_eq!(error::TryRecvError::Closed.to_string(), "channel closed");
    assert_eq!(
        error::TryRecvError::Lagged(5).to_string(),
        "channel lagged by 5"
    );
}

#[test]
#[should_panic(expected = "capacity cannot be zero")]
fn channel_zero_capacity_panics() {
    let _ = channel::<u64>(0);
}

#[test]
#[should_panic(expected = "capacity exceeded")]
fn sender_excessive_capacity_panics() {
    let _ = Sender::<u64>::new((usize::MAX >> 1) + 1);
}

#[test]
fn sender_new_weak_counts_subscribe_resubscribe_and_len() {
    let tx = Sender::<u32>::new(3); // rounds up to capacity 4
    assert_eq!(tx.receiver_count(), 0);
    assert_eq!(tx.strong_count(), 1);
    assert_eq!(tx.weak_count(), 0);
    assert!(tx.is_empty());
    assert_eq!(tx.len(), 0);
    assert_eq!(tx.send(1), Err(error::SendError(1)));

    let weak = tx.downgrade();
    assert_eq!(tx.weak_count(), 1);
    assert_eq!(weak.strong_count(), 1);
    assert_eq!(weak.weak_count(), 1);
    let weak2 = weak.clone();
    assert_eq!(tx.weak_count(), 2);

    let tx2 = weak.upgrade().expect("strong sender still alive");
    assert!(tx.same_channel(&tx2));
    assert_eq!(tx.strong_count(), 2);

    let mut rx1 = tx.subscribe();
    assert_eq!(tx.receiver_count(), 1);
    assert_eq!(rx1.sender_strong_count(), 2);
    assert_eq!(rx1.sender_weak_count(), 2);
    assert!(!rx1.is_closed());
    assert!(rx1.is_empty());
    assert_eq!(rx1.len(), 0);

    assert_eq!(tx.send(10), Ok(1));
    assert_eq!(tx.len(), 1);
    assert!(!tx.is_empty());
    assert_eq!(rx1.len(), 1);
    assert!(!rx1.is_empty());

    // `resubscribe` starts at current tail, skipping already-queued messages.
    let mut rx2 = rx1.resubscribe();
    assert!(rx1.same_channel(&rx2));
    assert_eq!(tx.receiver_count(), 2);
    assert_eq!(rx2.len(), 0);
    assert_eq!(rx2.try_recv(), Err(error::TryRecvError::Empty));

    assert_eq!(tx.send(20), Ok(2));
    assert_eq!(tx.len(), 2);
    assert_eq!(rx1.len(), 2);
    assert_eq!(rx2.len(), 1);

    assert_eq!(rx1.try_recv(), Ok(10));
    assert_eq!(tx.len(), 1);
    assert_eq!(rx1.try_recv(), Ok(20));
    // Still 1 in `tx.len()` because `rx2` has not read `20` yet.
    assert_eq!(tx.len(), 1);
    assert!(!tx.is_empty());
    assert_eq!(rx2.try_recv(), Ok(20));
    assert_eq!(tx.len(), 0);
    assert!(tx.is_empty());

    // Drop all strong senders while weak senders remain.
    drop(tx);
    drop(tx2);
    assert!(rx1.is_closed());
    assert_eq!(weak.strong_count(), 0);
    assert!(weak.upgrade().is_none());
    assert_eq!(rx1.try_recv(), Err(error::TryRecvError::Closed));

    // Resubscribing after all senders dropped still observes `Closed`.
    let mut rx3 = rx1.resubscribe();
    assert!(rx3.is_closed());
    assert_eq!(rx3.try_recv(), Err(error::TryRecvError::Closed));

    drop(weak2);
    assert_eq!(rx1.sender_weak_count(), 1);
    drop(weak);
    assert_eq!(rx1.sender_weak_count(), 0);

    let (_other_tx, other_rx) = channel::<u32>(4);
    assert!(!rx1.same_channel(&other_rx));
}

#[test]
fn lag_rounding_zero_clone_last_reader_and_drop_accounting() {
    let live = Arc::new(AtomicUsize::new(0));
    let clones = Arc::new(AtomicUsize::new(0));

    // Capacity 3 rounds to 4.
    {
        let (tx, mut rx1) = channel::<TrackDrop>(3);
        // Sole receiver moves values out with ZERO clones!
        for i in 0..10u64 {
            tx.send(TrackDrop::new(i, &live, &clones)).unwrap();
            let got = rx1.try_recv().unwrap();
            assert_eq!(got.id, i);
        }
        assert_eq!(clones.load(Ordering::Relaxed), 0);
        assert_eq!(live.load(Ordering::Relaxed), 0);

        // Two receivers: first clones, second moves -> 1 clone per message.
        let mut rx2 = tx.subscribe();
        tx.send(TrackDrop::new(100, &live, &clones)).unwrap();
        assert_eq!(live.load(Ordering::Relaxed), 1);
        assert_eq!(rx1.try_recv().unwrap().id, 100);
        assert_eq!(clones.load(Ordering::Relaxed), 1);
        assert_eq!(live.load(Ordering::Relaxed), 1);
        assert_eq!(rx2.try_recv().unwrap().id, 100);
        assert_eq!(clones.load(Ordering::Relaxed), 1);
        assert_eq!(live.load(Ordering::Relaxed), 0);

        // Overwrite beyond rounded capacity 4: send 6 values -> 2 lagged.
        for i in 1..=6u64 {
            tx.send(TrackDrop::new(i, &live, &clones)).unwrap();
        }
        // Only the 4 retained slots remain live.
        assert_eq!(live.load(Ordering::Relaxed), 4);
        assert_eq!(rx1.len(), 6);
        assert_eq!(rx1.try_recv().unwrap_err(), error::TryRecvError::Lagged(2));
        assert_eq!(rx1.len(), 4);
        assert_eq!(rx1.try_recv().unwrap().id, 3);
        assert_eq!(rx1.try_recv().unwrap().id, 4);
        assert_eq!(rx1.try_recv().unwrap().id, 5);
        assert_eq!(rx1.try_recv().unwrap().id, 6);
        assert_eq!(rx1.try_recv().unwrap_err(), error::TryRecvError::Empty);
        // `rx2` never read `3..=6`, so all 4 stay live until `rx2` drops.
        assert_eq!(live.load(Ordering::Relaxed), 4);
        drop(rx2);
        // Dropping `rx2` releases every unread retained slot promptly!
        assert_eq!(live.load(Ordering::Relaxed), 0);
        assert!(tx.is_empty());

        // Lagged + retained + sender dropped: deliver Lagged, then retained, then Closed.
        for i in 10..=15u64 {
            tx.send(TrackDrop::new(i, &live, &clones)).unwrap();
        }
        drop(tx);
        assert_eq!(rx1.try_recv().unwrap_err(), error::TryRecvError::Lagged(2));
        for expected in 12..=15u64 {
            assert_eq!(rx1.try_recv().unwrap().id, expected);
        }
        assert_eq!(rx1.try_recv().unwrap_err(), error::TryRecvError::Closed);
    }
    assert_eq!(live.load(Ordering::Relaxed), 0);
}

#[test]
fn panic_in_clone_or_drop_leaves_channel_unlocked() {
    #[derive(Debug)]
    struct PanicOnClone {
        should_panic: bool,
        val: u64,
    }
    impl Clone for PanicOnClone {
        fn clone(&self) -> Self {
            if self.should_panic {
                panic!("boom in clone");
            }
            Self {
                should_panic: false,
                val: self.val,
            }
        }
    }

    let (tx, mut rx1) = channel(4);
    let mut rx2 = tx.subscribe();
    tx.send(PanicOnClone {
        should_panic: true,
        val: 77,
    })
    .unwrap();

    // First reader panics in `clone()`; slot must unlock and decrement `rem`.
    let res = catch_unwind(AssertUnwindSafe(|| {
        let _ = rx1.try_recv();
    }));
    assert!(res.is_err());

    // Second (now last!) reader moves the value out without calling `clone()`.
    assert_eq!(rx2.try_recv().unwrap().val, 77);
    assert!(tx.is_empty());

    // Panic in `Drop` when `send()` overwrites a lagged slot leaves channel usable.
    #[derive(Debug)]
    struct PanicDrop(bool);
    impl Clone for PanicDrop {
        fn clone(&self) -> Self {
            Self(false)
        }
    }
    impl Drop for PanicDrop {
        fn drop(&mut self) {
            if self.0 {
                panic!("boom in drop");
            }
        }
    }
    let (tx, mut rx) = channel(2);
    tx.send(PanicDrop(true)).unwrap();
    tx.send(PanicDrop(false)).unwrap();
    let mut caught_up = tx.subscribe();
    let mut wait = pin!(caught_up.recv());
    let counter = Arc::new(WakeCounter::default());
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    let res = catch_unwind(AssertUnwindSafe(|| {
        let _ = tx.send(PanicDrop(false));
    }));
    assert!(res.is_err());
    // No later send or close is needed to deliver this wake.
    assert_eq!(counter.0.load(Ordering::Relaxed), 1);
    assert!(matches!(wait.poll(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(rx.try_recv().unwrap_err(), error::TryRecvError::Lagged(1));
    assert!(rx.try_recv().is_ok());
    assert!(rx.try_recv().is_ok());
}

#[test]
fn recv_repoll_waker_replace_cancel_and_overflow_batch() {
    let (tx, mut rx) = channel::<u64>(8);
    let c1 = Arc::new(WakeCounter::default());
    let w1 = Waker::from(c1.clone());
    let mut cx1 = Context::from_waker(&w1);

    // Park, repoll with same waker (must not re-clone), then cancel cleanly.
    {
        let mut fut = pin!(rx.recv());
        assert_eq!(fut.as_mut().poll(&mut cx1), Poll::Pending);
        let rc_after_park = Arc::strong_count(&c1);
        for _ in 0..8 {
            assert_eq!(fut.as_mut().poll(&mut cx1), Poll::Pending);
        }
        assert_eq!(Arc::strong_count(&c1), rc_after_park);
    }
    drop(w1);
    assert_eq!(Arc::strong_count(&c1), 1);
    assert_eq!(tx.shared.pub_state.load(Ordering::Acquire) & SHARD_MASK, 0);

    // Waker replacement drops old waker immediately and wakes only new waker.
    let old_c = Arc::new(WakeCounter::default());
    let new_c = Arc::new(WakeCounter::default());
    let old_w = Waker::from(old_c.clone());
    let new_w = Waker::from(new_c.clone());
    {
        let mut fut = pin!(rx.recv());
        assert_eq!(
            fut.as_mut().poll(&mut Context::from_waker(&old_w)),
            Poll::Pending
        );
        assert_eq!(
            fut.as_mut().poll(&mut Context::from_waker(&new_w)),
            Poll::Pending
        );
        drop(old_w);
        assert_eq!(Arc::strong_count(&old_c), 1);

        tx.send(55).unwrap();
        assert_eq!(old_c.0.load(Ordering::Relaxed), 0);
        assert_eq!(new_c.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            fut.as_mut().poll(&mut Context::from_waker(&new_w)),
            Poll::Ready(Ok(55))
        );
    }
    assert_eq!(tx.shared.pub_state.load(Ordering::Acquire) & SHARD_MASK, 0);

    // Park 64 receivers (> 32 inline WakeBatch capacity across 4 shards) and wake all.
    let mut rxs: Vec<_> = (0..64).map(|_| tx.subscribe()).collect();
    let mut counters = Vec::with_capacity(64);
    let mut futs = Vec::with_capacity(64);
    for r in &mut rxs {
        let c = Arc::new(WakeCounter::default());
        let w = Waker::from(c.clone());
        let mut fut = Box::pin(r.recv());
        assert_eq!(
            fut.as_mut().poll(&mut Context::from_waker(&w)),
            Poll::Pending
        );
        counters.push(c);
        futs.push(fut);
    }
    assert_ne!(tx.shared.pub_state.load(Ordering::Acquire) & SHARD_MASK, 0);
    tx.send(999).unwrap();
    assert_eq!(tx.shared.pub_state.load(Ordering::Acquire) & SHARD_MASK, 0);

    let dummy = Waker::from(Arc::new(WakeCounter::default()));
    let mut dcx = Context::from_waker(&dummy);
    for (i, (c, mut fut)) in counters.into_iter().zip(futs).enumerate() {
        assert_eq!(c.0.load(Ordering::Relaxed), 1, "receiver {i} missed wake");
        if i.is_multiple_of(3) {
            // Drop without re-polling (lock-free `woken == 1` drop path).
            drop(fut);
        } else {
            assert_eq!(fut.as_mut().poll(&mut dcx), Poll::Ready(Ok(999)));
        }
    }
}

#[test]
fn pos_58bit_wraparound_preserves_order_lag_and_wakes() {
    let (tx, mut rx) = channel::<u64>(4);
    let near_wrap = POS_RAW_MASK - 1;
    tx.shared
        .pub_state
        .store(near_wrap << POS_SHIFT, Ordering::Relaxed);
    rx.next = near_wrap;

    let c = Arc::new(WakeCounter::default());
    let w = Waker::from(c.clone());
    let mut cx = Context::from_waker(&w);

    // Park across the wrap boundary.
    {
        let mut fut = pin!(rx.recv());
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);
        tx.send(1).unwrap(); // writes POS_RAW_MASK - 1 -> tail = POS_RAW_MASK
        assert_eq!(c.0.load(Ordering::Relaxed), 1);
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(1)));
    }

    // Send 6 more messages wrapping cleanly past POS_RAW_MASK -> 0, 1, 2, 3, 4.
    for v in 2..=7u64 {
        tx.send(v).unwrap();
    }
    let state = tx.shared.pub_state.load(Ordering::Acquire);
    assert_eq!(state & B_CLOSED, 0);
    assert_eq!(state & B_SENDING, 0);
    assert_eq!(state >> POS_SHIFT, 5);
    assert_eq!(rx.len(), 6);
    assert_eq!(rx.try_recv().unwrap_err(), error::TryRecvError::Lagged(2));
    for expected in 4..=7u64 {
        assert_eq!(rx.try_recv(), Ok(expected));
    }
    assert_eq!(rx.try_recv(), Err(error::TryRecvError::Empty));
}

#[test]
fn blocking_recv_receives_lags_and_closes_from_os_thread() {
    let (tx, mut rx) = channel::<u64>(2);
    let handle = std::thread::spawn(move || {
        assert_eq!(rx.blocking_recv(), Ok(11));
        assert_eq!(rx.blocking_recv(), Ok(22));
        assert_eq!(rx.blocking_recv(), Err(error::RecvError::Closed));
    });
    std::thread::sleep(Duration::from_millis(10));
    tx.send(11).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    tx.send(22).unwrap();
    drop(tx);
    handle.join().unwrap();
}

#[cfg(feature = "tokio-coop")]
#[test]
#[should_panic(expected = "async runtime context")]
fn blocking_recv_panics_inside_tokio_runtime() {
    crate::test_rt::block_on(async {
        let (_tx, mut rx) = channel::<u64>(4);
        let _ = rx.blocking_recv();
    });
}

#[test]
fn sender_closed_waits_for_last_receiver_and_rearms() {
    crate::test_rt::block_on(async {
        let tx = Sender::<u64>::new(4);
        tokio::time::timeout(Duration::from_secs(1), tx.closed())
            .await
            .expect("closed() returns immediately with 0 receivers");

        let rx1 = tx.subscribe();
        let rx2 = tx.subscribe();
        let tx_wait = tx.clone();
        let task = tokio::spawn(async move {
            tx_wait.closed().await;
        });

        tokio::task::yield_now().await;
        drop(rx1);
        tokio::task::yield_now().await;
        assert!(!task.is_finished());

        drop(rx2);
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("closed() wakes when last receiver drops")
            .unwrap();
    });
}

#[cfg(feature = "tokio-coop")]
#[test]
fn ready_recv_and_closed_loops_yield_cooperatively() {
    crate::test_rt::block_on(async {
        let (tx, mut rx) = channel::<u64>(64);
        let peer_ran = Arc::new(AtomicBool::new(false));
        let p = peer_ran.clone();
        let peer = tokio::spawn(async move {
            p.store(true, Ordering::Release);
        });
        let mut iters = 0u64;
        while !peer_ran.load(Ordering::Acquire) {
            tx.send(iters).unwrap();
            assert_eq!(rx.recv().await.unwrap(), iters);
            iters += 1;
            assert!(iters < 10_000, "ready recv() loop starved peer task");
        }
        peer.await.unwrap();

        let closed_tx = Sender::<u64>::new(4);
        let peer_ran2 = Arc::new(AtomicBool::new(false));
        let p2 = peer_ran2.clone();
        let peer2 = tokio::spawn(async move {
            p2.store(true, Ordering::Release);
        });
        let mut iters = 0usize;
        while !peer_ran2.load(Ordering::Acquire) {
            closed_tx.closed().await;
            iters += 1;
            assert!(iters < 10_000, "closed() loop starved peer task");
        }
        peer2.await.unwrap();
    });
}

#[test]
fn concurrent_mpmc_fanout_lag_cancel_and_drop_stress() {
    crate::test_rt::block_on_mt(4, async {
        const PER_PRODUCER: u64 = crate::test_rt::repetitions(2_000, 64);
        const RECEIVERS: usize = 16;

        let live = Arc::new(AtomicUsize::new(0));
        let clones = Arc::new(AtomicUsize::new(0));
        let (tx1, base_rx) = channel::<TrackDrop>(32);
        let tx2 = tx1.clone();
        let shared_for_check = tx1.shared.clone();

        let mut handles = Vec::with_capacity(RECEIVERS);
        for id in 0..RECEIVERS {
            let mut rx = tx1.subscribe();
            handles.push(tokio::spawn(async move {
                let mut count = 0u64;
                let mut polls = 0usize;
                loop {
                    if id.is_multiple_of(4) && polls.is_multiple_of(7) {
                        // Frequently cancel a polled `recv()` future.
                        let w = Waker::from(Arc::new(WakeCounter::default()));
                        let mut cx = Context::from_waker(&w);
                        let mut fut = pin!(rx.recv());
                        let _ = fut.as_mut().poll(&mut cx);
                    }
                    if id == 1 && polls == 50 {
                        // Exercise dynamic resubscribe + drop mid-stream.
                        let mut temp = rx.resubscribe();
                        let _ = temp.try_recv();
                    }
                    polls += 1;
                    match rx.recv().await {
                        Ok(_item) => count += 1,
                        Err(error::RecvError::Lagged(skipped)) => {
                            assert!(skipped > 0);
                        }
                        Err(error::RecvError::Closed) => break,
                    }
                }
                assert!(count > 0);
            }));
        }
        drop(base_rx);

        let live1 = live.clone();
        let clones1 = clones.clone();
        let p1 = tokio::spawn(async move {
            for i in 0..PER_PRODUCER {
                let _ = tx1.send(TrackDrop::new(i, &live1, &clones1));
                if i.is_multiple_of(32) {
                    tokio::task::yield_now().await;
                }
            }
        });
        let live2 = live.clone();
        let clones2 = clones.clone();
        let p2 = tokio::spawn(async move {
            for i in 0..PER_PRODUCER {
                let _ = tx2.send(TrackDrop::new(PER_PRODUCER + i, &live2, &clones2));
                if i.is_multiple_of(32) {
                    tokio::task::yield_now().await;
                }
            }
        });

        tokio::time::timeout(Duration::from_secs(10), async {
            p1.await.unwrap();
            p2.await.unwrap();
            for h in handles {
                h.await.unwrap();
            }
        })
        .await
        .expect("concurrent broadcast stress stalled");

        assert_eq!(
            shared_for_check.pub_state.load(Ordering::Acquire) & SHARD_MASK,
            0
        );
        assert_ne!(
            shared_for_check.pub_state.load(Ordering::Acquire) & B_CLOSED,
            0
        );
        assert_eq!(shared_for_check.rx_cnt.load(Ordering::Acquire), 0);
        drop(shared_for_check);
        assert_eq!(live.load(Ordering::Relaxed), 0);
    });
}
