use std::future::Future;
use std::panic::{AssertUnwindSafe, RefUnwindSafe, UnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
fn trait_bounds_and_error_impls() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_unwind<T: UnwindSafe + RefUnwindSafe>() {}
    fn assert_future_send<F: Future + Send>(_: F) {}

    assert_send_sync::<Sender<u64>>();
    assert_send_sync::<Receiver<u64>>();
    assert_send_sync::<Changed<'_, u64>>();
    assert_unwind::<Sender<u64>>();
    assert_unwind::<Receiver<u64>>();

    let (tx, mut rx) = channel(0u64);
    assert_future_send(tx.closed());
    assert_future_send(rx.changed());
    let mut rx2 = tx.subscribe();
    assert_future_send(rx2.wait_for(|v| *v == 1));

    let send_err = error::SendError(42u64);
    assert_eq!(send_err, error::SendError(42u64));
    assert_eq!(send_err.to_string(), "channel closed");
    assert!(format!("{send_err:?}").contains("SendError"));

    let recv_err = error::RecvError(());
    assert_eq!(recv_err.clone(), error::RecvError(()));
    assert_eq!(recv_err.to_string(), "channel closed");
    assert!(format!("{recv_err:?}").contains("RecvError"));
}

#[test]
fn sender_new_default_reopen_and_ref_counts() {
    let tx: Sender<u32> = Sender::default();
    assert!(tx.is_closed());
    assert_eq!(tx.receiver_count(), 0);
    assert_eq!(tx.sender_count(), 1);
    assert_eq!(*tx.borrow(), 0);
    assert!(!tx.borrow().has_changed());

    // `send` fails without updating value when closed.
    assert_eq!(tx.send(7), Err(error::SendError(7)));
    assert_eq!(*tx.borrow(), 0);

    // `send_replace`, `send_modify`, `send_if_modified` work without receivers.
    assert_eq!(tx.send_replace(10), 0);
    assert_eq!(*tx.borrow(), 10);
    tx.send_modify(|v| *v += 5);
    assert_eq!(*tx.borrow(), 15);
    assert!(!tx.send_if_modified(|_| false));
    assert!(tx.send_if_modified(|v| {
        *v += 1;
        true
    }));
    assert_eq!(*tx.borrow(), 16);

    // `subscribe` reopens the channel with current value marked seen.
    let rx1 = tx.subscribe();
    assert!(!tx.is_closed());
    assert_eq!(tx.receiver_count(), 1);
    assert_eq!(*rx1.borrow(), 16);
    assert!(!rx1.borrow().has_changed());
    assert_eq!(rx1.has_changed(), Ok(false));

    let rx2 = rx1.clone();
    assert!(rx1.same_channel(&rx2));
    assert_eq!(tx.receiver_count(), 2);

    let tx2 = tx.clone();
    assert!(tx.same_channel(&tx2));
    assert_eq!(tx.sender_count(), 2);

    let (other_tx, other_rx) = channel(16u32);
    assert!(!tx.same_channel(&other_tx));
    assert!(!rx1.same_channel(&other_rx));

    // Dropping one of two senders does not close the channel.
    drop(tx2);
    assert_eq!(tx.sender_count(), 1);
    assert_eq!(rx1.has_changed(), Ok(false));

    // Dropping all receivers closes the sender side again.
    drop(rx1);
    drop(rx2);
    assert!(tx.is_closed());
    assert_eq!(tx.receiver_count(), 0);
}

#[test]
fn borrow_update_mark_and_closed_unseen_semantics() {
    let (tx, mut rx) = channel("hello");
    assert_eq!(*rx.borrow(), "hello");
    assert!(!rx.borrow().has_changed());
    assert_eq!(rx.has_changed(), Ok(false));

    tx.send("goodbye").unwrap();
    assert!(!tx.borrow().has_changed());
    assert!(rx.borrow().has_changed());
    assert_eq!(rx.has_changed(), Ok(true));

    // `mark_unchanged` clears changed without borrowing.
    rx.mark_unchanged();
    assert_eq!(rx.has_changed(), Ok(false));
    assert!(!rx.borrow().has_changed());

    // `mark_changed` forces changed even without a new send.
    rx.mark_changed();
    assert_eq!(rx.has_changed(), Ok(true));
    assert!(rx.borrow().has_changed());
    {
        let r = rx.borrow_and_update();
        assert_eq!(*r, "goodbye");
        assert!(r.has_changed());
    }
    assert!(!rx.borrow().has_changed());

    // Send another value and drop the last sender.
    tx.send("final").unwrap();
    drop(tx);

    // `has_changed()` returns `Err` when closed even if unseen, matching Tokio.
    assert!(rx.has_changed().is_err());
    // `borrow()` still sees the unseen final value.
    assert_eq!(*rx.borrow(), "final");
    assert!(rx.borrow().has_changed());

    // `changed()` delivers `Ok(())` for the unseen final value, then `Err`.
    let w = Waker::from(Arc::new(WakeCounter::default()));
    let mut cx = Context::from_waker(&w);
    {
        let mut fut = pin!(rx.changed());
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    }
    assert!(!rx.borrow().has_changed());
    {
        let mut fut = pin!(rx.changed());
        assert_eq!(
            fut.as_mut().poll(&mut cx),
            Poll::Ready(Err(error::RecvError(())))
        );
    }
}

#[test]
fn panic_in_modify_and_wait_for_does_not_poison_or_notify() {
    let (tx, mut rx) = channel(1u64);

    // Park a waiter before panicking inside `send_modify`.
    let counter = Arc::new(WakeCounter::default());
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    {
        let mut fut = pin!(rx.changed());
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);

        let res = catch_unwind(AssertUnwindSafe(|| {
            tx.send_modify(|v| {
                *v = 99;
                panic!("boom in modify");
            });
        }));
        assert!(res.is_err());
        // Partial mutation is visible, lock is unpoisoned, and receiver was NOT woken.
        assert_eq!(*tx.borrow(), 99);
        assert_eq!(counter.0.load(Ordering::Relaxed), 0);
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);
    }
    assert_eq!(tx.shared.state.load(Ordering::Acquire) & SHARD_MASK, 0);

    // Panic inside `wait_for` predicate leaves channel usable and unpoisoned.
    let res = catch_unwind(AssertUnwindSafe(|| {
        let mut fut = pin!(rx.wait_for(|_| panic!("boom in wait_for")));
        let _ = fut.as_mut().poll(&mut cx);
    }));
    assert!(res.is_err());
    tx.send(100).unwrap();
    assert_eq!(*rx.borrow_and_update(), 100);
}

#[test]
fn changed_repoll_waker_replace_cancel_and_overflow_batch() {
    let (tx, mut rx) = channel(0u64);
    let c1 = Arc::new(WakeCounter::default());
    let w1 = Waker::from(c1.clone());
    let mut cx1 = Context::from_waker(&w1);

    // Park, repoll with same waker (must not re-clone), then cancel cleanly.
    {
        let mut fut = pin!(rx.changed());
        assert_eq!(fut.as_mut().poll(&mut cx1), Poll::Pending);
        let rc_after_park = Arc::strong_count(&c1);
        for _ in 0..8 {
            assert_eq!(fut.as_mut().poll(&mut cx1), Poll::Pending);
        }
        assert_eq!(Arc::strong_count(&c1), rc_after_park);
        // `send_if_modified` returning `false` must not wake parked waiter.
        assert!(!tx.send_if_modified(|_| false));
        assert_eq!(c1.0.load(Ordering::Relaxed), 0);
    }
    // Dropping cancelled `Changed` releases stored waker and clears shard bit.
    drop(w1);
    assert_eq!(Arc::strong_count(&c1), 1);
    assert_eq!(tx.shared.state.load(Ordering::Acquire) & SHARD_MASK, 0);

    // Waker replacement: old waker dropped immediately, only new waker woken.
    let old_c = Arc::new(WakeCounter::default());
    let new_c = Arc::new(WakeCounter::default());
    let old_w = Waker::from(old_c.clone());
    let new_w = Waker::from(new_c.clone());
    {
        let mut fut = pin!(rx.changed());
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

        tx.send(1).unwrap();
        assert_eq!(old_c.0.load(Ordering::Relaxed), 0);
        assert_eq!(new_c.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            fut.as_mut().poll(&mut Context::from_waker(&new_w)),
            Poll::Ready(Ok(()))
        );
    }
    assert_eq!(*rx.borrow(), 1);
    assert_eq!(tx.shared.state.load(Ordering::Acquire) & SHARD_MASK, 0);

    // Park 64 receivers (> 32 inline WakeBatch capacity across 4 shards) and wake all.
    let mut rxs: Vec<_> = (0..64).map(|_| tx.subscribe()).collect();
    let mut counters = Vec::with_capacity(64);
    let mut futs = Vec::with_capacity(64);
    for r in &mut rxs {
        let c = Arc::new(WakeCounter::default());
        let w = Waker::from(c.clone());
        let mut fut = Box::pin(r.changed());
        assert_eq!(
            fut.as_mut().poll(&mut Context::from_waker(&w)),
            Poll::Pending
        );
        counters.push(c);
        futs.push(fut);
    }
    assert_ne!(tx.shared.state.load(Ordering::Acquire) & SHARD_MASK, 0);
    tx.send(2).unwrap();
    assert_eq!(tx.shared.state.load(Ordering::Acquire) & SHARD_MASK, 0);

    let dummy = Waker::from(Arc::new(WakeCounter::default()));
    let mut dcx = Context::from_waker(&dummy);
    for (i, (c, mut fut)) in counters.into_iter().zip(futs).enumerate() {
        assert_eq!(c.0.load(Ordering::Relaxed), 1, "receiver {i} missed wake");
        if i.is_multiple_of(3) {
            // Drop without re-polling (lock-free `woken == 1` drop path).
            drop(fut);
        } else {
            assert_eq!(fut.as_mut().poll(&mut dcx), Poll::Ready(Ok(())));
        }
    }
}

#[test]
fn delayed_drain_preserves_later_registration_bit() {
    let (tx, mut rx) = channel(0);
    let counter = Arc::new(WakeCounter::default());
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    assert_eq!(rx.poll_changed(&mut cx), Poll::Pending);

    // Pause a send between publishing and draining its claimed shard.
    let mask = {
        let mut value = tx.shared.value.write();
        *value = 1;
        tx.publish_version()
    };
    assert_ne!(mask, 0);
    assert_eq!(tx.shared.state.load(Ordering::Relaxed) & SHARD_MASK, 0);

    // Cancel the old registration and park again at the new version. The
    // receiver reuses its boxed waiter, so this is the same shard.
    rx.unlink_poll_waiter();
    rx.mark_unchanged();
    assert_eq!(rx.poll_changed(&mut cx), Poll::Pending);
    tx.shared.wake_shards(mask);
    assert_eq!(counter.0.load(Ordering::Relaxed), 1);
    assert_eq!(tx.shared.state.load(Ordering::Relaxed) & SHARD_MASK, mask);

    // The delayed drain is spurious. Re-polling must park until another send.
    assert_eq!(rx.poll_changed(&mut cx), Poll::Pending);
    tx.send(2).unwrap();
    assert_eq!(counter.0.load(Ordering::Relaxed), 2);
    assert_eq!(rx.poll_changed(&mut cx), Poll::Ready(Ok(())));
}

#[test]
fn version_wraparound_claims_waiter_without_closing() {
    let (tx, mut rx) = channel(0u64);
    let max_ver = VER_MASK;
    tx.shared.state.store(max_ver, Ordering::Relaxed);
    rx.version = max_ver;

    let c = Arc::new(WakeCounter::default());
    let w = Waker::from(c.clone());
    let mut cx = Context::from_waker(&w);
    {
        let mut fut = pin!(rx.changed());
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);

        // Sending wraps 59-bit version from `max_ver` to `0` without setting `W_CLOSED`.
        tx.send(42).unwrap();
        let state = tx.shared.state.load(Ordering::Acquire);
        assert_eq!(state & VER_MASK, 0);
        assert_eq!(state & W_CLOSED, 0);
        assert_eq!(state & SHARD_MASK, 0);
        assert_eq!(c.0.load(Ordering::Relaxed), 1);
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    }
    assert_eq!(rx.version, 0);
    assert_eq!(*rx.borrow(), 42);
}

#[test]
fn wait_for_stores_the_predicate_inline_once() {
    fn frame<const N: usize>() -> usize {
        let (_tx, mut rx) = channel(0u8);
        let mut bytes = [0; N];
        let f = move |value: &u8| {
            bytes.rotate_left(1);
            bytes[0] == *value
        };
        assert_eq!(size_of_val(&f), N);
        size_of_val(&rx.wait_for(f))
    }

    let small = frame::<1>();
    let large = frame::<1025>();
    assert_eq!(large, small + 1024);
    #[cfg(all(target_arch = "x86_64", target_os = "linux"))]
    assert!(small <= 96, "one-byte predicate frame is {small} bytes");
}

#[test]
fn wait_for_replaces_poll_changed_registration_only_when_polled() {
    let (tx, mut rx) = channel(0);
    let old = Arc::new(WakeCounter::default());
    let old_waker = Waker::from(old.clone());
    let mut old_cx = Context::from_waker(&old_waker);
    assert_eq!(rx.poll_changed(&mut old_cx), Poll::Pending);

    drop(rx.wait_for(|_| panic!("unpolled predicate")));
    tx.send(1).unwrap();
    assert_eq!(old.0.load(Ordering::Relaxed), 1);
    assert_eq!(rx.poll_changed(&mut old_cx), Poll::Ready(Ok(())));
    assert_eq!(rx.poll_changed(&mut old_cx), Poll::Pending);

    let new = Arc::new(WakeCounter::default());
    let new_waker = Waker::from(new.clone());
    let mut new_cx = Context::from_waker(&new_waker);
    {
        let mut fut = pin!(rx.wait_for(|_| false));
        assert!(fut.as_mut().poll(&mut new_cx).is_pending());
    }

    // The first poll retired the old registration, and cancellation
    // unlinked the new one.
    tx.send(2).unwrap();
    assert_eq!(old.0.load(Ordering::Relaxed), 1);
    assert_eq!(new.0.load(Ordering::Relaxed), 0);
    assert_eq!(rx.has_changed(), Ok(true));
}

#[test]
fn wait_for_immediate_waiting_and_last_value_on_close() {
    crate::test_rt::block_on(async {
        // Immediate match sees `has_changed` accurately.
        let (tx, mut rx) = channel(10u64);
        {
            let r = rx.wait_for(|v| *v == 10).await.unwrap();
            assert_eq!(*r, 10);
            assert!(!r.has_changed());
        }
        tx.send(20).unwrap();
        {
            let r = rx.wait_for(|v| *v == 20).await.unwrap();
            assert_eq!(*r, 20);
            assert!(r.has_changed());
        }

        // Wait for future value matching predicate.
        let (tx, mut rx) = channel(0u64);
        let producer = tokio::spawn(async move {
            for i in 1..=5 {
                tokio::task::yield_now().await;
                tx.send(i).unwrap();
            }
        });
        {
            let matched = rx.wait_for(|v| *v >= 4).await.unwrap();
            assert!(*matched >= 4);
            assert!(matched.has_changed());
        }
        producer.await.unwrap();

        // Final value sent just before close is still tested by `wait_for`.
        let (tx, mut rx) = channel(0u64);
        tx.send(7).unwrap();
        drop(tx);
        assert_eq!(*rx.wait_for(|v| *v == 7).await.unwrap(), 7);
        assert!(rx.wait_for(|v| *v == 8).await.is_err());

        // Parked `wait_for` sees final non-matching value before returning `Err`.
        let (tx, mut rx) = channel(0u64);
        let saw_final = Arc::new(AtomicBool::new(false));
        let saw_clone = saw_final.clone();
        let waiter = tokio::spawn(async move {
            let res = rx
                .wait_for(|v| {
                    if *v == 99 {
                        saw_clone.store(true, Ordering::Release);
                    }
                    false
                })
                .await;
            assert!(res.is_err());
        });
        tokio::task::yield_now().await;
        tx.send(99).unwrap();
        drop(tx);
        waiter.await.unwrap();
        assert!(saw_final.load(Ordering::Acquire));
    });
}

#[test]
fn sender_closed_waits_for_last_receiver_and_handles_reopen() {
    crate::test_rt::block_on(async {
        let tx = Sender::new(0u64);
        tokio::time::timeout(Duration::from_secs(1), tx.closed())
            .await
            .expect("already-closed sender returns immediately");

        let rx1 = tx.subscribe();
        let rx2 = rx1.clone();
        let tx_wait = tx.clone();
        let closed_task = tokio::spawn(async move {
            tx_wait.closed().await;
        });

        tokio::task::yield_now().await;
        drop(rx1);
        tokio::task::yield_now().await;
        assert!(!closed_task.is_finished());

        drop(rx2);
        tokio::time::timeout(Duration::from_secs(1), closed_task)
            .await
            .expect("closed() wakes when last receiver drops")
            .unwrap();
    });
}

#[cfg(feature = "tokio-coop")]
#[test]
fn ready_loops_yield_cooperatively() {
    crate::test_rt::block_on(async {
        // 1. Tight ready `changed()` loop yields to peer task.
        let (_tx, mut rx) = channel(0u64);
        let peer_ran = Arc::new(AtomicBool::new(false));
        let p = peer_ran.clone();
        let peer = tokio::spawn(async move {
            p.store(true, Ordering::Release);
        });
        let mut iters = 0usize;
        while !peer_ran.load(Ordering::Acquire) {
            rx.mark_changed();
            rx.changed().await.unwrap();
            iters += 1;
            assert!(iters < 10_000, "ready changed() loop starved peer task");
        }
        peer.await.unwrap();

        // 2. Tight immediate `wait_for()` loop yields to peer task.
        let peer_ran2 = Arc::new(AtomicBool::new(false));
        let p2 = peer_ran2.clone();
        let peer2 = tokio::spawn(async move {
            p2.store(true, Ordering::Release);
        });
        let mut iters = 0usize;
        while !peer_ran2.load(Ordering::Acquire) {
            let _ = rx.wait_for(|_| true).await.unwrap();
            iters += 1;
            assert!(
                iters < 10_000,
                "immediate wait_for() loop starved peer task"
            );
        }
        peer2.await.unwrap();

        // 3. Tight already-closed `Sender::closed()` loop yields to peer task.
        let closed_tx = Sender::new(0u64);
        let peer_ran3 = Arc::new(AtomicBool::new(false));
        let p3 = peer_ran3.clone();
        let peer3 = tokio::spawn(async move {
            p3.store(true, Ordering::Release);
        });
        let mut iters = 0usize;
        while !peer_ran3.load(Ordering::Acquire) {
            closed_tx.closed().await;
            iters += 1;
            assert!(iters < 10_000, "closed() loop starved peer task");
        }
        peer3.await.unwrap();
    });
}

#[test]
fn concurrent_fanout_cancel_and_close_stress() {
    crate::test_rt::block_on_mt(4, async {
        const TARGET: u64 = crate::test_rt::repetitions(4_000, 96);
        const RECEIVERS: usize = 16;

        let (tx, base_rx) = channel(0u64);
        let mut handles = Vec::with_capacity(RECEIVERS);

        for id in 0..RECEIVERS {
            let mut rx = base_rx.clone();
            handles.push(tokio::spawn(async move {
                let mut last = 0u64;
                let mut polls = 0usize;
                loop {
                    if id.is_multiple_of(4) && polls.is_multiple_of(5) {
                        // Frequently cancel a freshly polled `changed()` future.
                        let w = Waker::from(Arc::new(WakeCounter::default()));
                        let mut cx = Context::from_waker(&w);
                        let mut fut = pin!(rx.changed());
                        let _ = fut.as_mut().poll(&mut cx);
                    }
                    polls += 1;
                    if id % 4 == 3 && polls.is_multiple_of(7) {
                        match rx.wait_for(|v| *v > last).await {
                            Ok(r) => {
                                let val = *r;
                                assert!(val > last);
                                last = val;
                            }
                            Err(_) => break,
                        }
                    } else {
                        match rx.changed().await {
                            Ok(()) => {
                                let val = *rx.borrow_and_update();
                                assert!(val >= last);
                                last = val;
                            }
                            Err(_) => break,
                        }
                    }
                }
                assert_eq!(*rx.borrow(), TARGET);
            }));
        }
        drop(base_rx);

        let tx_shared = tx.shared.clone();
        let producer = tokio::spawn(async move {
            for i in 1..=TARGET {
                if i.is_multiple_of(3) {
                    tx.send_modify(|v| *v = i);
                } else {
                    tx.send(i).unwrap();
                }
                if i.is_multiple_of(64) {
                    tokio::task::yield_now().await;
                }
            }
            drop(tx);
        });

        tokio::time::timeout(Duration::from_secs(10), async {
            producer.await.unwrap();
            for h in handles {
                h.await.unwrap();
            }
        })
        .await
        .expect("concurrent watch stress stalled");

        // A delayed drain can leave a registration bit set even when every
        // waiter has been unlinked.
        for shard in &tx_shared.shards {
            let list = shard.lock();
            assert!(list.head.is_none() && list.tail.is_none());
        }
        assert_ne!(tx_shared.state.load(Ordering::Acquire) & W_CLOSED, 0);
    });
}
