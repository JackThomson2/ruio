#[test]
fn the_prefix_and_its_continuation_form_one_fifo() {
    crate::test_rt::block_on(async {
        use super::*;

        let (tx, mut rx) = unbounded_channel();
        let other = tx.clone();
        tx.send(0).unwrap();
        other.send(1).unwrap();
        assert_eq!(rx.recv().await, Some(0));
        tx.send(2).unwrap(); // 1 is reader-local, 2 is in the shared prefix.
        other
            .0
            .send_locked(other.0.shared.prefix.lock(), true, 3)
            .unwrap();
        tx.send(4).unwrap();
        let mut seen = vec![0];
        while seen.len() < 5 {
            assert!(rx.recv_many(&mut seen, 32).await > 0);
        }
        assert_eq!(seen, [0, 1, 2, 3, 4]);

        // Polling an empty tail retires it. Cancel that receive, switch a second
        // time with an unread prefix, then close with a ticket still queued.
        assert!(crate::poll_once!(std::pin::pin!(rx.recv())).is_pending());
        tx.send(5).unwrap();
        other
            .0
            .send_locked(other.0.shared.prefix.lock(), true, 6)
            .unwrap();
        drop(other);
        drop(tx);
        while rx.recv_many(&mut seen, 32).await != 0 {}
        assert_eq!(seen, [0, 1, 2, 3, 4, 5, 6]);
    });
}

#[test]
fn both_promotion_and_last_close_wake_the_current_waiter() {
    use super::*;
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    #[derive(Default)]
    struct Counter(AtomicUsize);
    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let (tx, mut rx) = unbounded_channel();
    let stale = Arc::new(Counter::default());
    let current = Arc::new(Counter::default());
    let poll = |rx: &mut UnboundedReceiver<_>, counter: &Arc<Counter>| {
        let waker = Waker::from(counter.clone());
        std::pin::pin!(rx.recv())
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
    };
    assert_eq!(poll(&mut rx, &stale), Poll::Pending);
    assert_eq!(poll(&mut rx, &current), Poll::Pending);
    tx.0.send_locked(tx.0.shared.prefix.lock(), true, 1)
        .unwrap();
    assert_eq!(current.0.load(Ordering::Relaxed), 1);
    assert_eq!(poll(&mut rx, &current), Poll::Ready(Some(1)));
    assert_eq!(poll(&mut rx, &current), Poll::Pending);
    drop(tx.clone());
    assert_eq!(current.0.load(Ordering::Relaxed), 1);
    drop(tx);
    assert_eq!(current.0.load(Ordering::Relaxed), 2);
    assert_eq!(poll(&mut rx, &current), Poll::Ready(None));
    assert_eq!(stale.0.load(Ordering::Relaxed), 0);
}

#[test]
fn dropping_the_reader_releases_both_queues_and_rejects_a_late_publication() {
    crate::test_rt::block_on(async {
        use super::*;

        let payload = Arc::new(());
        let (tx, mut rx) = unbounded_channel();
        tx.send(payload.clone()).unwrap();
        tx.send(payload.clone()).unwrap();
        drop(rx.recv().await.unwrap());
        tx.send(payload.clone()).unwrap();
        tx.0.send_locked(tx.0.shared.prefix.lock(), true, payload.clone())
            .unwrap();
        let striped = tx.0.striped.get().unwrap();
        let outstanding = striped.reserve(false).unwrap();
        drop(rx);
        assert_eq!(Arc::strong_count(&payload), 1);
        assert!(Arc::ptr_eq(
            &striped.publish(outstanding, payload.clone()).unwrap_err(),
            &payload
        ));
        assert!(Arc::ptr_eq(
            &tx.send(payload.clone()).unwrap_err().0,
            &payload
        ));
    });
}

#[test]
fn abandoned_payloads_can_reenter_or_unwind_without_leaking_later_lanes() {
    use super::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicBool, Ordering};

    struct OnDrop(Option<Box<dyn FnOnce() + Send>>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            if let Some(callback) = self.0.take() {
                callback();
            }
        }
    }

    let (tx, rx) = unbounded_channel();
    let closed = Arc::new(AtomicBool::new(false));
    let observed = closed.clone();
    let nested = tx.clone();
    assert!(
        tx.send(OnDrop(Some(Box::new(move || {
            observed.store(nested.send(OnDrop(None)).is_err(), Ordering::Relaxed);
        }))))
        .is_ok()
    );
    assert!(
        tx.0.send_locked(
            tx.0.shared.prefix.lock(),
            true,
            OnDrop(Some(Box::new(|| panic!("payload"))))
        )
        .is_ok()
    );
    let payload = Arc::new(());
    let queued = payload.clone();
    assert!(
        tx.send(OnDrop(Some(Box::new(move || drop(queued)))))
            .is_ok()
    );

    assert!(catch_unwind(AssertUnwindSafe(|| drop(rx))).is_err());
    assert!(closed.load(Ordering::Relaxed));
    assert_eq!(Arc::strong_count(&payload), 1);
}

#[test]
fn racing_producers_resume_after_idle_or_cancelled_reads() {
    crate::test_rt::block_on_mt(4, async {
        use super::*;
        use crate::Barrier;
        use std::time::Duration;
        use tokio::task::JoinSet;

        const WRITERS: usize = 4;
        const WAVES: usize = crate::test_rt::repetitions(64, 3);
        let (tx, mut rx) = unbounded_channel();
        let gate = Arc::new(Barrier::new(WRITERS + 1));
        let mut tasks = JoinSet::new();
        for id in 0..WRITERS {
            let (tx, gate) = (tx.clone(), gate.clone());
            tasks.spawn(async move {
                for wave in 0..WAVES {
                    gate.wait().await;
                    for i in 0..32 {
                        tx.send((wave, id, i)).unwrap();
                    }
                }
            });
        }
        drop(tx);
        tokio::time::timeout(Duration::from_secs(30), async {
            for wave in 0..WAVES {
                if wave % 2 == 0 {
                    assert!(crate::poll_once!(std::pin::pin!(rx.recv())).is_pending());
                }
                gate.wait().await;
                let mut next = [0; WRITERS];
                for _ in 0..32 * WRITERS {
                    let (w, id, i) = rx.recv().await.unwrap();
                    assert_eq!((w, i), (wave, next[id]));
                    next[id] += 1;
                }
                assert_eq!(next, [32; WRITERS]);
            }
            assert_eq!(rx.recv().await, None);
            tasks.join_all().await;
        })
        .await
        .unwrap();
    });
}

#[test]
fn spent_budget_leaves_the_local_backlog_in_order() {
    use super::*;

    let (tx, mut rx) = unbounded_channel();
    for item in 1..=3 {
        tx.send(item).unwrap();
    }
    assert_eq!(rx.try_recv(), Ok(1));
    drop(tx);

    let mut cx = Context::from_waker(Waker::noop());
    crate::coop::budgeted(|| {
        while let Poll::Ready(step) = poll_proceed(&mut cx) {
            step.made_progress();
        }
        // Both entry points must yield before removing a local item.
        assert_eq!(std::pin::pin!(rx.recv()).poll(&mut cx), Poll::Pending);
        assert!(rx.poll_recv(&mut cx).is_pending());
    });
    assert_eq!(rx.poll_recv(&mut cx), Poll::Ready(Some(2)));
    let last = std::pin::pin!(rx.recv()).poll(&mut cx);
    assert_eq!(last, Poll::Ready(Some(3)));
    assert_eq!(rx.poll_recv(&mut cx), Poll::Ready(None));
}

#[cfg(feature = "tokio-coop")]
#[test]
fn a_full_queue_yields_even_when_receiving_batches() {
    crate::test_rt::block_on(async {
        use super::*;
        use std::sync::atomic::{AtomicUsize, Ordering};

        for striped in [false, true] {
            for limit in [1, 32] {
                let (tx, mut rx) = if striped {
                    striped_channel()
                } else {
                    unbounded_channel()
                };
                const N: usize = 16_384;
                for _ in 0..N {
                    tx.send(()).unwrap();
                }
                drop(tx);
                tokio::spawn(async move {
                    let consumed = AtomicUsize::new(0);
                    let drain = async {
                        let mut batch = Vec::with_capacity(limit);
                        loop {
                            let n = if limit == 1 {
                                usize::from(rx.recv().await.is_some())
                            } else {
                                batch.clear();
                                rx.recv_many(&mut batch, limit).await
                            };
                            if n == 0 {
                                break;
                            }
                            consumed.fetch_add(n, Ordering::Relaxed);
                        }
                    };
                    let ((), at_first_yield) = crate::test_rt::join_biased(drain, async {
                        consumed.load(Ordering::Relaxed)
                    })
                    .await;
                    assert!(at_first_yield < N);
                    assert_eq!(consumed.load(Ordering::Relaxed), N);
                })
                .await
                .unwrap();
            }
        }
    });
}

#[test]
fn explicit_close_stops_reservations_and_drains_the_reserved_tail() {
    crate::test_rt::block_on(async {
        use super::*;
        use error::TryRecvError::Disconnected;
        let (tx, mut rx) = unbounded_channel();
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        assert_eq!(rx.try_recv(), Ok(1)); // 2 is now reader-local.
        tx.send(3).unwrap();
        tx.0.send_locked(tx.0.shared.prefix.lock(), true, 4)
            .unwrap();
        let stripe = tx.0.striped.get().unwrap();
        let ticket = stripe.reserve(false).unwrap();
        tx.send(6).unwrap();
        let clone = tx.clone();
        let mut first = std::pin::pin!(tx.closed());
        let mut second = std::pin::pin!(clone.closed());
        assert!(crate::poll_once!(&mut first).is_pending());
        assert!(crate::poll_once!(&mut second).is_pending());
        rx.close();
        assert!(crate::poll_once!(first).is_ready() && crate::poll_once!(second).is_ready());
        assert!(tx.is_closed() && rx.is_closed() && clone.same_channel(&tx));
        assert_eq!(clone.send(7).unwrap_err().0, 7);
        assert_eq!(rx.len(), 5);
        for n in 2..=4 {
            assert_eq!(rx.try_recv(), Ok(n));
        }
        assert!(crate::poll_once!(std::pin::pin!(rx.recv())).is_pending());
        assert_eq!(rx.len(), 2);
        std::thread::scope(|scope| {
            let next = scope.spawn(|| rx.try_recv());
            stripe.publish(ticket, 5).unwrap();
            assert_eq!(next.join().unwrap(), Ok(5));
        });
        assert_eq!(rx.recv().await, Some(6));
        assert!(rx.is_empty());
        assert_eq!(rx.try_recv(), Err(Disconnected));
        assert_eq!(rx.recv().await, None);
    });
}

#[test]
fn a_blocking_reader_drains_and_detects_last_sender_drop() {
    use super::*;
    let (tx, mut rx) = unbounded_channel();
    let thread = std::thread::spawn(move || {
        assert_eq!(rx.blocking_recv(), Some("queued"));
        assert_eq!(rx.blocking_recv(), None);
    });
    tx.send("queued").unwrap();
    drop(tx);
    thread.join().unwrap();
}

#[test]
fn error_types_match_expected_formatting_and_conversions() {
    use super::error::{SendError, SendTimeoutError, TryRecvError, TrySendError};

    let send_err = SendError(42u32);
    assert_eq!(send_err, SendError(42u32));
    assert_eq!(send_err.to_string(), "channel closed");
    assert_eq!(format!("{send_err:?}"), "SendError { .. }");

    let try_closed: TrySendError<u32> = send_err.into();
    assert_eq!(try_closed, TrySendError::Closed(42));
    assert_eq!(try_closed.to_string(), "channel closed");
    assert_eq!(format!("{try_closed:?}"), "\"Closed(..)\"");
    assert_eq!(try_closed.into_inner(), 42);

    let try_full = TrySendError::Full(7u32);
    assert_eq!(try_full.to_string(), "no available capacity");
    assert_eq!(format!("{try_full:?}"), "\"Full(..)\"");
    assert_eq!(try_full.into_inner(), 7);

    assert_eq!(
        TryRecvError::Empty.to_string(),
        "receiving on an empty channel"
    );
    assert_eq!(
        TryRecvError::Disconnected.to_string(),
        "receiving on a closed channel"
    );

    let timeout = SendTimeoutError::Timeout(9u32);
    assert_eq!(timeout.to_string(), "timed out waiting on send operation");
    assert_eq!(format!("{timeout:?}"), "\"Timeout(..)\"");
    assert_eq!(timeout.into_inner(), 9);

    let closed = SendTimeoutError::Closed(10u32);
    assert_eq!(closed.to_string(), "channel closed");
    assert_eq!(format!("{closed:?}"), "\"Closed(..)\"");
    assert_eq!(closed.into_inner(), 10);
}
