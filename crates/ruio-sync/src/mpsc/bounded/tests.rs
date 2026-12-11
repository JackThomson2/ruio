use std::cell::Cell;
use std::future::Future;
use std::mem::size_of_val;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use crate::Barrier;
use tokio::task::JoinSet;

use super::ring::{SEQ_MASK, s_empty, seq_add};
use super::*;

const CAPS: [usize; 5] = [1, 2, 3, 16, FLAT_MAX_CAP + 16];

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
fn types_are_send_and_sync_when_payload_is_send_only() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Sender<Cell<u64>>>();
    assert_send_sync::<Receiver<Cell<u64>>>();
    assert_send_sync::<Permit<'_, Cell<u64>>>();
}

#[test]
fn send_stores_the_message_inline_once() {
    fn frame<const N: usize>() -> usize {
        let (tx, _rx) = channel(1);
        size_of_val(&tx.send([0u8; N]))
    }
    assert_eq!(frame::<1025>(), frame::<1>() + 1024);
}

#[test]
fn a_completed_send_cannot_rejoin_the_waitlist() {
    let mut cx = Context::from_waker(Waker::noop());
    for capacity in [1, 2] {
        let (tx, mut rx) = channel(capacity);
        for _ in 0..capacity {
            tx.try_send(()).unwrap();
        }
        let mut send = pin!(tx.send(()));
        assert!(send.as_mut().poll(&mut cx).is_pending());
        rx.try_recv().unwrap();
        assert_eq!(send.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
        assert!(catch_unwind(AssertUnwindSafe(|| send.as_mut().poll(&mut cx))).is_err());
        rx.try_recv().unwrap();
        tx.try_send(()).unwrap();
    }
}

#[test]
fn an_unwinding_send_releases_its_message_and_queue_position() {
    struct PanicsOnDrop;
    #[expect(
        clippy::manual_noop_waker,
        reason = "replacement must run the custom destructor"
    )]
    impl Wake for PanicsOnDrop {
        fn wake(self: Arc<Self>) {}
    }
    impl Drop for PanicsOnDrop {
        fn drop(&mut self) {
            panic!("replacing the waiter's waker");
        }
    }

    let (tx, mut rx) = channel(1);
    tx.try_send(Arc::new(())).unwrap();
    let message = Arc::new(());
    let mut send = pin!(tx.send(message.clone()));
    let waker = Waker::from(Arc::new(PanicsOnDrop));
    assert!(
        send.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(catch_unwind(AssertUnwindSafe(|| send.as_mut().poll(&mut cx))).is_err());
    assert_eq!(Arc::strong_count(&message), 1);
    rx.try_recv().unwrap();
    tx.try_send(message).unwrap();
}

#[test]
#[should_panic(expected = "buffer > 0")]
fn zero_capacity_panics() {
    let _ = channel::<u8>(0);
}

#[test]
#[should_panic(expected = "maximum capacity")]
fn oversized_capacity_panics() {
    let _ = channel::<u8>(usize::MAX);
}

#[test]
fn huge_sparse_bound_does_not_allocate_full_ring() {
    let (tx, mut rx) = channel::<[u8; 1024]>(1_000_000);
    assert_eq!(tx.max_capacity(), 1_000_000);
    assert_eq!(rx.max_capacity(), 1_000_000);
    assert_eq!(tx.capacity(), 1_000_000);
    tx.try_send([7u8; 1024]).unwrap();
    assert_eq!(rx.len(), 1);
    assert_eq!(tx.capacity(), 999_999);
    assert_eq!(rx.try_recv().unwrap()[0], 7);
    assert!(rx.is_empty());
}

#[test]
fn fifo_wraparound_and_zst_across_all_regimes() {
    crate::test_rt::block_on(async {
        for cap in CAPS {
            let (tx, mut rx) = channel::<usize>(cap);
            assert!(tx.same_channel(&tx.clone()));
            assert_eq!(tx.max_capacity(), cap);
            assert_eq!(rx.max_capacity(), cap);
            assert_eq!(tx.capacity(), cap);
            assert_eq!(rx.capacity(), cap);
            assert!(rx.is_empty());

            let rounds = (cap.min(32) * 5) + 7;
            for base in (0..rounds).step_by(cap.min(32)) {
                let chunk = (rounds - base).min(cap.min(32));
                for i in 0..chunk {
                    tx.try_send(base + i).unwrap();
                }
                assert_eq!(rx.len(), chunk);
                assert_eq!(rx.capacity(), cap - chunk);
                assert_eq!(tx.capacity(), cap - chunk);
                if chunk == cap {
                    assert_eq!(
                        tx.try_send(999_999),
                        Err(error::TrySendError::Full(999_999))
                    );
                }
                for i in 0..chunk {
                    assert_eq!(rx.recv().await, Some(base + i));
                }
                assert!(rx.is_empty());
                assert_eq!(tx.capacity(), cap);
            }

            // Zero-sized payloads.
            let (ztx, mut zrx) = channel::<()>(cap);
            let fill = cap.min(16);
            for _ in 0..fill {
                ztx.send(()).await.unwrap();
            }
            let mut buf = Vec::new();
            let mut got = 0;
            while got < fill {
                got += zrx.recv_many(&mut buf, 5).await;
            }
            assert_eq!(buf.len(), fill);
        }
    });
}

#[test]
fn ring_handles_62_bit_sequence_wraparound() {
    for cap in [2usize, 4, 8] {
        let ring = Ring::<usize>::new(cap);
        let start = SEQ_MASK - (cap as u64) + 1;
        ring.tail.0.store(start << T_SHIFT, Ordering::Relaxed);
        ring.head_pub.0.store(start, Ordering::Relaxed);
        for i in 0..cap {
            let seq = seq_add(start, i as u64);
            ring.slot(seq).stamp.store(s_empty(seq), Ordering::Relaxed);
        }
        let tx = Sender {
            inner: Inner::Ring(ring.clone()),
        };
        let mut rx = Receiver {
            inner: Inner::Ring(ring),
            head: start,
            ended: false,
        };
        for round in 0..4 {
            for i in 0..cap {
                let v = round * cap + i;
                tx.try_send(v).unwrap();
            }
            assert_eq!(rx.len(), cap);
            assert_eq!(tx.capacity(), 0);
            assert_eq!(tx.try_send(0), Err(error::TrySendError::Full(0)));
            for i in 0..cap {
                assert_eq!(rx.try_recv(), Ok(round * cap + i));
            }
            assert!(rx.is_empty());
            assert_eq!(tx.capacity(), cap);
        }
    }
}

#[test]
fn partial_batch_drain_rearms_remaining_sender() {
    let (tx, mut rx) = channel(4);
    for value in 0..4 {
        tx.try_send(value).unwrap();
    }
    let mut sends = [4, 5, 6].map(|value| Box::pin(tx.send(value)));
    let wakes = sends.each_mut().map(|send| {
        let counter = Arc::new(WakeCounter::default());
        let waker = Waker::from(counter.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(send.as_mut().poll(&mut cx).is_pending());
        counter
    });
    let mut cx = Context::from_waker(Waker::noop());
    let mut buf = Vec::new();

    assert_eq!(rx.poll_recv_many(&mut cx, &mut buf, 2), Poll::Ready(2));
    assert_eq!(buf, [0, 1]);
    assert_eq!(tx.capacity(), 0);
    assert_eq!(wakes[0].0.load(Ordering::Relaxed), 1);
    assert_eq!(wakes[1].0.load(Ordering::Relaxed), 1);
    assert_eq!(wakes[2].0.load(Ordering::Relaxed), 0);

    // Neither of the first two senders has repolled to claim its grant.
    assert_eq!(rx.try_recv(), Ok(2));
    assert_eq!(wakes[2].0.load(Ordering::Relaxed), 1);
    for send in &mut sends {
        assert_eq!(send.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    }
    for value in 3..7 {
        assert_eq!(rx.try_recv(), Ok(value));
    }
}

#[test]
fn fifo_waiter_fairness_and_no_barge_in() {
    crate::test_rt::block_on(async {
        for cap in [1usize, 2, 3, 8, FLAT_MAX_CAP + 4] {
            let (tx, mut rx) = channel::<usize>(cap);
            for i in 0..cap {
                tx.try_send(i).unwrap();
            }
            {
                let mut s1 = Box::pin(tx.send(10_001));
                let mut s2 = Some(Box::pin(tx.send(10_002)));
                let mut s3 = Box::pin(tx.send(10_003));
                assert!(crate::poll_once!(s1.as_mut()).is_pending());
                assert!(crate::poll_once!(s2.as_mut().unwrap().as_mut()).is_pending());
                assert!(crate::poll_once!(s3.as_mut()).is_pending());

                // Free one slot: s1 gets the grant; try_send must not steal it, nor s2/s3.
                assert_eq!(rx.recv().await, Some(0));
                assert_eq!(tx.try_send(99_999), Err(error::TrySendError::Full(99_999)));
                assert!(crate::poll_once!(s2.as_mut().unwrap().as_mut()).is_pending());
                assert!(crate::poll_once!(s3.as_mut()).is_pending());
                assert_eq!(crate::poll_once!(s1.as_mut()), Poll::Ready(Ok(())));

                // Cancel middle waiter (s2) while still Waiting; freeing one slot wakes s3.
                drop(s2.take());
                let expected_second = if cap == 1 { 10_001 } else { 1 };
                assert_eq!(rx.recv().await, Some(expected_second));
                assert_eq!(crate::poll_once!(s3.as_mut()), Poll::Ready(Ok(())));
            }
            drop(tx);
            let mut drained = Vec::new();
            while let Some(v) = rx.recv().await {
                drained.push(v);
            }
            assert!(!drained.contains(&10_002));
            assert_eq!(drained.last().copied(), Some(10_003));
        }
    });
}

#[test]
fn cancellation_of_waiting_and_granted_senders_preserves_capacity() {
    crate::test_rt::block_on(async {
        for cap in [1usize, 2, 3, 8, FLAT_MAX_CAP + 4] {
            let (tx, mut rx) = channel::<usize>(cap);

            // Unpolled send future never enqueues.
            let unpolled = tx.send(10_042);
            drop(unpolled);
            assert_eq!(rx.try_recv(), Err(error::TryRecvError::Empty));

            for i in 0..cap {
                tx.try_send(i).unwrap();
            }

            // Cancel a Waiting sender in the middle, front, and back of the FIFO.
            {
                let mut f1 = Box::pin(tx.send(10_010));
                let mut f2 = Box::pin(tx.send(10_020));
                let mut f3 = Box::pin(tx.send(10_030));
                assert!(crate::poll_once!(f1.as_mut()).is_pending());
                assert!(crate::poll_once!(f2.as_mut()).is_pending());
                assert!(crate::poll_once!(f3.as_mut()).is_pending());
                drop(f2);
                drop(f1);
                drop(f3);
            }
            assert_eq!(rx.len(), cap);
            assert_eq!(tx.capacity(), 0);

            // Cancel a Granted sender when NO other waiter is queued -> slot immediately reusable.
            {
                let mut f = Box::pin(tx.send(10_077));
                assert!(crate::poll_once!(f.as_mut()).is_pending());
                assert_eq!(rx.recv().await, Some(0)); // grants `f`
                assert_eq!(tx.try_send(10_088), Err(error::TrySendError::Full(10_088)));
                drop(f); // releases grant immediately without delivering 10_077
            }
            assert_eq!(tx.capacity(), 1);
            assert_eq!(tx.try_send(10_088), Ok(()));
            assert_eq!(tx.capacity(), 0);

            // Cancel a Granted sender when ANOTHER waiter IS queued -> grant transfers to next.
            {
                let w2 = Arc::new(WakeCounter::default());
                let waker2 = Waker::from(w2.clone());
                let mut f1 = Box::pin(tx.send(10_201));
                let mut f2 = Box::pin(tx.send(10_202));
                assert!(crate::poll_once!(f1.as_mut()).is_pending());
                assert_eq!(
                    f2.as_mut().poll(&mut Context::from_waker(&waker2)),
                    Poll::Pending
                );
                let popped = rx.recv().await.unwrap();
                assert!(popped == 1 || popped == 10_088);
                assert_eq!(w2.0.load(Ordering::Relaxed), 0);
                drop(f1); // transfers grant to f2 and wakes w2
                assert_eq!(w2.0.load(Ordering::Relaxed), 1);
                assert_eq!(
                    f2.as_mut().poll(&mut Context::from_waker(&waker2)),
                    Poll::Ready(Ok(()))
                );
            }

            // Drain everything and ensure cancelled values never appeared.
            drop(tx);
            let mut rest = Vec::new();
            while let Some(v) = rx.recv().await {
                rest.push(v);
            }
            assert!(rest.contains(&10_202));
            for forbidden in [10_042, 10_010, 10_020, 10_030, 10_077, 10_201] {
                assert!(
                    !rest.contains(&forbidden),
                    "cancelled value {forbidden} leaked"
                );
            }
        }
    });
}

#[test]
fn close_and_cancel_release_pinned_sender() {
    struct CountDrop(Arc<AtomicUsize>);
    impl Drop for CountDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    for cap in [1, 2] {
        for close_first in [false, true] {
            let (tx, mut rx) = channel(cap);
            for _ in 0..cap {
                tx.try_send(None).unwrap();
            }
            let drops = Arc::new(AtomicUsize::new(0));
            let wake = Arc::new(WakeCounter::default());
            let mut first = pin!(tx.reserve());
            let mut cancelled = Box::pin(tx.send(Some(CountDrop(drops.clone()))));
            let mut last = pin!(tx.reserve());
            let mut cx = Context::from_waker(Waker::noop());
            assert!(first.as_mut().poll(&mut cx).is_pending());
            let waker = Waker::from(wake.clone());
            assert!(
                cancelled
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            drop(waker);
            assert!(last.as_mut().poll(&mut cx).is_pending());

            if close_first {
                rx.close();
            }
            // Free the middle node while the surrounding futures still live.
            drop(cancelled);
            if !close_first {
                rx.close();
            }
            assert_eq!(wake.0.load(Ordering::Relaxed), usize::from(close_first));
            assert_eq!(Arc::strong_count(&wake), 1);
            assert_eq!(drops.load(Ordering::Relaxed), 1);
            assert!(matches!(first.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
            assert!(matches!(last.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
        }
    }
}

#[test]
fn waker_replacement_wakes_only_current_waker() {
    for cap in [1usize, 4, FLAT_MAX_CAP + 4] {
        let (tx, mut rx) = channel::<usize>(cap);
        let stale_rx = Arc::new(WakeCounter::default());
        let cur_rx = Arc::new(WakeCounter::default());
        let poll_rx = |rx: &mut Receiver<usize>, c: &Arc<WakeCounter>| {
            let w = Waker::from(c.clone());
            pin!(rx.recv()).as_mut().poll(&mut Context::from_waker(&w))
        };
        assert_eq!(poll_rx(&mut rx, &stale_rx), Poll::Pending);
        assert_eq!(poll_rx(&mut rx, &cur_rx), Poll::Pending);
        tx.try_send(1).unwrap();
        assert_eq!(stale_rx.0.load(Ordering::Relaxed), 0);
        assert_eq!(cur_rx.0.load(Ordering::Relaxed), 1);
        assert_eq!(poll_rx(&mut rx, &cur_rx), Poll::Ready(Some(1)));

        // Sender waker replacement while full.
        for i in 0..cap {
            tx.try_send(i).unwrap();
        }
        let stale_tx = Arc::new(WakeCounter::default());
        let cur_tx = Arc::new(WakeCounter::default());
        let mut send = pin!(tx.send(99));
        let sw = Waker::from(stale_tx.clone());
        let cw = Waker::from(cur_tx.clone());
        assert_eq!(
            send.as_mut().poll(&mut Context::from_waker(&sw)),
            Poll::Pending
        );
        assert_eq!(
            send.as_mut().poll(&mut Context::from_waker(&cw)),
            Poll::Pending
        );
        assert_eq!(rx.try_recv(), Ok(0));
        assert_eq!(stale_tx.0.load(Ordering::Relaxed), 0);
        assert_eq!(cur_tx.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            send.as_mut().poll(&mut Context::from_waker(&cw)),
            Poll::Ready(Ok(()))
        );
    }
}

#[test]
fn permits_close_eof_and_drop_semantics() {
    crate::test_rt::block_on(async {
        for cap in [1usize, 2, 4, FLAT_MAX_CAP + 4] {
            // Case 1: permit.send after rx.close() still delivers before EOF.
            let (tx, mut rx) = channel::<usize>(cap);
            let permit = tx.try_reserve().unwrap();
            assert_eq!(rx.len(), 0);
            assert_eq!(rx.capacity(), cap - 1);
            assert_eq!(tx.capacity(), cap - 1);
            if cap == 1 {
                assert!(matches!(
                    tx.try_reserve(),
                    Err(error::TrySendError::Full(()))
                ));
            }

            let clone = tx.clone();
            let mut c1 = pin!(tx.closed());
            let mut c2 = pin!(clone.closed());
            let wakes = [c1.as_mut(), c2.as_mut()].map(|wait| {
                let counter = Arc::new(WakeCounter::default());
                let waker = Waker::from(counter.clone());
                assert!(wait.poll(&mut Context::from_waker(&waker)).is_pending());
                counter
            });

            rx.close();
            assert!(tx.is_closed() && rx.is_closed());
            assert!(wakes.iter().all(|w| w.0.load(Ordering::Relaxed) != 0));
            assert!(crate::poll_once!(c1).is_ready());
            assert!(crate::poll_once!(c2).is_ready());
            // Sticky notification for late callers.
            assert!(crate::poll_once!(pin!(tx.closed())).is_ready());
            assert_eq!(tx.try_send(9), Err(error::TrySendError::Closed(9)));
            assert!(matches!(
                tx.try_reserve(),
                Err(error::TrySendError::Closed(()))
            ));

            // Still not EOF while `permit` is live.
            assert_eq!(rx.try_recv(), Err(error::TryRecvError::Empty));
            let rw = Arc::new(WakeCounter::default());
            let waker = Waker::from(rw.clone());
            assert_eq!(
                rx.poll_recv(&mut Context::from_waker(&waker)),
                Poll::Pending
            );
            permit.send(55);
            assert_eq!(rw.0.load(Ordering::Relaxed), 1);
            assert_eq!(rx.recv().await, Some(55));
            assert_eq!(rx.try_recv(), Err(error::TryRecvError::Disconnected));
            assert_eq!(rx.recv().await, None);

            // Case 2: dropping last live permit after rx.close() wakes rx for EOF.
            let (tx, mut rx) = channel::<usize>(cap);
            let permit = tx.reserve().await.unwrap();
            rx.close();
            let rw = Arc::new(WakeCounter::default());
            let waker = Waker::from(rw.clone());
            assert_eq!(
                rx.poll_recv(&mut Context::from_waker(&waker)),
                Poll::Pending
            );
            drop(permit);
            assert_eq!(rw.0.load(Ordering::Relaxed), 1);
            assert_eq!(rx.recv().await, None);

            // Case 3: permit.send after drop(rx) immediately drops payload.
            let payload = Arc::new(());
            let (tx, rx) = channel::<Arc<()>>(cap);
            let permit = tx.try_reserve().unwrap();
            drop(rx);
            permit.send(payload.clone());
            assert_eq!(Arc::strong_count(&payload), 1);

            // Case 4: rx.close() wakes blocked senders and revokes unpolled grants.
            let (tx, mut rx) = channel::<usize>(cap);
            for i in 0..cap {
                tx.try_send(i).unwrap();
            }
            let mut granted_fut = pin!(tx.send(500));
            let mut waiting_fut = pin!(tx.send(501));
            assert!(crate::poll_once!(&mut granted_fut).is_pending());
            assert!(crate::poll_once!(&mut waiting_fut).is_pending());
            assert_eq!(rx.recv().await, Some(0)); // marks granted_fut NODE_GRANTED
            rx.close();
            // Even before polling granted_fut, draining existing items reaches EOF cleanly.
            for i in 1..cap {
                assert_eq!(rx.recv().await, Some(i));
            }
            assert_eq!(rx.recv().await, None);
            assert_eq!(
                crate::poll_once!(&mut waiting_fut),
                Poll::Ready(Err(error::SendError(501)))
            );
            assert_eq!(
                crate::poll_once!(&mut granted_fut),
                Poll::Ready(Err(error::SendError(500)))
            );
        }
    });
}

#[test]
fn ring_mid_write_try_recv_waits_and_late_publish_after_drop_does_not_leak() {
    struct NotifySlowPath(mpsc::Sender<()>);

    impl Wake for NotifySlowPath {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }

    let ring = Ring::<usize>::new(4);
    let mut rx = Receiver {
        inner: Inner::Ring(ring.clone()),
        head: 0,
        ended: false,
    };
    let claimed = match ring.try_claim_fast() {
        Ok(seq) => seq,
        Err(_) => panic!("expected claim"),
    };
    // A later producer may finish while the head ticket is still being written.
    ring.try_send(5678).unwrap();
    assert_eq!(rx.len(), 2);

    // Install an async waker that try_recv wakes before parking. Do not
    // publish the head ticket until try_recv has reached that slow path.
    let (notify, slow_path) = mpsc::channel();
    let waker = Waker::from(Arc::new(NotifySlowPath(notify)));
    assert!(rx.poll_recv(&mut Context::from_waker(&waker)).is_pending());
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| rx.try_recv());
        let reached_slow_path = slow_path.recv_timeout(Duration::from_secs(5));
        // SAFETY: We exclusively claimed `claimed` above.
        unsafe { ring.write_slot(claimed, 1234) };
        assert_eq!(reached_slow_path, Ok(()));
        assert_eq!(reader.join().unwrap(), Ok(1234));
    });
    assert_eq!(rx.try_recv(), Ok(5678));

    // Now simulate drop(rx) while a writer holds an unpublished ticket.
    let payload = Arc::new(());
    let ring2 = Ring::<Arc<()>>::new(4);
    let rx2 = Receiver {
        inner: Inner::Ring(ring2.clone()),
        head: 0,
        ended: false,
    };
    let seq = match ring2.try_claim_fast() {
        Ok(seq) => seq,
        Err(_) => panic!("expected claim"),
    };
    drop(rx2);
    // SAFETY: We exclusively claimed `seq`; `drop(rx2)` stamped `s_dropped(seq)`.
    unsafe { ring2.write_slot(seq, payload.clone()) };
    assert_eq!(Arc::strong_count(&payload), 1);
}

#[test]
fn abandoned_payloads_can_reenter_or_unwind_without_leaking() {
    struct OnDrop(Option<Box<dyn FnOnce() + Send>>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            if let Some(cb) = self.0.take() {
                cb();
            }
        }
    }

    for cap in [1usize, 4, FLAT_MAX_CAP + 4] {
        let (tx, rx) = channel::<OnDrop>(cap);
        let saw_closed = Arc::new(AtomicBool::new(false));
        let flag = saw_closed.clone();
        let nested = tx.clone();
        tx.try_send(OnDrop(Some(Box::new(move || {
            flag.store(
                matches!(
                    nested.try_send(OnDrop(None)),
                    Err(error::TrySendError::Closed(_))
                ),
                Ordering::Relaxed,
            );
        }))))
        .unwrap();
        let tail_guard = Arc::new(());
        if cap >= 3 {
            tx.try_send(OnDrop(Some(Box::new(|| panic!("boom")))))
                .unwrap();
            let g = tail_guard.clone();
            tx.try_send(OnDrop(Some(Box::new(move || drop(g)))))
                .unwrap();
            assert!(catch_unwind(AssertUnwindSafe(|| drop(rx))).is_err());
        } else {
            drop(rx);
        }
        assert!(saw_closed.load(Ordering::Relaxed));
        assert_eq!(Arc::strong_count(&tail_guard), 1);
    }
}

#[test]
fn recv_many_and_poll_recv_many_preserve_existing_buffer() {
    crate::test_rt::block_on(async {
        for cap in [1usize, 4, FLAT_MAX_CAP + 4] {
            let (tx, mut rx) = channel::<usize>(cap);
            let mut buf = vec![999];
            assert_eq!(rx.recv_many(&mut buf, 0).await, 0);
            assert_eq!(buf, [999]);

            let n = cap.min(4);
            for i in 0..n {
                tx.try_send(i).unwrap();
            }
            let got = rx.recv_many(&mut buf, 2).await;
            assert_eq!(got, n.min(2));
            assert_eq!(buf[0], 999);
            assert_eq!(&buf[1..], &(0..got).collect::<Vec<_>>()[..]);

            drop(tx);
            while rx.recv_many(&mut buf, 8).await > 0 {}
            let mut expected = vec![999];
            expected.extend(0..n);
            assert_eq!(buf, expected);
            assert_eq!(rx.recv_many(&mut buf, 8).await, 0);

            // Also cover poll_recv_many directly (limit 0, pending, ready, EOF).
            let (tx, mut rx) = channel::<usize>(cap);
            let wc = Arc::new(WakeCounter::default());
            let waker = Waker::from(wc.clone());
            let mut cx = Context::from_waker(&waker);
            let mut pbuf = vec![77];
            assert_eq!(rx.poll_recv_many(&mut cx, &mut pbuf, 0), Poll::Ready(0));
            assert_eq!(rx.poll_recv_many(&mut cx, &mut pbuf, 4), Poll::Pending);
            tx.try_send(11).unwrap();
            assert_eq!(wc.0.load(Ordering::Relaxed), 1);
            assert_eq!(rx.poll_recv_many(&mut cx, &mut pbuf, 4), Poll::Ready(1));
            assert_eq!(pbuf, [77, 11]);
            drop(tx);
            assert_eq!(rx.poll_recv_many(&mut cx, &mut pbuf, 4), Poll::Ready(0));
        }
    });
}

#[cfg(feature = "tokio-coop")]
#[test]
fn full_channel_yields_cooperatively() {
    crate::test_rt::block_on(async {
        for cap in [1024usize, FLAT_MAX_CAP + 4096] {
            for limit in [1usize, 32] {
                let (tx, mut rx) = channel::<()>(cap);
                for _ in 0..cap {
                    tx.try_send(()).unwrap();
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
                    if cap / limit > 128 {
                        assert!(at_first_yield < cap, "cap={cap} limit={limit}");
                    }
                    assert_eq!(consumed.load(Ordering::Relaxed), cap);
                })
                .await
                .unwrap();
            }
        }
        // Also verify async `send()` yields cooperatively when filling a large ring.
        let (tx, _rx) = channel::<()>(1024);
        tokio::spawn(async move {
            let sent = AtomicUsize::new(0);
            let fill = async {
                for _ in 0..1024 {
                    tx.send(()).await.unwrap();
                    sent.fetch_add(1, Ordering::Relaxed);
                }
            };
            let ((), at_first_yield) =
                crate::test_rt::join_biased(fill, async { sent.load(Ordering::Relaxed) }).await;
            assert!(at_first_yield < 1024);
            assert_eq!(sent.load(Ordering::Relaxed), 1024);
        })
        .await
        .unwrap();
    });
}

#[test]
fn blocking_send_and_blocking_recv_work_without_runtime() {
    for cap in [1usize, 2, FLAT_MAX_CAP + 4] {
        let (tx, mut rx) = channel::<usize>(cap);
        let producer = std::thread::spawn(move || {
            for i in 0..200 {
                tx.blocking_send(i).unwrap();
            }
        });
        let mut got = Vec::with_capacity(200);
        while let Some(v) = rx.blocking_recv() {
            got.push(v);
        }
        producer.join().unwrap();
        assert_eq!(got, (0..200).collect::<Vec<_>>());

        // Blocking send errors once receiver drops while full.
        let (tx, rx) = channel::<usize>(cap);
        for i in 0..cap {
            tx.try_send(i).unwrap();
        }
        let sender = std::thread::spawn(move || tx.blocking_send(777));
        std::thread::sleep(Duration::from_millis(5));
        drop(rx);
        assert_eq!(sender.join().unwrap(), Err(error::SendError(777)));
    }
}

#[test]
fn concurrent_mixed_ops_stress_preserves_fifo_and_drops() {
    crate::test_rt::block_on_mt(4, async {
        const PRODUCERS: usize = 4;
        const PER_PRODUCER: usize = crate::test_rt::repetitions(2000, 16);

        for cap in [1usize, 2, 3, 8, 32, FLAT_MAX_CAP + 8] {
            let live = Arc::new(());
            let (tx, mut rx) = channel::<(usize, usize, Arc<()>)>(cap);
            let gate = Arc::new(Barrier::new(PRODUCERS + 1));
            let mut tasks = JoinSet::new();
            for p in 0..PRODUCERS {
                let (tx, gate, live) = (tx.clone(), gate.clone(), live.clone());
                tasks.spawn(async move {
                    gate.wait().await;
                    for seq in 0..PER_PRODUCER {
                        let msg = (p, seq, live.clone());
                        match (seq + p) % 5 {
                            0 => tx.send(msg).await.unwrap(),
                            1 => {
                                if let Err(error::TrySendError::Full(m)) = tx.try_send(msg) {
                                    tx.send(m).await.unwrap();
                                }
                            }
                            2 => {
                                let permit = tx.reserve().await.unwrap();
                                if seq.is_multiple_of(10) {
                                    // Drop a reserved permit occasionally, then resend.
                                    drop(permit);
                                    tx.send(msg).await.unwrap();
                                } else {
                                    permit.send(msg);
                                }
                            }
                            3 => match tx.try_reserve() {
                                Ok(permit) => permit.send(msg),
                                Err(error::TrySendError::Full(())) => tx.send(msg).await.unwrap(),
                                Err(error::TrySendError::Closed(())) => panic!("unexpected close"),
                            },
                            _ => {
                                // Exercise cancellation of a polled send; if it succeeded
                                // immediately we are done, otherwise drop (cancel) and resend.
                                let sent_now = {
                                    let probe = pin!(tx.send((p, seq, live.clone())));
                                    matches!(crate::poll_once!(probe), Poll::Ready(Ok(())))
                                };
                                if !sent_now {
                                    tx.send(msg).await.unwrap();
                                }
                            }
                        }
                    }
                });
            }
            drop(tx);
            tokio::time::timeout(Duration::from_secs(30), async {
                gate.wait().await;
                let mut next = [0usize; PRODUCERS];
                let mut buf = Vec::with_capacity(16);
                let mut total = 0usize;
                let mut step = 0usize;
                loop {
                    step += 1;
                    if step.is_multiple_of(3) {
                        buf.clear();
                        let n = rx.recv_many(&mut buf, 16).await;
                        if n == 0 {
                            break;
                        }
                        for (p, seq, _tok) in buf.drain(..) {
                            assert_eq!(seq, next[p], "cap={cap} p={p}");
                            next[p] += 1;
                        }
                        total += n;
                    } else if step.is_multiple_of(7) {
                        match rx.try_recv() {
                            Ok((p, seq, _tok)) => {
                                assert_eq!(seq, next[p], "cap={cap} p={p}");
                                next[p] += 1;
                                total += 1;
                            }
                            Err(error::TryRecvError::Empty) => {}
                            Err(error::TryRecvError::Disconnected) => break,
                        }
                    } else {
                        let Some((p, seq, _tok)) = rx.recv().await else {
                            break;
                        };
                        assert_eq!(seq, next[p], "cap={cap} p={p}");
                        next[p] += 1;
                        total += 1;
                    }
                }
                assert_eq!(total, PRODUCERS * PER_PRODUCER, "cap={cap}");
                assert_eq!(next, [PER_PRODUCER; PRODUCERS], "cap={cap}");
                tasks.join_all().await;
            })
            .await
            .unwrap_or_else(|_| panic!("stress test timed out for cap={cap}"));
            assert_eq!(Arc::strong_count(&live), 1, "payload leaked for cap={cap}");
        }
    });
}
