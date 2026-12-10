use std::cell::Cell;
use std::future::Future;
use std::marker::PhantomPinned;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker};
use std::time::Duration;

use crate::Barrier;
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
fn marker_traits_and_handle_sizes() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_unpin<T: Unpin>() {}

    assert_send_sync::<Sender<Cell<u64>>>();
    assert_send_sync::<Receiver<Cell<u64>>>();
    assert_unpin::<Sender<PhantomPinned>>();
    assert_unpin::<Receiver<PhantomPinned>>();

    // Niche optimization keeps both handles and `Option` wrappers pointer-sized.
    assert_eq!(
        std::mem::size_of::<Sender<u64>>(),
        std::mem::size_of::<usize>()
    );
    assert_eq!(
        std::mem::size_of::<Option<Sender<u64>>>(),
        std::mem::size_of::<usize>()
    );
    assert_eq!(
        std::mem::size_of::<Receiver<u64>>(),
        std::mem::size_of::<usize>()
    );
}

#[test]
fn closed_only_holds_the_sender_borrow() {
    let (mut tx, _rx) = channel::<u8>();
    assert_eq!(size_of_val(&tx.closed()), size_of::<&mut Sender<u8>>());
}

#[test]
fn send_before_recv_zst_large_and_overaligned() {
    // ZST
    let (tx, mut rx) = channel::<()>();
    assert!(rx.is_empty());
    assert!(!rx.is_terminated());
    assert!(!tx.is_closed());
    tx.send(()).unwrap();
    assert!(!rx.is_empty());
    assert_eq!(rx.try_recv(), Ok(()));
    assert!(rx.is_empty());
    assert!(rx.is_terminated());
    assert_eq!(rx.try_recv(), Err(error::TryRecvError::Closed));

    // Large payload (> 320 B pool cap, bypasses TLS pool)
    let (tx, mut rx) = channel::<[u8; 1024]>();
    tx.send([0x5a; 1024]).unwrap();
    assert_eq!(rx.try_recv().unwrap()[1023], 0x5a);

    // Over-aligned payload (> 16 B pool alignment, bypasses TLS pool)
    #[repr(align(64))]
    #[derive(Debug, PartialEq)]
    struct Aligned64(u64);
    let (tx, mut rx) = channel::<Aligned64>();
    tx.send(Aligned64(99)).unwrap();
    assert_eq!(rx.try_recv(), Ok(Aligned64(99)));
}

#[test]
fn drop_tx_and_drop_rx_semantics() {
    let (tx, mut rx) = channel::<u64>();
    assert_eq!(rx.try_recv(), Err(error::TryRecvError::Empty));
    drop(tx);
    assert!(rx.is_empty());
    assert!(!rx.is_terminated());
    assert_eq!(rx.try_recv(), Err(error::TryRecvError::Closed));
    assert!(rx.is_terminated());

    let payload = Arc::new(42);
    let (tx, rx) = channel::<Arc<u64>>();
    drop(rx);
    assert!(tx.is_closed());
    let returned = tx.send(payload.clone()).unwrap_err();
    assert_eq!(*returned, 42);
    drop(returned);
    assert_eq!(Arc::strong_count(&payload), 1);

    // Unread value is dropped when Receiver drops.
    let (tx, rx) = channel::<Arc<u64>>();
    tx.send(payload.clone()).unwrap();
    assert_eq!(Arc::strong_count(&payload), 2);
    drop(rx);
    assert_eq!(Arc::strong_count(&payload), 1);
}

#[test]
fn close_before_and_after_send() {
    crate::test_rt::block_on(async {
        // Close before send rejects future send, preserves `!is_terminated()` until read.
        let (mut tx, mut rx) = channel::<u64>();
        let tw = Arc::new(WakeCounter::default());
        let waker = Waker::from(tw.clone());
        assert_eq!(
            tx.poll_closed(&mut Context::from_waker(&waker)),
            Poll::Pending
        );

        rx.close();
        rx.close(); // idempotent
        assert!(tx.is_closed());
        assert!(!rx.is_terminated());
        assert!(rx.is_empty());
        assert_eq!(tw.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            tx.poll_closed(&mut Context::from_waker(&waker)),
            Poll::Ready(())
        );
        assert_eq!(
            tx.poll_closed(&mut Context::from_waker(&waker)),
            Poll::Ready(())
        ); // sticky
        assert_eq!(tx.send(7), Err(7));
        assert_eq!(rx.try_recv(), Err(error::TryRecvError::Closed));
        assert!(rx.is_terminated());

        // Close before send followed by awaiting rx.
        let (tx, mut rx) = channel::<u64>();
        rx.close();
        assert!((&mut rx).await.is_err());
        assert!(rx.is_terminated());
        assert_eq!(tx.send(9), Err(9));

        // Close after send keeps already-sent value readable.
        let (tx, mut rx) = channel::<u64>();
        tx.send(123).unwrap();
        rx.close();
        assert!(!rx.is_empty());
        assert_eq!(rx.try_recv(), Ok(123));

        // Close after send followed by drop(rx) still drops value.
        let tok = Arc::new(());
        let (tx, mut rx) = channel::<Arc<()>>();
        tx.send(tok.clone()).unwrap();
        rx.close();
        drop(rx);
        assert_eq!(Arc::strong_count(&tok), 1);
    });
}

#[test]
#[should_panic(expected = "called after complete")]
fn polling_after_completion_panics() {
    let (tx, mut rx) = channel::<u64>();
    tx.send(1).unwrap();
    let waker = Waker::from(Arc::new(WakeCounter::default()));
    let mut cx = Context::from_waker(&waker);
    assert_eq!(Pin::new(&mut rx).poll(&mut cx), Poll::Ready(Ok(1)));
    let _ = Pin::new(&mut rx).poll(&mut cx);
}

#[test]
fn rx_and_tx_waker_registration_repoll_and_replacement() {
    // Receiver waker replacement & drop on close.
    let (tx, mut rx) = channel::<u64>();
    let stale = Arc::new(WakeCounter::default());
    let current = Arc::new(WakeCounter::default());
    let sw = Waker::from(stale.clone());
    let cw = Waker::from(current.clone());
    assert_eq!(
        Pin::new(&mut rx).poll(&mut Context::from_waker(&sw)),
        Poll::Pending
    );
    // Same-waker re-poll does not clone extra references.
    assert_eq!(Arc::strong_count(&stale), 3); // stale + sw + stored
    assert_eq!(
        Pin::new(&mut rx).poll(&mut Context::from_waker(&sw)),
        Poll::Pending
    );
    assert_eq!(Arc::strong_count(&stale), 3);
    // Replace with new waker drops stale waker immediately.
    assert_eq!(
        Pin::new(&mut rx).poll(&mut Context::from_waker(&cw)),
        Poll::Pending
    );
    assert_eq!(Arc::strong_count(&stale), 2);
    assert_eq!(Arc::strong_count(&current), 3);
    tx.send(55).unwrap();
    assert_eq!(stale.0.load(Ordering::Relaxed), 0);
    assert_eq!(current.0.load(Ordering::Relaxed), 1);
    // Owned `Waker::wake()` already dropped the stored waker during `send`.
    assert_eq!(Arc::strong_count(&current), 2);
    assert_eq!(
        Pin::new(&mut rx).poll(&mut Context::from_waker(&cw)),
        Poll::Ready(Ok(55))
    );

    // Dropping rx while parked releases rx_waker immediately (before tx drops).
    let (_tx, mut rx) = channel::<u64>();
    let w = Arc::new(WakeCounter::default());
    let waker = Waker::from(w.clone());
    assert_eq!(
        Pin::new(&mut rx).poll(&mut Context::from_waker(&waker)),
        Poll::Pending
    );
    assert_eq!(Arc::strong_count(&w), 3);
    drop(rx);
    assert_eq!(Arc::strong_count(&w), 2);

    // Sender::poll_closed waker replacement & drop on send.
    let (mut tx, mut rx) = channel::<u64>();
    let ts = Arc::new(WakeCounter::default());
    let tc = Arc::new(WakeCounter::default());
    let tsw = Waker::from(ts.clone());
    let tcw = Waker::from(tc.clone());
    assert_eq!(
        tx.poll_closed(&mut Context::from_waker(&tsw)),
        Poll::Pending
    );
    assert_eq!(
        tx.poll_closed(&mut Context::from_waker(&tsw)),
        Poll::Pending
    );
    assert_eq!(Arc::strong_count(&ts), 3);
    assert_eq!(
        tx.poll_closed(&mut Context::from_waker(&tcw)),
        Poll::Pending
    );
    assert_eq!(Arc::strong_count(&ts), 2);
    assert_eq!(Arc::strong_count(&tc), 3);
    tx.send(77).unwrap();
    assert_eq!(Arc::strong_count(&tc), 2);
    assert_eq!(ts.0.load(Ordering::Relaxed), 0);
    assert_eq!(tc.0.load(Ordering::Relaxed), 0);
    assert_eq!(rx.try_recv(), Ok(77));
}

#[test]
fn both_wait_transitions_wake_and_drop_cleanly() {
    // 1. Both parked, then tx.send -> wakes rx, drops tx_waker.
    let (mut tx, mut rx) = channel::<u64>();
    let rw = Arc::new(WakeCounter::default());
    let tw = Arc::new(WakeCounter::default());
    let rwk = Waker::from(rw.clone());
    let twk = Waker::from(tw.clone());
    assert_eq!(
        Pin::new(&mut rx).poll(&mut Context::from_waker(&rwk)),
        Poll::Pending
    );
    assert_eq!(
        tx.poll_closed(&mut Context::from_waker(&twk)),
        Poll::Pending
    );
    tx.send(10).unwrap();
    assert_eq!(rw.0.load(Ordering::Relaxed), 1);
    assert_eq!(tw.0.load(Ordering::Relaxed), 0);
    assert_eq!(Arc::strong_count(&rw), 2);
    assert_eq!(Arc::strong_count(&tw), 2);
    assert_eq!(rx.try_recv(), Ok(10));

    // 2. Both parked, then drop(tx) -> wakes rx, drops tx_waker.
    let (mut tx, mut rx) = channel::<u64>();
    let rw = Arc::new(WakeCounter::default());
    let tw = Arc::new(WakeCounter::default());
    let rwk = Waker::from(rw.clone());
    let twk = Waker::from(tw.clone());
    assert_eq!(
        tx.poll_closed(&mut Context::from_waker(&twk)),
        Poll::Pending
    );
    assert_eq!(
        Pin::new(&mut rx).poll(&mut Context::from_waker(&rwk)),
        Poll::Pending
    );
    drop(tx);
    assert_eq!(rw.0.load(Ordering::Relaxed), 1);
    assert_eq!(tw.0.load(Ordering::Relaxed), 0);
    assert_eq!(Arc::strong_count(&tw), 2);
    assert_eq!(rx.try_recv(), Err(error::TryRecvError::Closed));

    // 3. Both parked, then rx.close() -> wakes tx, drops rx_waker.
    let (mut tx, mut rx) = channel::<u64>();
    let rw = Arc::new(WakeCounter::default());
    let tw = Arc::new(WakeCounter::default());
    let rwk = Waker::from(rw.clone());
    let twk = Waker::from(tw.clone());
    assert_eq!(
        Pin::new(&mut rx).poll(&mut Context::from_waker(&rwk)),
        Poll::Pending
    );
    assert_eq!(
        tx.poll_closed(&mut Context::from_waker(&twk)),
        Poll::Pending
    );
    rx.close();
    assert_eq!(rw.0.load(Ordering::Relaxed), 0);
    assert_eq!(tw.0.load(Ordering::Relaxed), 1);
    assert_eq!(Arc::strong_count(&rw), 2);
    assert_eq!(Arc::strong_count(&tw), 2);

    // 4. Both parked, then drop(rx) -> wakes tx, drops rx_waker.
    let (mut tx, mut rx) = channel::<u64>();
    let rw = Arc::new(WakeCounter::default());
    let tw = Arc::new(WakeCounter::default());
    let rwk = Waker::from(rw.clone());
    let twk = Waker::from(tw.clone());
    assert_eq!(
        Pin::new(&mut rx).poll(&mut Context::from_waker(&rwk)),
        Poll::Pending
    );
    assert_eq!(
        tx.poll_closed(&mut Context::from_waker(&twk)),
        Poll::Pending
    );
    drop(rx);
    assert_eq!(rw.0.load(Ordering::Relaxed), 0);
    assert_eq!(tw.0.load(Ordering::Relaxed), 1);
    assert_eq!(Arc::strong_count(&rw), 2);
    assert_eq!(Arc::strong_count(&tw), 2);
    assert_eq!(
        tx.poll_closed(&mut Context::from_waker(&twk)),
        Poll::Ready(())
    );
}

#[test]
fn panicking_waker_clone_during_replacement_does_not_leak_old_waker() {
    fn panic_clone(_: *const ()) -> RawWaker {
        panic!("clone boom");
    }
    fn noop(_: *const ()) {}
    static VTABLE: RawWakerVTable = RawWakerVTable::new(panic_clone, noop, noop, noop);
    // SAFETY: Vtable functions never dereference the null data pointer.
    let bad_waker = unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) };

    // Receiver replacement
    let (tx, mut rx) = channel::<u64>();
    let good = Arc::new(WakeCounter::default());
    let gw = Waker::from(good.clone());
    assert_eq!(
        Pin::new(&mut rx).poll(&mut Context::from_waker(&gw)),
        Poll::Pending
    );
    assert_eq!(Arc::strong_count(&good), 3);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut rx).poll(&mut Context::from_waker(&bad_waker));
        }))
        .is_err()
    );
    assert_eq!(Arc::strong_count(&good), 2);
    tx.send(11).unwrap();
    assert_eq!(rx.try_recv(), Ok(11));

    // Sender replacement
    let (mut tx, rx) = channel::<u64>();
    let good = Arc::new(WakeCounter::default());
    let gw = Waker::from(good.clone());
    assert_eq!(tx.poll_closed(&mut Context::from_waker(&gw)), Poll::Pending);
    assert_eq!(Arc::strong_count(&good), 3);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _ = tx.poll_closed(&mut Context::from_waker(&bad_waker));
        }))
        .is_err()
    );
    assert_eq!(Arc::strong_count(&good), 2);
    drop(rx);
    assert!(tx.is_closed());
}

#[test]
fn reentrant_and_unwinding_payload_drop_leaves_pool_clean() {
    struct OnDrop(Option<Box<dyn FnOnce() + Send>>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            if let Some(f) = self.0.take() {
                f();
            }
        }
    }

    let nested_ok = Arc::new(AtomicBool::new(false));
    let flag = nested_ok.clone();
    let (tx, rx) = channel::<OnDrop>();
    assert!(
        tx.send(OnDrop(Some(Box::new(move || {
            let (tx2, mut rx2) = channel::<u64>();
            tx2.send(99).unwrap();
            flag.store(rx2.try_recv() == Ok(99), Ordering::Relaxed);
            panic!("drop unwind");
        }))))
        .is_ok()
    );
    assert!(catch_unwind(AssertUnwindSafe(|| drop(rx))).is_err());
    assert!(nested_ok.load(Ordering::Relaxed));

    // Pool stays completely healthy after unwind.
    for i in 0..128u64 {
        let (t, mut r) = channel::<u64>();
        t.send(i).unwrap();
        assert_eq!(r.try_recv(), Ok(i));
    }
}

#[test]
fn blocking_recv_works_ready_parked_and_closed_without_runtime() {
    let (tx, rx) = channel::<u64>();
    tx.send(7).unwrap();
    assert_eq!(rx.blocking_recv(), Ok(7));

    let (tx, rx) = channel::<u64>();
    let h = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(5));
        tx.send(42).unwrap();
    });
    assert_eq!(rx.blocking_recv(), Ok(42));
    h.join().unwrap();

    let (tx, rx) = channel::<u64>();
    let h = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(5));
        drop(tx);
    });
    assert!(rx.blocking_recv().is_err());
    h.join().unwrap();
}

#[cfg(feature = "tokio-coop")]
#[test]
fn ready_oneshots_yield_cooperatively() {
    crate::test_rt::block_on(async {
        const COUNT: usize = 1024;
        tokio::spawn(async {
            let received = AtomicUsize::new(0);
            let loop_fut = async {
                for i in 0..COUNT {
                    let (tx, rx) = channel::<usize>();
                    tx.send(i).unwrap();
                    assert_eq!(rx.await, Ok(i));
                    received.fetch_add(1, Ordering::Relaxed);
                }
            };
            let ((), at_first_yield) =
                crate::test_rt::join_biased(loop_fut, async { received.load(Ordering::Relaxed) })
                    .await;
            assert!(at_first_yield < COUNT, "did not yield: {at_first_yield}");
            assert_eq!(received.load(Ordering::Relaxed), COUNT);
        })
        .await
        .unwrap();

        // Closed sender poll_closed loop also yields cooperatively.
        tokio::spawn(async {
            let polled = AtomicUsize::new(0);
            let (mut tx, rx) = channel::<()>();
            drop(rx);
            let loop_fut = async {
                for _ in 0..COUNT {
                    tx.closed().await;
                    polled.fetch_add(1, Ordering::Relaxed);
                }
            };
            let ((), at_first_yield) =
                crate::test_rt::join_biased(loop_fut, async { polled.load(Ordering::Relaxed) })
                    .await;
            assert!(
                at_first_yield < COUNT,
                "closed() did not yield: {at_first_yield}"
            );
            assert_eq!(polled.load(Ordering::Relaxed), COUNT);
        })
        .await
        .unwrap();
    });
}

#[test]
fn select_drop_and_borrowed_lifetime_dropck() {
    struct DropRef<'a>(&'a Cell<usize>);
    impl Drop for DropRef<'_> {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }
    let counter = Cell::new(0);
    {
        let (tx, rx) = channel::<DropRef<'_>>();
        assert!(tx.send(DropRef(&counter)).is_ok());
        drop(rx);
    }
    assert_eq!(counter.get(), 1);
}

#[test]
fn pool_handles_burst_overflow_and_thread_exit() {
    // A burst must still overflow the local freelist and the shared depot.
    const BURST: usize = crate::test_rt::repetitions(1024, 640);
    let threads: Vec<_> = (0..4)
        .map(|_| {
            std::thread::spawn(|| {
                let mut txs = Vec::with_capacity(BURST);
                let mut rxs = Vec::with_capacity(BURST);
                for _ in 0..crate::test_rt::repetitions(4, 2) {
                    for _ in 0..BURST {
                        let (t, r) = channel::<u64>();
                        txs.push(t);
                        rxs.push(r);
                    }
                    for (i, t) in txs.drain(..).enumerate() {
                        t.send(i as u64).unwrap();
                    }
                    for (i, mut r) in rxs.drain(..).enumerate() {
                        assert_eq!(r.try_recv(), Ok(i as u64));
                    }
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
}

#[test]
fn concurrent_race_stress_never_drops_or_leaks() {
    crate::test_rt::block_on_mt(4, async {
        const ROUNDS: usize = crate::test_rt::repetitions(8_000, 30);
        let live = Arc::new(());
        let gate = Arc::new(Barrier::new(2));
        let mut set = JoinSet::new();
        let (q_tx, mut q_rx) = crate::mpsc::channel::<(usize, Sender<(usize, Arc<()>)>)>(128);

        let g1 = gate.clone();
        let l1 = live.clone();
        set.spawn(async move {
            g1.wait().await;
            while let Some((i, mut tx)) = q_rx.recv().await {
                match i % 6 {
                    0 | 1 => {
                        let _ = tx.send((i, l1.clone()));
                    }
                    2 => {
                        drop(tx);
                    }
                    3 => {
                        let _ = crate::poll_once!(pin!(tx.closed()));
                        let _ = tx.send((i, l1.clone()));
                    }
                    4 => {
                        let _ = crate::poll_once!(pin!(tx.closed()));
                        drop(tx);
                    }
                    _ => {
                        if crate::test_rt::race_biased(tx.closed(), tokio::task::yield_now())
                            .await
                            .is_err()
                        {
                            let _ = tx.send((i, l1.clone()));
                        }
                    }
                }
            }
        });

        let g2 = gate.clone();
        set.spawn(async move {
            g2.wait().await;
            for i in 0..ROUNDS {
                let (tx, mut rx) = channel::<(usize, Arc<()>)>();
                q_tx.send((i, tx)).await.unwrap();
                match (i / 6) % 5 {
                    0 => {
                        if let Ok((got, _tok)) = rx.await {
                            assert_eq!(got, i);
                        }
                    }
                    1 => {
                        drop(rx);
                    }
                    2 => {
                        rx.close();
                        if let Ok((got, _tok)) = rx.try_recv() {
                            assert_eq!(got, i);
                        }
                    }
                    3 => {
                        let _ = crate::poll_once!(&mut rx);
                        if i.is_multiple_of(2) {
                            if let Ok((got, _tok)) = rx.await {
                                assert_eq!(got, i);
                            }
                        } else {
                            drop(rx);
                        }
                    }
                    _ => match rx.try_recv() {
                        Ok((got, _tok)) => assert_eq!(got, i),
                        Err(error::TryRecvError::Empty) => {
                            if let Ok((got, _tok)) = rx.await {
                                assert_eq!(got, i);
                            }
                        }
                        Err(error::TryRecvError::Closed) => {}
                    },
                }
            }
        });

        tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(res) = set.join_next().await {
                res.unwrap();
            }
        })
        .await
        .expect("oneshot stress test timed out");

        assert_eq!(Arc::strong_count(&live), 1, "payload leaked during stress");
    });
}
