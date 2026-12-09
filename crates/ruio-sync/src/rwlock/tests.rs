use std::future::Future;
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
fn trait_bounds_const_new_unsized_and_debug() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_future_send<F: Future + Send>(_: F) {}

    static STATIC_RW: RwLock<u32> = RwLock::const_new(11);
    static STATIC_CAPPED: RwLock<u32> = RwLock::const_with_max_readers(22, 2);
    assert_eq!(*STATIC_RW.try_read().unwrap(), 11);
    assert_eq!(*STATIC_CAPPED.try_read().unwrap(), 22);

    assert_send_sync::<RwLock<u64>>();
    assert_send_sync::<RwLockReadGuard<'_, u64>>();
    assert_send_sync::<RwLockWriteGuard<'_, u64>>();
    assert_send_sync::<RwLockMappedWriteGuard<'_, u64>>();
    assert_send_sync::<OwnedRwLockReadGuard<u64>>();
    assert_send_sync::<OwnedRwLockWriteGuard<u64>>();
    assert_send_sync::<OwnedRwLockMappedWriteGuard<u64>>();
    assert_send_sync::<Read<'_, u64>>();
    assert_send_sync::<Write<'_, u64>>();
    assert_send_sync::<ReadOwned<u64>>();
    assert_send_sync::<WriteOwned<u64>>();

    let unsized_lock: Arc<RwLock<[u8]>> = Arc::new(RwLock::new([4u8, 5, 6]));
    assert_eq!(&*unsized_lock.try_read().unwrap(), &[4, 5, 6]);
    assert_future_send(unsized_lock.read());
    assert_future_send(unsized_lock.write());
    assert_future_send(unsized_lock.clone().read_owned());
    assert_future_send(unsized_lock.clone().write_owned());

    let mut rw = RwLock::from(5u32);
    *rw.get_mut() = 7;
    assert!(format!("{rw:?}").contains('7'));
    {
        let w = rw.try_write().unwrap();
        assert!(format!("{rw:?}").contains("<locked>"));
        assert!(rw.try_read().is_err());
        assert!(rw.try_write().is_err());
        assert_eq!(format!("{w}"), "7");
    }
    assert_eq!(rw.into_inner(), 7);
}

#[test]
fn writer_fairness_batched_reader_wake_and_cancel_unblocks_readers() {
    let rw = RwLock::new(10u32);
    let c_w = Arc::new(WakeCounter::default());
    let c_r1 = Arc::new(WakeCounter::default());
    let c_r2 = Arc::new(WakeCounter::default());
    let w_w = Waker::from(c_w.clone());
    let w_r1 = Waker::from(c_r1.clone());
    let w_r2 = Waker::from(c_r2.clone());
    let mut cx_w = Context::from_waker(&w_w);
    let mut cx_r1 = Context::from_waker(&w_r1);
    let mut cx_r2 = Context::from_waker(&w_r2);

    // Concurrent readers share the lock.
    let r_a = rw.try_read().unwrap();
    let r_b = rw.try_read().unwrap();

    // Writer queues behind active readers.
    let mut fw = Box::pin(rw.write());
    assert!(fw.as_mut().poll(&mut cx_w).is_pending());

    // Writer fairness: new readers must NOT barge ahead of queued writer!
    assert!(rw.try_read().is_err());
    let mut fr1 = Box::pin(rw.read());
    let mut fr2 = Box::pin(rw.read());
    assert!(fr1.as_mut().poll(&mut cx_r1).is_pending());
    assert!(fr2.as_mut().poll(&mut cx_r2).is_pending());

    // Same-waker repoll does not re-clone waker.
    let rc = Arc::strong_count(&c_w);
    for _ in 0..4 {
        assert!(fw.as_mut().poll(&mut cx_w).is_pending());
    }
    assert_eq!(Arc::strong_count(&c_w), rc);

    // First reader drops: writer still waits for second reader.
    drop(r_a);
    assert_eq!(c_w.0.load(Ordering::Relaxed), 0);

    // Second reader drops: writer wakes!
    drop(r_b);
    assert_eq!(c_w.0.load(Ordering::Relaxed), 1);
    assert_eq!(c_r1.0.load(Ordering::Relaxed), 0);
    assert_eq!(c_r2.0.load(Ordering::Relaxed), 0);

    let mut wg = match fw.as_mut().poll(&mut cx_w) {
        Poll::Ready(g) => g,
        Poll::Pending => panic!("writer should be ready"),
    };
    *wg = 99;

    // Dropping writer wakes BOTH queued readers in one batch!
    drop(wg);
    assert_eq!(c_r1.0.load(Ordering::Relaxed), 1);
    assert_eq!(c_r2.0.load(Ordering::Relaxed), 1);

    let rg1 = match fr1.as_mut().poll(&mut cx_r1) {
        Poll::Ready(g) => g,
        Poll::Pending => panic!("r1 should be ready"),
    };
    let rg2 = match fr2.as_mut().poll(&mut cx_r2) {
        Poll::Ready(g) => g,
        Poll::Pending => panic!("r2 should be ready"),
    };
    assert_eq!(*rg1, 99);
    assert_eq!(*rg2, 99);

    // Cancelling a head writer while readers are active immediately unblocks queued readers!
    let mut fw_cancel = Box::pin(rw.write());
    assert!(fw_cancel.as_mut().poll(&mut cx_w).is_pending());
    let mut fr3 = Box::pin(rw.read());
    let c_r3 = Arc::new(WakeCounter::default());
    let w_r3 = Waker::from(c_r3.clone());
    let mut cx_r3 = Context::from_waker(&w_r3);
    assert!(fr3.as_mut().poll(&mut cx_r3).is_pending());

    drop(fw_cancel);
    assert_eq!(c_r3.0.load(Ordering::Relaxed), 1);
    let rg3 = match fr3.as_mut().poll(&mut cx_r3) {
        Poll::Ready(g) => g,
        Poll::Pending => panic!("r3 should wake when blocking head writer cancels"),
    };
    assert_eq!(*rg3, 99);

    drop(rg1);
    drop(rg2);
    drop(rg3);
    assert_eq!(rw.core.state.load(Ordering::Acquire), 0);
}

#[test]
fn downgrade_maps_and_max_readers_cap() {
    struct State {
        a: u32,
        b: String,
    }

    let rw = Arc::new(RwLock::with_max_readers(
        State {
            a: 1,
            b: "hello".to_owned(),
        },
        2,
    ));

    // Contended downgrade wakes up to (max_readers - 1) front readers while keeping writers queued.
    let c1 = Arc::new(WakeCounter::default());
    let c2 = Arc::new(WakeCounter::default());
    let c3 = Arc::new(WakeCounter::default());
    let w1 = Waker::from(c1.clone());
    let w2 = Waker::from(c2.clone());
    let w3 = Waker::from(c3.clone());
    let mut cx1 = Context::from_waker(&w1);
    let mut cx2 = Context::from_waker(&w2);
    let mut cx3 = Context::from_waker(&w3);

    let mut wg = rw.try_write().unwrap();
    wg.a = 42;
    let mut fr1 = Box::pin(rw.read());
    let mut fr2 = Box::pin(rw.read());
    let mut fw = Box::pin(rw.write());
    assert!(fr1.as_mut().poll(&mut cx1).is_pending());
    assert!(fr2.as_mut().poll(&mut cx2).is_pending());
    assert!(fw.as_mut().poll(&mut cx3).is_pending());

    // Downgrading keeps 1 reader slot for self and wakes 1 queued reader (fr1); fr2 stays capped!
    let rg_self = RwLockWriteGuard::downgrade_map(wg, |s| &s.a);
    assert_eq!(*rg_self, 42);
    assert_eq!(c1.0.load(Ordering::Relaxed), 1);
    assert_eq!(c2.0.load(Ordering::Relaxed), 0);
    assert_eq!(c3.0.load(Ordering::Relaxed), 0);

    let rg1 = match fr1.as_mut().poll(&mut cx1) {
        Poll::Ready(g) => g,
        Poll::Pending => panic!("fr1 should wake on downgrade"),
    };
    assert_eq!(rg1.a, 42);

    // Dropping rg_self frees 1 reader slot -> wakes capped fr2!
    drop(rg_self);
    assert_eq!(c2.0.load(Ordering::Relaxed), 1);
    let rg2 = match fr2.as_mut().poll(&mut cx2) {
        Poll::Ready(g) => g,
        Poll::Pending => panic!("fr2 should wake once reader count drops below max_readers"),
    };
    assert_eq!(rg2.a, 42);

    // Dropping both readers wakes queued writer fw!
    drop(rg1);
    assert_eq!(c3.0.load(Ordering::Relaxed), 0);
    drop(rg2);
    assert_eq!(c3.0.load(Ordering::Relaxed), 1);
    let wg = match fw.as_mut().poll(&mut cx3) {
        Poll::Ready(g) => g,
        Poll::Pending => panic!("fw should wake after all readers drop"),
    };
    let wg = RwLockWriteGuard::try_downgrade_map(wg, |_| Option::<&u32>::None).unwrap_err();
    let rg = wg.downgrade();
    let rg = RwLockReadGuard::try_map(rg, |_| Option::<&u32>::None).unwrap_err();
    let rg = RwLockReadGuard::map(rg, |s| &s.b);
    assert_eq!(&*rg, "hello");
    drop(rg);

    // Owned maps & owned downgrades.
    let ow = rw.clone().try_write_owned().unwrap();
    assert!(Arc::ptr_eq(OwnedRwLockWriteGuard::rwlock(&ow), &rw));
    let mut omw = OwnedRwLockWriteGuard::into_mapped(ow);
    omw.b.push('!');
    let omw = OwnedRwLockMappedWriteGuard::try_map(omw, |_| Option::<&mut u32>::None).unwrap_err();
    let mut omw = OwnedRwLockMappedWriteGuard::map(omw, |s| &mut s.a);
    *omw += 1;
    assert!(Arc::ptr_eq(OwnedRwLockMappedWriteGuard::rwlock(&omw), &rw));
    drop(omw);

    let ow = rw.clone().try_write_owned().unwrap();
    let ow = OwnedRwLockWriteGuard::try_downgrade_map(ow, |_| Option::<&str>::None).unwrap_err();
    let or = OwnedRwLockWriteGuard::downgrade_map(ow, |s| s.b.as_str());
    assert!(Arc::ptr_eq(OwnedRwLockReadGuard::rwlock(&or), &rw));
    assert_eq!(&*or, "hello!");
    let or = OwnedRwLockReadGuard::try_map(or, |_| Option::<&str>::None).unwrap_err();
    let or = OwnedRwLockReadGuard::map(or, |s| &s[..5]);
    assert_eq!(&*or, "hello");
    drop(or);

    assert_eq!(rw.core.state.load(Ordering::Acquire), 0);
}

#[test]
fn adaptive_writer_that_loses_the_offer_gets_the_next_grant() {
    static LOCK: RwLock<u32> = RwLock::const_new(7).with_adaptive_handoff();
    let owner = LOCK.try_write().unwrap();
    let first = Arc::new(WakeCounter::default());
    let retry = Arc::new(WakeCounter::default());
    let (w1, w2) = (Waker::from(first.clone()), Waker::from(retry.clone()));
    let mut writer = std::pin::pin!(LOCK.write());
    let mut reader = std::pin::pin!(LOCK.read());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        writer
            .as_mut()
            .poll(&mut Context::from_waker(&w1))
            .is_pending()
    );
    assert!(reader.as_mut().poll(&mut cx).is_pending());

    drop(owner);
    assert_eq!(first.0.load(Ordering::Relaxed), 1);
    let barger = LOCK.try_read().expect("admission opens during the wake");
    assert!(
        writer
            .as_mut()
            .poll(&mut Context::from_waker(&w2))
            .is_pending()
    );
    assert!(
        LOCK.try_read().is_err(),
        "the rearmed writer cannot be passed"
    );
    drop(barger);
    assert_eq!(retry.0.load(Ordering::Relaxed), 1);
    assert!(LOCK.try_write().is_err(), "the writer owns this handoff");
    let Poll::Ready(mut guard) = writer.poll(&mut cx) else {
        panic!("writer lost its direct grant");
    };
    *guard += 1;
    drop(guard);
    let Poll::Ready(guard) = reader.poll(&mut cx) else {
        panic!("writer did not pass the lock to the queued reader");
    };
    assert_eq!(*guard, 8);
}

#[test]
fn cancelling_a_reader_at_a_zero_cap_exposes_the_writer() {
    let lock = RwLock::with_max_readers((), 0);
    let mut cx = Context::from_waker(Waker::noop());
    let mut read = Box::pin(lock.read());
    let mut write = std::pin::pin!(lock.write());
    assert!(read.as_mut().poll(&mut cx).is_pending());
    assert!(write.as_mut().poll(&mut cx).is_pending());
    drop(read);
    assert!(write.poll(&mut cx).is_ready());
    assert!(lock.try_write().is_ok());
}

#[test]
fn a_panicking_wake_on_downgrade_releases_the_downgraders_read_slot() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    struct Panics;
    impl Wake for Panics {
        fn wake(self: Arc<Self>) {
            panic!("queued reader wake");
        }
    }

    let rw = RwLock::new(7);
    let writer = rw.try_write().unwrap();
    let mut reader = Box::pin(rw.read());
    let waker = Waker::from(Arc::new(Panics));
    assert!(
        reader
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let counter = Arc::new(WakeCounter::default());
    let next_waker = Waker::from(counter.clone());
    let mut next = Box::pin(rw.read());
    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(&next_waker))
            .is_pending()
    );
    assert!(catch_unwind(AssertUnwindSafe(|| writer.downgrade())).is_err());
    assert_eq!(counter.0.load(Ordering::Relaxed), 1, "lost the next wake");
    drop(next);
    let Poll::Ready(guard) = reader
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("the queued reader lost its grant");
    };
    assert_eq!(*guard, 7);
    assert!(rw.try_write().is_err());
    drop(guard);
    assert!(rw.try_write().is_ok(), "the downgraded read slot leaked");
}

#[test]
fn blocking_read_and_write_across_threads() {
    let rw = Arc::new(RwLock::new(0u32));
    let wg = rw.try_write().unwrap();

    let rw2 = rw.clone();
    let t_read = std::thread::spawn(move || *rw2.blocking_read());

    let rw3 = rw.clone();
    let t_write = std::thread::spawn(move || {
        let mut g = rw3.blocking_write();
        *g += 7;
    });

    std::thread::sleep(Duration::from_millis(10));
    drop(wg);
    let observed = t_read.join().unwrap();
    t_write.join().unwrap();
    assert!(observed == 0 || observed == 7);
    assert_eq!(*rw.try_read().unwrap(), 7);
}

#[cfg(feature = "tokio-coop")]
#[test]
fn blocking_ops_panic_in_async_and_ready_loops_yield() {
    crate::test_rt::block_on(async {
        let rw = RwLock::new(0u32);
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rw.blocking_read())).is_err()
        );
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rw.blocking_write())).is_err()
        );

        let peer_ran = Arc::new(AtomicBool::new(false));
        let p = peer_ran.clone();
        let peer = tokio::spawn(async move {
            p.store(true, Ordering::Release);
        });
        let mut iters = 0usize;
        while !peer_ran.load(Ordering::Acquire) {
            let _g = rw.read().await;
            iters += 1;
            assert!(iters < 10_000, "ready read loop starved peer task");
        }
        peer.await.unwrap();
    });
}

#[test]
fn concurrent_mixed_rw_downgrade_and_cancel_stress() {
    mixed_rw_stress(RwLock::with_max_readers(0, 8));
}

#[test]
fn adaptive_mixed_rw_downgrade_and_cancel_stress() {
    mixed_rw_stress(RwLock::with_max_readers(0, 8).with_adaptive_handoff());
}

fn mixed_rw_stress(lock: RwLock<usize>) {
    crate::test_rt::block_on_mt(4, async {
        let rw = Arc::new(lock);
        let active_readers = Arc::new(AtomicUsize::new(0));
        let active_writers = Arc::new(AtomicUsize::new(0));
        let expected_writes = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();

        for id in 0..16usize {
            let rw = rw.clone();
            let readers = active_readers.clone();
            let writers = active_writers.clone();
            let exp = expected_writes.clone();
            handles.push(tokio::spawn(async move {
                for round in 0..crate::test_rt::repetitions(250usize, 12) {
                    if id.is_multiple_of(4) {
                        if round.is_multiple_of(9) {
                            if let Ok(mut w) =
                                tokio::time::timeout(Duration::from_micros(5), rw.write()).await
                            {
                                assert_eq!(readers.load(Ordering::Acquire), 0);
                                assert_eq!(writers.fetch_add(1, Ordering::AcqRel), 0);
                                *w += 1;
                                exp.fetch_add(1, Ordering::Relaxed);
                                writers.fetch_sub(1, Ordering::AcqRel);
                            }
                        } else if round.is_multiple_of(5) {
                            let mut w = rw.clone().write_owned().await;
                            assert_eq!(readers.load(Ordering::Acquire), 0);
                            assert_eq!(writers.fetch_add(1, Ordering::AcqRel), 0);
                            *w += 1;
                            let val = *w;
                            exp.fetch_add(1, Ordering::Relaxed);
                            writers.fetch_sub(1, Ordering::AcqRel);
                            readers.fetch_add(1, Ordering::AcqRel);
                            let r = w.downgrade();
                            assert_eq!(*r, val);
                            assert_eq!(writers.load(Ordering::Acquire), 0);
                            readers.fetch_sub(1, Ordering::AcqRel);
                            drop(r);
                        } else {
                            let mut w = rw.write().await;
                            assert_eq!(readers.load(Ordering::Acquire), 0);
                            assert_eq!(writers.fetch_add(1, Ordering::AcqRel), 0);
                            *w += 1;
                            exp.fetch_add(1, Ordering::Relaxed);
                            writers.fetch_sub(1, Ordering::AcqRel);
                        }
                    } else if round.is_multiple_of(11) {
                        if let Ok(r) =
                            tokio::time::timeout(Duration::from_micros(5), rw.read()).await
                        {
                            let cur = readers.fetch_add(1, Ordering::AcqRel) + 1;
                            assert!(cur <= 8);
                            assert_eq!(writers.load(Ordering::Acquire), 0);
                            let _ = *r;
                            readers.fetch_sub(1, Ordering::AcqRel);
                        }
                    } else {
                        let r = rw.clone().read_owned().await;
                        let cur = readers.fetch_add(1, Ordering::AcqRel) + 1;
                        assert!(cur <= 8);
                        assert_eq!(writers.load(Ordering::Acquire), 0);
                        let _ = *r;
                        readers.fetch_sub(1, Ordering::AcqRel);
                    }
                }
            }));
        }

        tokio::time::timeout(Duration::from_secs(10), async {
            for h in handles {
                h.await.unwrap();
            }
        })
        .await
        .expect("concurrent rwlock stress stalled");

        assert_eq!(active_readers.load(Ordering::Acquire), 0);
        assert_eq!(active_writers.load(Ordering::Acquire), 0);
        assert_eq!(
            *rw.try_read().unwrap(),
            expected_writes.load(Ordering::Acquire)
        );
        assert_eq!(rw.core.state.load(Ordering::Acquire), 0);
    });
}

#[test]
fn blocking_rwlock_multi_thread_mixed_spin_and_park_stress() {
    const ROUNDS: usize = crate::test_rt::repetitions(1_500, 16);
    let rw = Arc::new(RwLock::new(0usize));
    let active_readers = Arc::new(AtomicUsize::new(0));
    let active_writers = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(std::sync::Barrier::new(4));

    std::thread::scope(|s| {
        for id in 0..4usize {
            let (rw, readers, writers, b) = (
                rw.clone(),
                active_readers.clone(),
                active_writers.clone(),
                barrier.clone(),
            );
            s.spawn(move || {
                b.wait();
                if id == 0 {
                    for round in 0..ROUNDS {
                        let mut w = rw.blocking_write();
                        assert_eq!(readers.load(Ordering::Acquire), 0);
                        assert_eq!(writers.fetch_add(1, Ordering::AcqRel), 0);
                        *w += 1;
                        if round.is_multiple_of(200) {
                            std::thread::sleep(Duration::from_micros(50));
                        }
                        writers.fetch_sub(1, Ordering::AcqRel);
                    }
                } else {
                    for round in 0..ROUNDS {
                        let r = rw.blocking_read();
                        readers.fetch_add(1, Ordering::AcqRel);
                        assert_eq!(writers.load(Ordering::Acquire), 0);
                        let _ = *r;
                        if id == 1 && round.is_multiple_of(300) {
                            std::thread::sleep(Duration::from_micros(50));
                        }
                        readers.fetch_sub(1, Ordering::AcqRel);
                    }
                }
            });
        }
    });

    assert_eq!(active_readers.load(Ordering::Acquire), 0);
    assert_eq!(active_writers.load(Ordering::Acquire), 0);
    assert_eq!(*rw.try_read().unwrap(), ROUNDS);
    assert_eq!(rw.core.state.load(Ordering::Acquire), 0);
}
