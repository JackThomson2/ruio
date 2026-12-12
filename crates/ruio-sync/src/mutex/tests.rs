use std::cell::Cell;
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
    fn assert_send<T: Send>() {}
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_future_send<F: Future + Send>(_: F) {}

    static STATIC_MUTEX: Mutex<u32> = Mutex::const_new(7);
    assert_eq!(*STATIC_MUTEX.try_lock().unwrap(), 7);

    // `Cell<u32>` is `Send + !Sync`; `Mutex<Cell<u32>>` must still be `Send + Sync`.
    assert_send_sync::<Mutex<Cell<u32>>>();
    assert_send_sync::<Mutex<u64>>();
    assert_send::<MutexGuard<'_, Cell<u32>>>();
    assert_send_sync::<MutexGuard<'_, u64>>();
    assert_send_sync::<OwnedMutexGuard<u64>>();
    assert_send_sync::<MappedMutexGuard<'_, u64>>();
    assert_send_sync::<OwnedMappedMutexGuard<u64, u64>>();
    assert_send_sync::<Lock<'_, u64>>();
    assert_send_sync::<LockOwned<u64>>();

    // `?Sized` support.
    let unsized_lock: Arc<Mutex<[u8]>> = Arc::new(Mutex::new([1u8, 2, 3]));
    assert_eq!(&*unsized_lock.try_lock().unwrap(), &[1, 2, 3]);
    assert_future_send(unsized_lock.lock());
    assert_future_send(unsized_lock.clone().lock_owned());

    let mut m = Mutex::from(41u32);
    *m.get_mut() += 1;
    assert!(format!("{m:?}").contains("42"));
    {
        let g = m.try_lock().unwrap();
        assert!(format!("{m:?}").contains("<locked>"));
        assert_eq!(format!("{g}"), "42");
        assert!(std::ptr::eq(MutexGuard::mutex(&g), &m));
        assert!(m.try_lock().is_err());
    }
    assert_eq!(m.into_inner(), 42);
}

#[test]
fn mapped_and_owned_guards_including_panic_unlock() {
    struct Pair {
        left: u32,
        right: String,
    }

    let m = Arc::new(Mutex::new(Pair {
        left: 10,
        right: "hi".to_owned(),
    }));

    // Borrowed map + nested try_map.
    {
        let g = m.try_lock().unwrap();
        let g = MutexGuard::try_map(g, |_| Option::<&mut u32>::None).unwrap_err();
        let mut mg = MutexGuard::map(g, |p| &mut p.left);
        *mg += 5;
        let mg = MappedMutexGuard::try_map(mg, |_| Option::<&mut u32>::None).unwrap_err();
        let mut mg = MappedMutexGuard::map(mg, |v| v);
        *mg += 1;
        assert_eq!(*mg, 16);
    }
    assert_eq!(m.try_lock().unwrap().left, 16);

    // Owned map + nested try_map.
    {
        let g = m.clone().try_lock_owned().unwrap();
        assert!(Arc::ptr_eq(OwnedMutexGuard::mutex(&g), &m));
        let g = OwnedMutexGuard::try_map(g, |_| Option::<&mut String>::None).unwrap_err();
        let mut mg = OwnedMutexGuard::map(g, |p| &mut p.right);
        assert!(Arc::ptr_eq(OwnedMappedMutexGuard::mutex(&mg), &m));
        mg.push('!');
        let mg = OwnedMappedMutexGuard::try_map(mg, |_| Option::<&mut str>::None).unwrap_err();
        let mg = OwnedMappedMutexGuard::map(mg, |s| s.as_mut_str());
        assert_eq!(&*mg, "hi!");
    }
    assert_eq!(m.try_lock().unwrap().right, "hi!");

    // Panicking closure inside `map` must still unlock the mutex.
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let g = m.try_lock().unwrap();
        let _ = MutexGuard::map(g, |_| -> &mut u32 { panic!("boom") });
    }));
    assert!(res.is_err());
    assert!(m.try_lock().is_ok());
}

#[test]
fn fifo_handoff_cancel_forwarding_repoll_and_waker_replace() {
    let m = Mutex::new(0u32);
    let c1 = Arc::new(WakeCounter::default());
    let c2 = Arc::new(WakeCounter::default());
    let c3 = Arc::new(WakeCounter::default());
    let w1 = Waker::from(c1.clone());
    let w2 = Waker::from(c2.clone());
    let w3 = Waker::from(c3.clone());
    let mut cx1 = Context::from_waker(&w1);
    let mut cx2 = Context::from_waker(&w2);
    let mut cx3 = Context::from_waker(&w3);

    let g0 = m.try_lock().unwrap();
    let mut f1 = Box::pin(m.lock());
    let mut f2 = Box::pin(m.lock());
    assert!(f1.as_mut().poll(&mut cx1).is_pending());
    assert!(f2.as_mut().poll(&mut cx2).is_pending());

    // Same-waker repoll must not re-clone waker.
    let rc = Arc::strong_count(&c1);
    for _ in 0..6 {
        assert!(f1.as_mut().poll(&mut cx1).is_pending());
    }
    assert_eq!(Arc::strong_count(&c1), rc);

    // Replace f2's waker with w3.
    assert!(f2.as_mut().poll(&mut cx3).is_pending());

    // Dropping g0 hands off directly to f1 (try_lock must NOT barge in!).
    drop(g0);
    assert_eq!(c1.0.load(Ordering::Relaxed), 1);
    assert_eq!(c2.0.load(Ordering::Relaxed), 0);
    assert_eq!(c3.0.load(Ordering::Relaxed), 0);
    assert!(m.try_lock().is_err());

    // Dropping granted-but-unpolled f1 forwards ownership directly to f2 (waking w3)!
    drop(f1);
    assert_eq!(c3.0.load(Ordering::Relaxed), 1);
    assert!(m.try_lock().is_err());

    let mut g2 = match f2.as_mut().poll(&mut cx3) {
        Poll::Ready(g) => g,
        Poll::Pending => panic!("expected f2 to hold handed-off lock"),
    };
    *g2 = 99;
    drop(g2);

    // Queue is empty, state downgraded to UNLOCKED.
    assert_eq!(m.core.state.load(Ordering::Acquire), UNLOCKED);
    assert_eq!(*m.try_lock().unwrap(), 99);
}

#[test]
#[should_panic(expected = "Lock polled after completion")]
fn completed_wait_cannot_return_a_second_guard() {
    let lock = Mutex::new(());
    let held = lock.try_lock().unwrap();
    let mut wait = std::pin::pin!(lock.lock());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    drop(held);
    let Poll::Ready(_guard) = wait.as_mut().poll(&mut cx) else {
        panic!("expected handoff");
    };
    let _ = wait.poll(&mut cx);
}

#[test]
fn budget_yields_before_acquire_but_preserves_a_fifo_grant() {
    let lock = Mutex::new(());
    let held = lock.try_lock().unwrap();
    let mut head = Box::pin(lock.lock());
    let mut next = std::pin::pin!(lock.lock());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(head.as_mut().poll(&mut cx).is_pending());
    assert!(next.as_mut().poll(&mut cx).is_pending());
    drop(held);

    let free = Mutex::new(());
    crate::coop::budgeted(|| {
        for _ in 0..u8::MAX {
            let Poll::Ready(step) = crate::coop::poll_proceed(&mut cx) else {
                break;
            };
            step.made_progress();
        }
        assert!(std::pin::pin!(free.lock()).poll(&mut cx).is_pending());
        assert!(free.try_lock().is_ok());
        assert!(head.as_mut().poll(&mut cx).is_pending());
        assert!(lock.try_lock().is_err());
    });
    drop(head);
    assert!(next.poll(&mut cx).is_ready());
}

#[test]
fn blocking_lock_and_blocking_lock_owned_across_threads() {
    let m = Arc::new(Mutex::new(0u32));
    let guard = m.try_lock().unwrap();

    let m2 = m.clone();
    let t1 = std::thread::spawn(move || {
        let mut g = m2.blocking_lock();
        *g += 10;
    });

    let m3 = m.clone();
    let t2 = std::thread::spawn(move || {
        let mut g = m3.blocking_lock_owned();
        *g += 20;
    });

    std::thread::sleep(Duration::from_millis(10));
    drop(guard);
    t1.join().unwrap();
    t2.join().unwrap();
    assert_eq!(*m.try_lock().unwrap(), 30);
}

#[cfg(feature = "tokio-coop")]
#[test]
fn blocking_lock_panics_in_async_context_and_ready_lock_yields() {
    crate::test_rt::block_on(async {
        let m = Mutex::new(0u32);
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| m.blocking_lock())).is_err()
        );

        let peer_ran = Arc::new(AtomicBool::new(false));
        let p = peer_ran.clone();
        let peer = tokio::spawn(async move {
            p.store(true, Ordering::Release);
        });
        let mut iters = 0usize;
        while !peer_ran.load(Ordering::Acquire) {
            let mut g = m.lock().await;
            *g += 1;
            iters += 1;
            assert!(iters < 10_000, "ready lock loop starved peer task");
        }
        peer.await.unwrap();
    });
}

#[test]
fn concurrent_mutex_stress_with_cancellations() {
    crate::test_rt::block_on_mt(4, async {
        let m = Arc::new(Mutex::new(0usize));
        let mut handles = Vec::new();
        let expected = Arc::new(AtomicUsize::new(0));

        for id in 0..16usize {
            let m = m.clone();
            let exp = expected.clone();
            handles.push(tokio::spawn(async move {
                for round in 0..crate::test_rt::repetitions(300usize, 16) {
                    if id.is_multiple_of(3) && round.is_multiple_of(13) {
                        if let Ok(mut g) =
                            tokio::time::timeout(Duration::from_micros(5), m.lock()).await
                        {
                            *g += 1;
                            exp.fetch_add(1, Ordering::Relaxed);
                        }
                        continue;
                    }
                    if round.is_multiple_of(2) {
                        let mut g = m.lock().await;
                        *g += 1;
                        exp.fetch_add(1, Ordering::Relaxed);
                    } else {
                        let mut g = m.clone().lock_owned().await;
                        *g += 1;
                        exp.fetch_add(1, Ordering::Relaxed);
                    }
                    if round.is_multiple_of(32) {
                        tokio::task::yield_now().await;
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
        .expect("concurrent mutex stress stalled");

        assert_eq!(*m.try_lock().unwrap(), expected.load(Ordering::Acquire));
        assert_eq!(m.core.state.load(Ordering::Acquire), UNLOCKED);
    });
}

#[test]
fn blocking_lock_multi_thread_contention_and_tls_teardown() {
    const ROUNDS: usize = crate::test_rt::repetitions(2_000, 16);
    let m = Arc::new(Mutex::new(0usize));
    let barrier = Arc::new(std::sync::Barrier::new(4));
    std::thread::scope(|s| {
        for id in 0..4usize {
            let (m, b) = (m.clone(), barrier.clone());
            s.spawn(move || {
                b.wait();
                for round in 0..ROUNDS {
                    let mut g = if round.is_multiple_of(3) {
                        drop(m.clone().blocking_lock_owned());
                        m.blocking_lock()
                    } else {
                        m.blocking_lock()
                    };
                    *g += 1;
                    // Periodically hold longer than the user-space spin window
                    // so both spin-handoff and OS park/unpark paths are exercised.
                    if id == 0 && round.is_multiple_of(250) {
                        std::thread::sleep(Duration::from_micros(50));
                    }
                }
            });
        }
    });
    assert_eq!(*m.try_lock().unwrap(), 4 * ROUNDS);
    assert_eq!(m.core.state.load(Ordering::Acquire), UNLOCKED);

    // Exercise `blocking_lock` inside a thread-local destructor when the TLS
    // unpark waker may already be destroyed.
    struct TlsUnlockOnDrop(Option<Arc<Mutex<u32>>>);
    impl Drop for TlsUnlockOnDrop {
        fn drop(&mut self) {
            if let Some(m) = self.0.take() {
                *m.blocking_lock() += 1;
            }
        }
    }
    thread_local! {
        static TLS_LOCK_CHECK: std::cell::RefCell<TlsUnlockOnDrop> =
            const { std::cell::RefCell::new(TlsUnlockOnDrop(None)) };
    }
    let m2 = Arc::new(Mutex::new(0u32));
    let held = m2.try_lock().unwrap();
    let m2_clone = m2.clone();
    let t = std::thread::spawn(move || {
        TLS_LOCK_CHECK.with(|slot| {
            slot.borrow_mut().0 = Some(m2_clone);
        });
    });
    std::thread::sleep(Duration::from_millis(5));
    drop(held);
    t.join().unwrap();
    assert_eq!(*m2.try_lock().unwrap(), 1);
}

#[test]
fn panicking_waker_clone_restores_state_and_unlocks_queue() {
    use std::task::{RawWaker, RawWakerVTable};

    unsafe fn panic_clone(_: *const ()) -> RawWaker {
        panic!("waker clone panicked");
    }
    unsafe fn noop(_: *const ()) {}

    static PANIC_VTABLE: RawWakerVTable = RawWakerVTable::new(panic_clone, noop, noop, noop);
    // SAFETY: `PANIC_VTABLE` functions are valid for a null data pointer; `clone`
    // panics intentionally and the other hooks are no-ops.
    let bad_waker = unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &PANIC_VTABLE)) };

    // Case 1: first waiter (`old == LOCKED`, queue empty) panics in `waker.clone()`.
    let m = Mutex::new(1u32);
    let held = m.try_lock().unwrap();
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut fut = std::pin::pin!(m.lock());
        let mut cx = Context::from_waker(&bad_waker);
        let _ = fut.as_mut().poll(&mut cx);
    }));
    assert!(res.is_err());
    assert_eq!(m.core.state.load(Ordering::Acquire), LOCKED);
    drop(held);
    assert_eq!(m.core.state.load(Ordering::Acquire), UNLOCKED);
    assert_eq!(*m.try_lock().unwrap(), 1);

    // Case 2: second waiter (`may_have_waiters() == true`) panics in `waker.clone()`.
    let held = m.try_lock().unwrap();
    let mut first = std::pin::pin!(m.lock());
    let mut noop_cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut noop_cx).is_pending());
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut second = std::pin::pin!(m.lock());
        let mut cx = Context::from_waker(&bad_waker);
        let _ = second.as_mut().poll(&mut cx);
    }));
    assert!(res.is_err());
    assert_eq!(m.core.state.load(Ordering::Acquire), CONTENDED);
    drop(held);
    let Poll::Ready(guard) = first.as_mut().poll(&mut noop_cx) else {
        panic!("first waiter should still receive handoff");
    };
    assert_eq!(*guard, 1);
    drop(guard);
    assert_eq!(m.core.state.load(Ordering::Acquire), UNLOCKED);
}

#[test]
fn header_size_stays_three_words() {
    assert_eq!(
        std::mem::size_of::<Mutex<()>>(),
        3 * std::mem::size_of::<usize>()
    );
}
