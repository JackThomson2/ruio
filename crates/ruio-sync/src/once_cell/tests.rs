use std::cell::Cell;
use std::future::{Future, Ready, pending, poll_fn, ready};
use std::panic::{AssertUnwindSafe, RefUnwindSafe, UnwindSafe, catch_unwind};
use std::pin::pin;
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
fn initializer_footprint_grows_by_one_capture() {
    fn init_size<const N: usize>(cell: &OnceCell<u8>, bytes: [u8; N]) -> usize {
        std::mem::size_of_val(
            &cell.get_or_init(move || async move { std::hint::black_box(bytes)[0] }),
        )
    }

    fn try_init_size<const N: usize>(cell: &OnceCell<u8>, bytes: [u8; N]) -> usize {
        let init = cell
            .get_or_try_init(move || async move { Ok::<_, ()>(std::hint::black_box(bytes)[0]) });
        std::mem::size_of_val(&init)
    }

    let cell = OnceCell::new();
    assert_eq!(init_size(&cell, [0; 1025]), init_size(&cell, [0; 1]) + 1024);
    assert_eq!(
        try_init_size(&cell, [0; 1025]),
        try_init_size(&cell, [0; 1]) + 1024
    );
}

#[test]
fn unused_factory_drops_before_ready() {
    struct CountDrop<'a>(&'a Cell<u32>);
    impl Drop for CountDrop<'_> {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }

    let cell = OnceCell::new();
    let mut cx = Context::from_waker(Waker::noop());
    let mut owner = pin!(cell.get_or_init(|| {
        let mut yielded = false;
        poll_fn(move |_| {
            if std::mem::replace(&mut yielded, true) {
                Poll::Ready(42)
            } else {
                Poll::Pending
            }
        })
    }));
    assert!(owner.as_mut().poll(&mut cx).is_pending());

    let drops = Cell::new(0);
    let capture = CountDrop(&drops);
    let mut waiter = pin!(cell.get_or_init(move || -> Ready<u8> {
        drop(capture);
        panic!("unused factory called");
    }));
    assert!(waiter.as_mut().poll(&mut cx).is_pending());
    assert_eq!(drops.get(), 0);

    assert_eq!(owner.as_mut().poll(&mut cx), Poll::Ready(&42));
    assert_eq!(waiter.as_mut().poll(&mut cx), Poll::Ready(&42));
    assert_eq!(drops.get(), 1);

    let capture = CountDrop(&drops);
    let mut hot = pin!(cell.get_or_try_init(move || -> Ready<Result<u8, ()>> {
        drop(capture);
        panic!("unused factory called");
    }));
    assert_eq!(drops.get(), 1);
    assert_eq!(hot.as_mut().poll(&mut cx), Poll::Ready(Ok(&42)));
    assert_eq!(drops.get(), 2);
}

#[test]
fn pinned_initializer_drops_before_releasing_ownership() {
    #[derive(Clone, Copy)]
    enum Exit {
        Success,
        Error,
        PollPanic,
        DropPanic,
        Cancel,
    }

    struct PinnedInit<'a> {
        cell: &'a OnceCell<u8>,
        exit: Exit,
        address: Cell<Option<*const Self>>,
        drops: &'a Cell<u32>,
        _pin: PhantomPinned,
    }

    impl Future for PinnedInit<'_> {
        type Output = Result<u8, ()>;

        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
            let this = self.as_ref().get_ref();
            let address = std::ptr::from_ref(this);
            let Some(first) = this.address.replace(Some(address)) else {
                return Poll::Pending;
            };
            assert_eq!(first, address);
            match this.exit {
                Exit::Success | Exit::DropPanic => Poll::Ready(Ok(42)),
                Exit::Error => Poll::Ready(Err(())),
                Exit::PollPanic => panic!("initializer panicked"),
                Exit::Cancel => unreachable!(),
            }
        }
    }

    impl Drop for PinnedInit<'_> {
        fn drop(&mut self) {
            assert_eq!(self.address.get(), Some(std::ptr::from_ref(self)));
            assert!(self.cell.set(0).unwrap_err().is_initializing_err());
            self.drops.set(self.drops.get() + 1);
            if matches!(self.exit, Exit::DropPanic) {
                panic!("initializer destructor panicked");
            }
        }
    }

    let mut cx = Context::from_waker(Waker::noop());
    for exit in [
        Exit::Success,
        Exit::Error,
        Exit::PollPanic,
        Exit::DropPanic,
        Exit::Cancel,
    ] {
        let cell = OnceCell::new();
        let drops = Cell::new(0);
        let mut init = Box::pin(cell.get_or_try_init(|| PinnedInit {
            cell: &cell,
            exit,
            address: Cell::new(None),
            drops: &drops,
            _pin: PhantomPinned,
        }));

        assert!(init.as_mut().poll(&mut cx).is_pending());
        assert_eq!(drops.get(), 0);
        if matches!(exit, Exit::Cancel) {
            drop(init);
            assert_eq!(drops.get(), 1);
            assert_eq!(cell.set(7), Ok(()));
            continue;
        }

        let result = catch_unwind(AssertUnwindSafe(|| init.as_mut().poll(&mut cx)));
        match exit {
            Exit::Success => {
                assert_eq!(result.unwrap(), Poll::Ready(Ok(&42)));
                assert_eq!(cell.get(), Some(&42));
            }
            Exit::Error => assert_eq!(result.unwrap(), Poll::Ready(Err(()))),
            Exit::PollPanic | Exit::DropPanic => assert!(result.is_err()),
            Exit::Cancel => unreachable!(),
        }
        if !matches!(exit, Exit::Success) {
            assert_eq!(cell.set(7), Ok(()));
        }
        assert_eq!(drops.get(), 1);
        drop(init);
        assert_eq!(drops.get(), 1);
    }
}

#[test]
fn panicking_factory_passes_permit_before_wrapper_is_dropped() {
    let cell = OnceCell::new();
    let mut cx = Context::from_waker(Waker::noop());
    let mut owner = Box::pin(cell.get_or_init(pending::<u8>));
    assert!(owner.as_mut().poll(&mut cx).is_pending());

    let mut panicking = pin!(cell.get_or_init(|| -> Ready<u8> {
        panic!("factory panicked");
    }));
    assert!(panicking.as_mut().poll(&mut cx).is_pending());
    let mut next = pin!(cell.get_or_try_init(|| ready(Ok::<_, ()>(42))));
    assert!(next.as_mut().poll(&mut cx).is_pending());

    drop(owner);
    assert!(next.as_mut().poll(&mut cx).is_pending());
    assert!(catch_unwind(AssertUnwindSafe(|| panicking.as_mut().poll(&mut cx))).is_err());
    assert_eq!(next.as_mut().poll(&mut cx), Poll::Ready(Ok(&42)));
}

#[test]
fn trait_bounds_const_new_set_take_clone_and_drop() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_unwind<T: UnwindSafe + RefUnwindSafe>() {}

    static EMPTY: OnceCell<u32> = OnceCell::const_new();
    static FULL: OnceCell<u32> = OnceCell::const_new_with(99);
    assert!(!EMPTY.initialized());
    assert_eq!(EMPTY.get(), None);
    assert!(FULL.initialized());
    assert_eq!(FULL.get(), Some(&99));

    assert_send_sync::<OnceCell<String>>();
    assert_unwind::<OnceCell<String>>();

    let drops = Arc::new(AtomicUsize::new(0));
    struct DropSpy(Arc<AtomicUsize>);
    impl Drop for DropSpy {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    {
        let cell = OnceCell::new();
        assert!(cell.set(DropSpy(drops.clone())).is_ok());
        let err = cell.set(DropSpy(drops.clone())).unwrap_err();
        assert!(err.is_already_init_err());
        assert!(!err.is_initializing_err());
        drop(err);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    }
    assert_eq!(drops.load(Ordering::Relaxed), 2);

    let mut c1 = OnceCell::new_with(Some(10u32));
    *c1.get_mut().unwrap() = 20;
    let c2 = c1.clone();
    assert_eq!(c1, c2);
    assert_eq!(c1.take(), Some(20));
    assert!(!c1.initialized());
    assert_eq!(c1.get(), None);
    assert_eq!(c2.into_inner(), Some(20));
}

#[test]
fn contended_init_error_cancel_fifo_handoff_and_broadcast_wake() {
    let cell = OnceCell::<u32>::new();
    let c1 = Arc::new(WakeCounter::default());
    let c2 = Arc::new(WakeCounter::default());
    let c3 = Arc::new(WakeCounter::default());
    let w1 = Waker::from(c1.clone());
    let w2 = Waker::from(c2.clone());
    let w3 = Waker::from(c3.clone());
    let mut cx1 = Context::from_waker(&w1);
    let mut cx2 = Context::from_waker(&w2);
    let mut cx3 = Context::from_waker(&w3);

    // Task 1 enters initialization and yields pending.
    let mut init1 = Box::pin(cell.get_or_init(std::future::pending::<u32>));
    assert!(init1.as_mut().poll(&mut cx1).is_pending());

    // `set()` while initializing must return `InitializingError`.
    let err = cell.set(7).unwrap_err();
    assert!(err.is_initializing_err());
    assert!(!err.is_already_init_err());

    // Tasks 2 and 3 park waiting behind Task 1.
    let mut init2 = Box::pin(cell.get_or_try_init(|| async { Err::<u32, &'static str>("fail") }));
    let mut init3 = Box::pin(cell.get_or_init(|| async { 42u32 }));
    assert!(init2.as_mut().poll(&mut cx2).is_pending());
    assert!(init3.as_mut().poll(&mut cx3).is_pending());

    // Same-waker repoll on parked waiter does not re-clone waker.
    let rc = Arc::strong_count(&c2);
    for _ in 0..5 {
        assert!(init2.as_mut().poll(&mut cx2).is_pending());
    }
    assert_eq!(Arc::strong_count(&c2), rc);

    // Cancel Task 1: hands init ownership directly to Task 2 (NOT Task 3!).
    drop(init1);
    assert_eq!(c2.0.load(Ordering::Relaxed), 1);
    assert_eq!(c3.0.load(Ordering::Relaxed), 0);

    // Task 2 returns `Err("fail")` -> hands init ownership directly to Task 3!
    assert_eq!(init2.as_mut().poll(&mut cx2), Poll::Ready(Err("fail")));
    assert_eq!(c3.0.load(Ordering::Relaxed), 1);

    // Add 40 extra waiters behind Task 3 to exercise WakeBatch overflow!
    let mut extra_counters = Vec::new();
    let mut extra_futs = Vec::new();
    for _ in 0..40 {
        let c = Arc::new(WakeCounter::default());
        let w = Waker::from(c.clone());
        let mut f = Box::pin(cell.get_or_init(|| async { unreachable!() }));
        assert!(f.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
        extra_counters.push(c);
        extra_futs.push(f);
    }

    // Task 3 completes and wakes all 40 waiters!
    assert_eq!(init3.as_mut().poll(&mut cx3), Poll::Ready(&42));
    for (c, mut f) in extra_counters.into_iter().zip(extra_futs) {
        assert_eq!(c.0.load(Ordering::Relaxed), 1);
        assert_eq!(f.as_mut().poll(&mut cx1), Poll::Ready(&42));
    }
    assert_eq!(cell.get(), Some(&42));
}

#[test]
fn concurrent_get_or_try_init_runs_initializer_once_on_success() {
    crate::test_rt::block_on_mt(4, async {
        for round in 0..50usize {
            let cell = Arc::new(OnceCell::<usize>::new());
            let attempts = Arc::new(AtomicUsize::new(0));
            let mut handles = Vec::new();

            for id in 0..16usize {
                let c = cell.clone();
                let att = attempts.clone();
                handles.push(tokio::spawn(async move {
                    let res = c
                        .get_or_try_init(|| async {
                            let n = att.fetch_add(1, Ordering::AcqRel);
                            if n < 2 {
                                tokio::task::yield_now().await;
                                Err(n)
                            } else {
                                Ok(round * 100 + id)
                            }
                        })
                        .await;
                    res.copied()
                }));
            }

            let mut ok_val = None;
            for h in handles {
                if let Ok(v) = tokio::time::timeout(Duration::from_secs(5), h)
                    .await
                    .expect("once_cell stress stalled")
                    .unwrap()
                {
                    if let Some(prev) = ok_val {
                        assert_eq!(v, prev);
                    } else {
                        ok_val = Some(v);
                    }
                }
            }
            assert!(cell.initialized());
            assert_eq!(attempts.load(Ordering::Acquire), 3);
            assert_eq!(cell.get().copied(), ok_val);
        }
    });
}
