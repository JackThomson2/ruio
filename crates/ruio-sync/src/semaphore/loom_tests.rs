use std::future::poll_fn;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use loom::future::block_on;
use loom::sync::Arc;
use loom::sync::atomic::{AtomicBool, Ordering};
use loom::thread;

use super::{CLOSED, PERMIT_SHIFT, Semaphore};

#[test]
fn release_races_first_poll() {
    loom::model(|| {
        let shared = Arc::new((Semaphore::new(0), AtomicBool::new(false)));
        let publisher = shared.clone();
        let worker = thread::spawn(move || {
            publisher.1.store(true, Ordering::Relaxed);
            publisher.0.add_permits(1);
        });

        let permit = block_on(shared.0.acquire()).unwrap();
        // A fast-path acquire must see the publication even without a wake.
        assert!(shared.1.load(Ordering::Relaxed));
        drop(permit);
        worker.join().unwrap();
        assert_eq!(shared.0.state.load(Ordering::Relaxed), 1 << PERMIT_SHIFT);
    });
}

#[test]
fn close_races_first_poll() {
    loom::model(|| {
        let sem = Arc::new(Semaphore::new(0));
        let closer = sem.clone();
        let worker = thread::spawn(move || closer.close());

        assert!(block_on(sem.acquire()).is_err());
        worker.join().unwrap();
        assert_eq!(sem.state.load(Ordering::Relaxed), CLOSED);
    });
}

#[test]
fn cancelling_partially_funded_head_races_release() {
    loom::model(|| {
        let sem = Arc::new(Semaphore::new(1));
        let mut head = Box::pin(sem.acquire_many(2));
        assert!(
            head.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(sem.available_permits(), 0);

        let mut head = Some(head);
        // The successor needs both permits, whether cancellation returns the
        // head's partial allocation or an unclaimed grant.
        let mut next = pin!(sem.acquire_many(2));
        let mut worker = None;
        let permit = block_on(poll_fn(|cx| {
            if let Some(head) = head.take() {
                // Register the successor before either contender can grant it.
                assert!(next.as_mut().poll(cx).is_pending());
                let releaser = sem.clone();
                worker = Some(thread::spawn(move || releaser.add_permits(1)));
                drop(head);
                // Even if the grant already happened, require its wake before polling again.
                return Poll::Pending;
            }
            next.as_mut().poll(cx)
        }))
        .unwrap();

        assert_eq!(permit.num_permits(), 2);
        drop(permit);
        worker.unwrap().join().unwrap();
        assert_eq!(sem.state.load(Ordering::Relaxed), 2 << PERMIT_SHIFT);
    });
}
