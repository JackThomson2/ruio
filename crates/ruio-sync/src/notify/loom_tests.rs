use std::pin::pin;
use std::task::{Context, Waker};

use loom::future::block_on;
use loom::sync::Arc;
use loom::sync::atomic::{AtomicBool, Ordering};
use loom::thread;

use super::Notify;

fn race_notify_one(replace_waker: bool) {
    loom::model(move || {
        let shared = Arc::new((Notify::new(), AtomicBool::new(false)));
        let mut wait = pin!(shared.0.notified());
        if replace_waker {
            // Only the replacement waker can make block_on poll again.
            assert!(
                wait.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        let publisher = shared.clone();
        let worker = thread::spawn(move || {
            publisher.1.store(true, Ordering::Relaxed);
            publisher.0.notify_one();
        });
        block_on(wait);
        assert!(shared.1.load(Ordering::Relaxed));
        worker.join().unwrap();
    });
}

#[test]
fn permit_races_first_poll() {
    race_notify_one(false);
}

#[test]
fn permit_races_waker_replacement() {
    race_notify_one(true);
}

#[test]
fn cancelling_the_head_preserves_exactly_one_permit() {
    loom::model(|| {
        let notify = Arc::new(Notify::new());
        let mut first = Box::pin(notify.notified());
        assert!(!first.as_mut().enable());
        let publisher = notify.clone();
        let worker = thread::spawn(move || publisher.notify_one());
        drop(first);
        block_on(notify.notified());
        assert!(!pin!(notify.notified()).as_mut().enable());
        worker.join().unwrap();
    });
}

#[test]
fn broadcast_reaches_an_existing_future_but_does_not_store_a_permit() {
    loom::model(|| {
        let notify = Arc::new(Notify::new());
        let wait = notify.notified();
        let publisher = notify.clone();
        let worker = thread::spawn(move || publisher.notify_waiters());
        block_on(wait);
        assert!(!pin!(notify.notified()).as_mut().enable());
        worker.join().unwrap();
    });
}
