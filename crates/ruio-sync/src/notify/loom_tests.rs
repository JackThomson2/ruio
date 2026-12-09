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
fn racing_senders_leave_a_permit_after_the_last_handoff() {
    loom::model(|| {
        let notify = Arc::new(Notify::new());
        let mut first = pin!(notify.notified());
        assert!(!first.as_mut().enable());
        let other = notify.clone();
        let worker = thread::spawn(move || other.notify_one());
        notify.notify_one();
        worker.join().unwrap();

        // Both senders could have observed the waiter before either popped.
        assert!(first.as_mut().enable());
        assert!(pin!(notify.notified()).as_mut().enable());
        assert!(!pin!(notify.notified()).as_mut().enable());
    });
}

#[test]
fn republishing_a_stored_permit_orders_the_consumer() {
    loom::model(|| {
        struct Signals {
            notify: Notify,
            before_send: AtomicBool,
            before_consume: AtomicBool,
        }
        let shared = Arc::new(Signals {
            notify: Notify::new(),
            before_send: AtomicBool::new(false),
            before_consume: AtomicBool::new(false),
        });
        shared.notify.notify_one();
        let other = shared.clone();
        let publisher = thread::spawn(move || {
            other.before_send.store(true, Ordering::Relaxed);
            other.notify.notify_one();
            other.before_consume.load(Ordering::Relaxed)
        });
        shared.before_consume.store(true, Ordering::Relaxed);
        assert!(pin!(shared.notify.notified()).as_mut().enable());
        let saw_publisher = shared.before_send.load(Ordering::Relaxed);
        // Whichever permit RMW ran second acquired the other's publication.
        assert!(publisher.join().unwrap() || saw_publisher);
    });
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

#[test]
fn a_racing_single_notification_cannot_hide_a_broadcast() {
    loom::model(|| {
        let notify = Arc::new(Notify::new());
        let a = notify.notified();
        let b = notify.notified();
        let mut waiter = pin!(notify.notified());
        let other = notify.clone();
        let worker = thread::spawn(move || other.notify_one());
        waiter.as_mut().enable();
        notify.notify_waiters();
        worker.join().unwrap();

        assert!(waiter.as_mut().enable());
        // A residual single permit alone cannot satisfy both observers.
        assert!(pin!(a).as_mut().enable());
        assert!(pin!(b).as_mut().enable());
    });
}
