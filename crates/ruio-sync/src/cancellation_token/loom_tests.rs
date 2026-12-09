use std::future::Future;
use std::pin::pin;
use std::task::{Context, Waker};

use loom::future::block_on;
use loom::sync::Arc;
use loom::sync::atomic::{AtomicBool, Ordering};
use loom::thread;

use super::CancellationToken;

#[test]
fn first_waiter_registration_races_cancel() {
    loom::model(|| {
        let token = CancellationToken::new();
        let cancel = token.clone();
        let payload = Arc::new(AtomicBool::new(false));
        let publish = payload.clone();
        let worker = thread::spawn(move || {
            publish.store(true, Ordering::Relaxed);
            cancel.cancel();
        });

        // If first poll parks, only cancellation can wake the waiter.
        block_on(token.cancelled_owned());
        assert!(payload.load(Ordering::Relaxed));
        worker.join().unwrap();
    });
}

#[test]
fn waiter_drop_and_reregistration_race_cancel() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let token = CancellationToken::new();
        let cancel = token.clone();
        let payload = Arc::new(AtomicBool::new(false));
        let publish = payload.clone();
        let worker = {
            let mut first = pin!(token.cancelled());
            let mut cx = Context::from_waker(Waker::noop());
            assert!(first.as_mut().poll(&mut cx).is_pending());
            thread::spawn(move || {
                publish.store(true, Ordering::Relaxed);
                cancel.cancel();
            })
        }; // Drop the initial waiter, possibly concurrently with cancellation.

        // Cancellation may already have happened or may race this registration.
        block_on(token.cancelled());
        assert!(payload.load(Ordering::Relaxed));
        worker.join().unwrap();
    });
}

#[test]
fn dropping_intermediate_token_preserves_propagation() {
    loom::model(|| {
        let root = CancellationToken::new();
        let child = root.child_token();
        let grandchild = child.child_token();
        let cancel = root.clone();
        let worker = thread::spawn(move || cancel.cancel());

        // The grandchild is either cancelled through its original parent
        // or reparented to the root before the root cancels it.
        drop(child);
        if root.is_cancelled() {
            assert!(grandchild.is_cancelled());
        }
        block_on(root.cancelled());
        assert!(grandchild.is_cancelled());
        worker.join().unwrap();
    });
}
