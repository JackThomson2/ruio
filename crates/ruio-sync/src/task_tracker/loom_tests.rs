use std::pin::pin;
use std::task::{Context, Waker};

use loom::cell::Cell;
use loom::future::block_on;
use loom::sync::Arc;
use loom::thread;

use super::TaskTracker;
use crate::test_rt::join_biased;

#[test]
fn close_races_the_last_token_drop() {
    loom::model(|| {
        let tracker = TaskTracker::new();
        let token = tracker.token();
        let wait = tracker.wait();
        let value = Arc::new(Cell::new(0));
        let task_value = value.clone();

        let task = thread::spawn(move || {
            task_value.set(1);
            drop(token);
        });
        assert!(tracker.close());
        // Only the tracker can make the wait complete or publish the write.
        block_on(wait);
        assert_eq!(value.get(), 1);
        task.join().unwrap();
    });
}

#[test]
fn close_and_reopen_only_completes_existing_waits() {
    let mut model = loom::model::Builder::new();
    // Race close with both first polls without enumerating repeated
    // contention on the spin-based model lock.
    model.preemption_bound = Some(2);
    model.check(|| {
        let tracker = TaskTracker::new();
        let first = tracker.wait();
        let second = tracker.wait();
        let peer = tracker.clone();
        let worker = thread::spawn(move || {
            assert!(peer.close());
            assert!(peer.reopen());
            let mut next = pin!(peer.wait());
            let mut cx = Context::from_waker(Waker::noop());
            assert!(next.as_mut().poll(&mut cx).is_pending());
        });

        // An old wait that first polls after reopening must see the changed
        // epoch. Close must wake every old wait that registered before it.
        block_on(join_biased(first, second));
        worker.join().unwrap();
    });
}

#[test]
fn task_group_owns_the_tracker_after_the_last_handle_drops() {
    loom::model(|| {
        let tracker = TaskTracker::new();
        let token = tracker.token();
        let last = token.clone();
        assert!(tracker.close());
        let owner = thread::spawn(move || drop(tracker));

        drop(token);
        assert_eq!(last.task_tracker().len(), 1);
        assert!(last.task_tracker().is_closed());
        drop(last);
        // Loom checks that whichever decrement is last freed the allocation.
        owner.join().unwrap();
    });
}
