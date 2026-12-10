use std::sync::OnceLock;

use loom::future::block_on;
use loom::sync::atomic::{AtomicBool, Ordering};
use loom::sync::mpsc;
use loom::thread;

use super::{TryRecvError, striped_channel, unbounded_channel};

// Only the prefix lock holder initializes the cell. Model visibility to
// fast-path senders without trying to model OnceLock's internal protocol.
pub(super) struct StripeCell<T> {
    value: OnceLock<T>,
    published: AtomicBool,
}

impl<T> StripeCell<T> {
    pub(super) fn new() -> Self {
        Self {
            value: OnceLock::new(),
            published: AtomicBool::new(false),
        }
    }

    pub(super) fn get_or_init(&self, init: impl FnOnce() -> T) {
        if self.value.get().is_none() {
            self.value.get_or_init(init);
            self.published.store(true, Ordering::Release);
        }
    }

    pub(super) fn get(&self) -> Option<&T> {
        if self.published.load(Ordering::Acquire) {
            Some(self.value.get().unwrap())
        } else {
            None
        }
    }
}

#[test]
fn prefix_send_races_receive_registration() {
    loom::model(|| {
        let (tx, mut rx) = unbounded_channel();
        let writer = tx.clone();
        let worker = thread::spawn(move || writer.send(1).unwrap());

        // Keep a sender alive so a close wake cannot hide a lost send wake.
        assert_eq!(block_on(rx.recv()), Some(1));
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        worker.join().unwrap();
        drop(tx);
    });
}

#[test]
fn prefix_last_sender_drop_races_drain_and_receive_registration() {
    loom::model(|| {
        let (tx, mut rx) = unbounded_channel();
        tx.send(1).unwrap();
        let last = tx.clone();
        drop(tx);
        assert!(!rx.is_closed());
        let worker = thread::spawn(move || drop(last));

        block_on(async {
            assert_eq!(rx.recv().await, Some(1));
            assert_eq!(rx.recv().await, None);
        });
        worker.join().unwrap();
    });
}

#[test]
fn striped_delayed_publication_races_graceful_close_and_drain() {
    loom::model(|| {
        // Start in the active phase to isolate the reserved-ticket hole.
        let (tx, mut rx) = striped_channel();
        let ticket = tx.0.striped.get().unwrap().reserve(false).unwrap();
        tx.send(2).unwrap();
        let writer = tx.clone();
        let worker = thread::spawn(move || {
            writer.0.striped.get().unwrap().publish(ticket, 1).unwrap();
        });

        rx.close();
        assert_eq!(tx.send(3).unwrap_err().0, 3);
        // Neither close nor a later ticket may skip the reserved head.
        // If it has not been published yet, only its writer can wake us.
        block_on(async {
            assert_eq!(rx.recv().await, Some(1));
            assert_eq!(rx.recv().await, Some(2));
            assert_eq!(rx.recv().await, None);
        });
        worker.join().unwrap();
    });
}

#[test]
fn promotion_wakes_prefix_reader_and_retirement_races_send() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let (tx, mut rx) = unbounded_channel();
        let writer = tx.clone();
        let (drained, wait_for_drain) = mpsc::channel();
        let worker = thread::spawn(move || {
            // Force the contention heuristic, not the handoff itself.
            writer
                .0
                .send_locked(writer.0.shared.prefix.lock(), true, 0)
                .unwrap();
            wait_for_drain.recv().unwrap();
            writer.send(1).unwrap();
        });

        // The first send owes a wake to a reader parked on the prefix.
        // Neither a later send nor the last sender's drop can supply it.
        assert_eq!(block_on(rx.recv()), Some(0));
        drained.send(()).unwrap();
        // With no other ticket pending, the next receive races retirement
        // against reservation. A writer losing the phase must retry the
        // prefix; a winning reservation must not be stranded in a lane.
        assert_eq!(block_on(rx.recv()), Some(1));
        worker.join().unwrap();
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        drop(tx);
    });
}

#[test]
fn promotion_freezes_prefix_against_competing_sender() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let (tx, mut rx) = unbounded_channel();
        tx.send(0).unwrap();
        let prefix = tx.0.shared.prefix.lock();
        let writer = tx.clone();
        let worker = thread::spawn(move || writer.send(2).unwrap());
        tx.0.send_locked(prefix, true, 1).unwrap();

        // A sender whose fast probe missed the switch must recheck under
        // the lock: appending to the old prefix could overtake the promoter's
        // ticket. If the reader retires first, the prefix is valid again.
        for value in 0..3 {
            assert_eq!(block_on(rx.recv()), Some(value));
        }
        worker.join().unwrap();
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    });
}
