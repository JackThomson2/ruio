use std::future::poll_fn;
use std::ptr::NonNull;
use std::sync::Arc;
use std::task::{Context, Waker};

use loom::cell::Cell;
use loom::future::block_on;
use loom::sync::atomic::{AtomicUsize, Ordering};
use loom::thread;

use super::{NUM_SHARDS, RecvError, TryRecvError, channel, shard_for};

fn model(f: impl Fn() + Send + Sync + 'static) {
    let mut model = loom::model::Builder::new();
    model.max_threads = 2;
    model.preemption_bound = Some(2);
    model.check(f);
}

#[test]
fn publication_races_receiver_registration() {
    model(|| {
        let (tx, mut rx) = channel(1);
        // Keep a sender alive: closing the channel must not mask a lost wake.
        let publisher = tx.clone();
        let worker = thread::spawn(move || {
            let value = Cell::new(0);
            value.set(42);
            assert_eq!(publisher.send(value).unwrap(), 1);
        });
        assert_eq!(block_on(rx.recv()).unwrap().get(), 42);
        worker.join().unwrap();
    });
}

#[test]
fn same_shard_registration_and_cancel_race_send_or_close() {
    for message in [Some(42), None] {
        model(move || {
            let tx = super::Sender::new(1);
            // One more waiter than shards guarantees a collision without
            // depending on how Loom allocates the futures.
            let mut receivers: [_; NUM_SHARDS + 1] = std::array::from_fn(|_| tx.subscribe());
            let futures = receivers.each_mut().map(|rx| Box::pin(rx.recv()));
            let mut by_shard: [Option<_>; NUM_SHARDS] = Default::default();
            let (mut first, mut second) = futures
                .into_iter()
                .find_map(|fut| {
                    let shard = shard_for(NonNull::from(&fut.waiter));
                    match by_shard[shard].take() {
                        Some(first) => Some((first, fut)),
                        None => {
                            by_shard[shard] = Some(fut);
                            None
                        }
                    }
                })
                .unwrap();
            drop(by_shard);
            assert!(
                first
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );

            // Don't let close rescue a missed wake in the send case.
            let _keep_open = message.map(|_| tx.clone());
            let worker = thread::spawn(move || {
                if let Some(value) = message {
                    tx.send(value).unwrap();
                }
                drop(tx);
            });
            let mut cancelled = Some(first);
            let received = block_on(poll_fn(|cx| {
                let result = second.as_mut().poll(cx);
                // If both waiters parked, cancelling the first must leave
                // the shared bit (or the already claimed wake) for the second.
                drop(cancelled.take());
                result
            }));
            assert_eq!(received, message.ok_or(RecvError::Closed));
            worker.join().unwrap();
        });
    }
}

#[test]
fn concurrent_publishers_deliver_the_same_order_to_each_subscriber() {
    model(|| {
        let (tx, mut a) = channel(2);
        let mut b = tx.subscribe();
        let other = tx.clone();
        let worker = thread::spawn(move || assert_eq!(other.send(1).unwrap(), 2));
        assert_eq!(tx.send(2).unwrap(), 2);
        worker.join().unwrap();

        let order = [a.try_recv().unwrap(), a.try_recv().unwrap()];
        assert!(order == [1, 2] || order == [2, 1]);
        assert_eq!([b.try_recv().unwrap(), b.try_recv().unwrap()], order);
    });
}

#[test]
fn overwrite_does_not_hold_the_tail_while_waiting_for_clone() {
    struct Message(Option<super::Sender<Message>>);

    impl Clone for Message {
        fn clone(&self) -> Self {
            // This clone runs under the slot lock and needs the tail lock.
            if let Some(tx) = &self.0 {
                drop(tx.subscribe());
            }
            Self(None)
        }
    }

    model(|| {
        let (tx, mut reader) = channel(1);
        let _lagging = tx.subscribe();
        tx.send(Message(Some(tx.clone()))).unwrap();
        let worker = thread::spawn(move || tx.send(Message(None)).unwrap());
        // The other subscriber forces a clone if we get to the old value
        // before the writer overwrites it.
        assert!(matches!(
            reader.try_recv(),
            Ok(_) | Err(TryRecvError::Lagged(1))
        ));
        worker.join().unwrap();
    });
}

#[test]
fn last_sender_close_races_receiver_registration() {
    model(|| {
        let (tx, mut rx) = channel(1);
        tx.send(42).unwrap();
        let worker = thread::spawn(move || drop(tx));
        // Close must neither hide a retained value nor strand the next wait.
        block_on(async {
            assert_eq!(rx.recv().await, Ok(42));
            assert_eq!(rx.recv().await, Err(RecvError::Closed));
        });
        worker.join().unwrap();
    });
}

#[derive(Debug)]
struct Payload {
    // The last reader must see the mutation made by the earlier clone.
    cloned: Cell<bool>,
    // Only the original records its drop, including whether it was cloned.
    dropped: Option<Arc<AtomicUsize>>,
}

impl Payload {
    fn new(dropped: &Arc<AtomicUsize>) -> Self {
        Self {
            cloned: Cell::new(false),
            dropped: Some(dropped.clone()),
        }
    }
}

impl Clone for Payload {
    fn clone(&self) -> Self {
        assert!(!self.cloned.replace(true));
        Self {
            cloned: Cell::new(false),
            dropped: None,
        }
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        if let Some(dropped) = &self.dropped {
            assert_eq!(
                dropped.swap(1 + usize::from(self.cloned.get()), Ordering::Relaxed),
                0
            );
        }
    }
}

#[test]
fn lagged_receiver_drop_races_last_read() {
    model(|| {
        let (tx, mut rx) = channel(1);
        let lagged = tx.subscribe();
        let overwritten = Arc::new(AtomicUsize::new(0));
        let retained = Arc::new(AtomicUsize::new(0));
        assert_eq!(tx.send(Payload::new(&overwritten)).unwrap(), 2);
        assert_eq!(tx.send(Payload::new(&retained)).unwrap(), 2);
        assert_eq!(overwritten.load(Ordering::Relaxed), 1);
        assert_eq!(rx.try_recv().unwrap_err(), TryRecvError::Lagged(1));

        let worker = thread::spawn(move || drop(lagged));
        let received = rx.try_recv().unwrap();
        worker.join().unwrap();

        // If recv ran first, it cloned and the lagged receiver dropped the
        // original. Otherwise recv moved the original out of the slot.
        let received_clone = received.dropped.is_none();
        assert_eq!(
            retained.load(Ordering::Relaxed),
            if received_clone { 2 } else { 0 }
        );
        drop(received);
        assert_eq!(
            retained.load(Ordering::Relaxed),
            if received_clone { 2 } else { 1 }
        );
        assert!(tx.is_empty());
    });
}
