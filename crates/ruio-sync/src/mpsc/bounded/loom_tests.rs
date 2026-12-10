use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::task::{Context, Waker};

use loom::future::block_on;
use loom::sync::Arc;
use loom::sync::atomic::{AtomicUsize, Ordering};
use loom::sync::mpsc;
use loom::thread;

use super::channel;
use super::error::TrySendError;
use super::ring::{Ring, s_ready};

fn pending<F: Future>(future: F) -> Pin<Box<F>> {
    let mut future = Box::pin(future);
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    future
}

fn block_on_with_race<F: Future>(future: F, race: impl FnOnce()) -> F::Output {
    let mut future = pin!(future);
    let mut race = Some(race);
    block_on(poll_fn(|cx| {
        let poll = future.as_mut().poll(cx);
        if let Some(race) = race.take() {
            assert!(poll.is_pending());
            // Start the race with the real executor waker already installed.
            // Even if cancellation transfers the grant synchronously, the
            // executor needs a wake to poll again.
            race();
        }
        poll
    }))
}

#[test]
fn first_full_sender_races_one_free_slot() {
    loom::model(|| {
        let (tx, mut rx) = channel(2);
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        let writer = thread::spawn(move || block_on(tx.send(3)).unwrap());
        assert_eq!(block_on(rx.recv()), Some(1));
        // There will be no second dequeue to rescue a missed registration.
        writer.join().unwrap();
        assert_eq!(rx.try_recv(), Ok(2));
        assert_eq!(rx.try_recv(), Ok(3));
    });
}

#[test]
fn receiver_drop_races_close_wait_registration() {
    for cap in [1, 2] {
        loom::model(move || {
            let (tx, rx) = channel::<()>(cap);
            let receiver = thread::spawn(move || drop(rx));
            // There is only one broadcast. Missing it would park forever.
            block_on(tx.closed());
            receiver.join().unwrap();
        });
    }
}

#[test]
fn cancel_reserve_races_dequeue() {
    for cap in [1, 2] {
        loom::model(move || {
            let (tx, mut rx) = channel(cap);
            for value in 0..cap {
                tx.try_send(value).unwrap();
            }
            let first = pending(tx.reserve());
            let mut reader = None;
            let permit = block_on_with_race(tx.reserve(), || {
                reader = Some(thread::spawn(move || {
                    assert_eq!(block_on(rx.recv()), Some(0));
                    rx
                }));
                // Either dequeue grants the successor directly, or it grants
                // `first` and cancellation transfers the grant.
                drop(first);
            })
            .unwrap();
            assert_eq!(tx.capacity(), 0);
            permit.send(cap);

            let mut rx = reader.unwrap().join().unwrap();
            for value in 1..=cap {
                assert_eq!(block_on(rx.recv()), Some(value));
            }
            assert_eq!(tx.capacity(), cap);
        });
    }
}

#[test]
fn cancel_reserve_races_permit_release() {
    for cap in [1, 2] {
        loom::model(move || {
            let (tx, mut rx) = channel(cap);
            for value in 0..cap - 1 {
                tx.try_send(value).unwrap();
            }
            let held = tx.try_reserve().unwrap();
            let producer = tx.clone();
            let (registered, wait_for_registration) = mpsc::channel();
            let worker = thread::spawn(move || {
                let first = pending(producer.reserve());
                let permit = block_on_with_race(producer.reserve(), || {
                    registered.send(()).unwrap();
                    drop(first);
                })
                .unwrap();
                assert_eq!(producer.capacity(), 0);
                drop(permit);
            });

            // Release only after both waiters are linked, but don't order
            // release against cancellation. Only the channel wakes `next`.
            wait_for_registration.recv().unwrap();
            drop(held);
            worker.join().unwrap();

            assert_eq!(tx.capacity(), 1);
            for value in 0..cap - 1 {
                assert_eq!(block_on(rx.recv()), Some(value));
            }
            assert_eq!(tx.capacity(), cap);
        });
    }
}

#[derive(Debug)]
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        assert_eq!(self.0.fetch_add(1, Ordering::Relaxed), 0);
    }
}

#[test]
fn close_races_cancel_of_linked_sender() {
    for cap in [1, 2] {
        loom::model(move || {
            let (tx, mut rx) = channel(cap);
            for value in 0..cap {
                tx.try_send((value, None)).unwrap();
            }
            let drops = Arc::new(AtomicUsize::new(0));
            let cancelled = pending(tx.send((cap, Some(Counted(drops.clone())))));
            let mut closer = None;
            let result = block_on_with_race(tx.reserve(), || {
                closer = Some(thread::spawn(move || {
                    rx.close();
                    rx
                }));
                // Close must detach the node before Drop can skip the lock.
                // If Drop saw WAITING before close, it must recheck under
                // the lock rather than unlink a second time.
                drop(cancelled);
            });
            // No dequeue or join can make the surviving waiter runnable.
            assert!(result.is_err());
            let mut rx = closer.unwrap().join().unwrap();
            for value in 0..cap {
                let (id, cancelled) = rx.try_recv().unwrap();
                assert_eq!(id, value);
                assert!(cancelled.is_none());
            }
            assert!(block_on(rx.recv()).is_none());
            assert_eq!(drops.load(Ordering::Relaxed), 1);
        });
    }
}

#[test]
fn batch_drain_races_ring_reuse() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let ring = Ring::new(2);
        let drops = std::array::from_fn::<_, 4, _>(|_| Arc::new(AtomicUsize::new(0)));
        let writer = thread::spawn({
            let ring = ring.clone();
            let drops = drops.clone();
            move || {
                for (id, drops) in drops.into_iter().enumerate() {
                    let mut value = (id, Counted(drops));
                    loop {
                        match ring.try_send(value) {
                            Ok(()) => break,
                            Err(TrySendError::Full(returned)) => value = returned,
                            Err(TrySendError::Closed(_)) => panic!("ring was not closed"),
                        }
                        thread::yield_now();
                    }
                }
            }
        });

        let mut head = 0;
        let mut buffer = Vec::new();
        for start in [0, 2] {
            // Wait for both slots without acquiring publication. The batch
            // fence must order both tracked payload reads, and only the EMPTY
            // stamps can tell the producer that it may overwrite those slots.
            for seq in start..start + 2 {
                while ring.slot(seq).stamp.load(Ordering::Relaxed) != s_ready(seq) {
                    thread::yield_now();
                }
            }
            assert_eq!(ring.drain_ready_many(&mut head, &mut buffer, 2), 2);
        }

        for (expected, (id, value)) in buffer.into_iter().enumerate() {
            assert_eq!(id, expected);
            drop(value);
        }
        writer.join().unwrap();
        for count in drops {
            assert_eq!(count.load(Ordering::Relaxed), 1);
        }
    });
}

#[test]
fn ring_permit_publication_precedes_eof() {
    loom::model(|| {
        let (tx, mut rx) = channel(2);
        let permit = tx.try_reserve().unwrap();
        let drops = Arc::new(AtomicUsize::new(0));
        let value = Counted(drops.clone());
        let reader = thread::spawn(move || {
            rx.close();
            let value = block_on(rx.recv()).expect("EOF before the reserved value");
            drop(value);
            assert!(block_on(rx.recv()).is_none());
        });

        // Keep the sender alive: only publishing the permit can complete the
        // receive; EOF comes from draining the closed receiver.
        permit.send(value);
        reader.join().unwrap();
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    });
}

#[test]
fn ring_publication_races_receiver_drop() {
    loom::model(|| {
        let (tx, rx) = channel(2);
        let drops = Arc::new(AtomicUsize::new(0));
        let value = Counted(drops.clone());
        let producer = thread::spawn(move || match tx.try_send(value) {
            Ok(()) => {}
            Err(TrySendError::Closed(value)) => drop(value),
            Err(TrySendError::Full(_)) => panic!("empty ring was full"),
        });

        // Closing can reject the claim, race it between claim and publication,
        // or drain an already published value. Exactly one owner drops it.
        drop(rx);
        producer.join().unwrap();
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    });
}
