use loom::future::block_on;
use loom::thread;

use super::{TryRecvError, striped_channel, unbounded_channel};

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
        // Install stripes before spawning. The std OnceLock is already
        // initialized, so its publication cannot order this race. Dynamic
        // promotion is outside this model.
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
