use loom::future::block_on;
use loom::thread;

use super::channel;

#[test]
fn changed_registration_races_publication() {
    loom::model(|| {
        let (tx, mut rx) = channel(0);
        let publisher = thread::spawn(move || {
            tx.send_replace(1);
            // A close wake must not mask a lost publication wake.
            tx
        });

        {
            // The read lock must give us the value and version from the same
            // publication, even before changed has marked anything seen.
            let value = rx.borrow();
            assert_eq!(value.has_changed(), *value == 1);
        }
        block_on(rx.changed()).unwrap();
        {
            let value = rx.borrow();
            assert_eq!(*value, 1);
            assert!(!value.has_changed());
        }
        drop(publisher.join().unwrap());
    });
}

#[test]
fn changed_delivers_final_value_before_closure() {
    loom::model(|| {
        let (tx, mut rx) = channel(0);
        let publisher = thread::spawn(move || {
            tx.send_replace(1);
            drop(tx);
        });

        block_on(rx.changed()).unwrap();
        assert_eq!(*rx.borrow(), 1);
        // May have to register again if the last sender hasn't dropped yet.
        assert!(block_on(rx.changed()).is_err());
        publisher.join().unwrap();
    });
}

#[test]
fn sender_closed_registration_races_last_receiver_drop() {
    loom::model(|| {
        let (tx, rx) = channel(());
        let receiver = thread::spawn(move || drop(rx));

        block_on(tx.closed());
        assert!(tx.is_closed());
        receiver.join().unwrap();
    });
}
