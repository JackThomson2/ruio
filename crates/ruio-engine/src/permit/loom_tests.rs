use loom::cell::Cell;
use loom::{sync::Arc, thread};

use super::ParkPermit;

#[derive(Default)]
struct Shared {
    permit: ParkPermit,
    work: Cell<bool>,
}

#[test]
fn unpark_races_entry_to_a_blocking_wait() {
    loom::model(|| {
        let shared = Arc::new(Shared::default());
        let remote = shared.clone();
        let parker = thread::current();
        let producer = thread::spawn(move || {
            remote.work.set(true);
            let mut posted = false;
            remote.permit.unpark(|| {
                parker.unpark();
                posted = true;
            });
            posted
        });

        // The kernel event is a latched wake. If entry wins and unpark fails
        // to post it, the waiter deadlocks instead of consuming the permit.
        let parked = shared.permit.begin_park();
        if parked {
            thread::park();
            assert!(shared.permit.end_park());
        }
        assert!(shared.work.get());
        assert_eq!(producer.join().unwrap(), parked);
        assert!(!shared.permit.is_notified());
    });
}

#[test]
fn unpark_races_a_nonblocking_exit() {
    loom::model(|| {
        let shared = Arc::new(Shared::default());
        let remote = shared.clone();
        let producer = thread::spawn(move || {
            remote.work.set(true);
            remote
                .permit
                .unpark(|| panic!("a nonblocking exit needs no kernel wake"));
        });

        let consumed = shared.permit.consume_notified();
        if consumed {
            // No packet or join can publish this write to the engine.
            assert!(shared.work.get());
        }
        producer.join().unwrap();

        // If the exit missed the unpark, the next park must consume it.
        // If it did not, the next park can block.
        assert_eq!(shared.permit.begin_park(), consumed);
        if consumed {
            assert!(!shared.permit.end_park());
        }
        assert!(!shared.permit.is_notified());
    });
}

#[test]
fn a_late_packet_is_not_a_second_permit() {
    loom::model(|| {
        let shared = Arc::new(Shared::default());
        assert!(shared.permit.begin_park());
        let remote = shared.clone();
        let producer = thread::spawn(move || {
            remote.work.set(true);
            let mut posted = false;
            remote.permit.unpark(|| {
                // Delay the kernel post until the unrelated exit, and any
                // re-entry to the wait, have happened.
                thread::park();
                posted = true;
            });
            posted
        });

        // I/O or a timeout ends the wait without the wake packet. If the
        // unpark won, end_park alone must publish the remote work.
        let consumed = shared.permit.end_park();
        if consumed {
            assert!(shared.work.get());
            assert!(shared.permit.begin_park());
        }
        producer.thread().unpark();
        let packet = producer.join().unwrap();
        assert_eq!(packet, consumed);

        if packet {
            // The next wait returns with just the stale packet. The engine
            // may retry because there was no second logical unpark.
            assert!(!shared.permit.end_park());
        } else {
            assert!(!shared.permit.begin_park());
        }
    });
}
