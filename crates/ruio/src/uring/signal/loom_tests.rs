use loom::sync::{Arc, Mutex};
use loom::thread;

use super::{AtomicU64, EVENTS, Ordering};

#[test]
#[ignore = "the globals fast path can precede eventfd publication"]
fn handler_after_concurrent_initialization_sees_eventfd() {
    loom::model(|| {
        let events = &*EVENTS;
        let globals = Arc::new(Mutex::new(None));
        // Model the once cell's publication, not eventfd creation. Each
        // initializer offers a different token; only the winner is kept.
        let initialize = move |globals: &Mutex<Option<i32>>, token| {
            events
                .globals(
                    || *globals.lock().unwrap(),
                    || Ok(*globals.lock().unwrap().get_or_insert(token)),
                    |fd| *fd,
                )
                .unwrap()
        };

        let first = globals.clone();
        let worker = thread::spawn(move || initialize(&first, 1));
        let fd = initialize(&globals, 2);
        // The handler can run as soon as this initializer installs it,
        // without waiting for the other initializer to return.
        events.notify(0, |event| assert_eq!(event, fd, "unpublished eventfd"));
        worker.join().unwrap();
    });
}

#[test]
fn concurrent_signals_are_drained_or_leave_a_wake() {
    loom::model(|| {
        // Model an eventfd write and successful read as a released increment
        // and an acquiring take of the count. A read and the pending-bit
        // drain are separate so a producer can run in between. If a producer
        // writes before marking its bit, the drain can spend its only wake.
        let events = &*EVENTS;
        let fd = 1;
        events.fd.store(fd, Ordering::Relaxed);
        let count = Arc::new(AtomicU64::new(0));
        let post = |index| {
            let count = count.clone();
            thread::spawn(move || {
                events.notify(index, |event| {
                    assert_eq!(event, fd);
                    count.fetch_add(1, Ordering::Release);
                });
            })
        };
        let one = post(0);
        let two = post(1);

        let mut delivered = 0;
        if count.swap(0, Ordering::AcqRel) != 0 {
            events.drain(|index| delivered |= 1 << index);
        }
        one.join().unwrap();
        two.join().unwrap();

        // A later reader can deliver any bit missed by the first drain,
        // but only if a write left a count for it. Neither bit is repeated.
        if count.swap(0, Ordering::AcqRel) != 0 {
            events.drain(|index| {
                assert_eq!(delivered & (1 << index), 0, "duplicate delivery");
                delivered |= 1 << index;
            });
        }
        assert_eq!(delivered, 0b11, "signal left without a wake");
    });
}
