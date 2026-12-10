use loom::sync::Arc;
use loom::sync::atomic::AtomicBool;
use loom::thread;

use super::{AtomicI32, AtomicU64, EVENTS, Ordering};

/// A once cell as `OnceLock` publishes: the initializer sets `ready` with a
/// release store after the value, which a reader acquires. The value is a
/// token for the globals.
#[derive(Default)]
struct OnceCell {
    ready: AtomicBool,
    value: AtomicI32,
}

impl OnceCell {
    fn get(&self) -> Option<i32> {
        self.ready
            .load(Ordering::Acquire)
            .then(|| self.value.load(Ordering::Relaxed))
    }

    /// Initializes the cell, which only one thread does in the model.
    fn init(&self, init: impl FnOnce() -> i32) {
        self.value.store(init(), Ordering::Relaxed);
        self.ready.store(true, Ordering::Release);
    }
}

/// One thread makes the globals as another finds them without making them,
/// as a thread that goes on to install a handler does. The handler must find
/// the descriptor the maker published. The cell stands in for the process's
/// `OnceLock`, and its initializer for the closure of `init_globals`, which
/// the model holds to publishing the descriptor before the globals can be
/// found; publishing it after, as another thread's fast path then
/// finds them, fails the model.
#[test]
fn a_thread_that_finds_the_globals_finds_the_eventfd() {
    loom::model(|| {
        let events = &*EVENTS;
        let globals = Arc::new(OnceCell::default());
        let initializer = {
            let globals = globals.clone();
            thread::spawn(move || {
                globals.init(|| {
                    events.publish(1);
                    1
                })
            })
        };
        if let Some(fd) = globals.get() {
            events.notify(0, |event| assert_eq!(event, fd, "unpublished eventfd"));
        }
        initializer.join().unwrap();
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
