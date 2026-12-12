use std::cell::Cell;
use std::sync::Barrier;
use std::thread;

use super::UnfairMutex;
use crate::test_rt::repetitions;

#[test]
fn panic_unlocks_without_poisoning() {
    static LOCK: UnfairMutex<u32> = UnfairMutex::new(0);

    let thread = thread::spawn(|| {
        let mut guard = LOCK.lock();
        *guard = 42;
        assert!(LOCK.try_lock().is_err());
        panic!("leave a partial update");
    });
    assert!(thread.join().is_err());
    assert_eq!(*LOCK.try_lock().unwrap(), 42);
}

#[test]
fn one_release_drains_sleepers() {
    let lock = UnfairMutex::new(0);
    thread::scope(|s| {
        let mut owner = lock.lock();
        for _ in 0..3 {
            s.spawn(|| *lock.lock() += 1);
        }
        // Wait for real registrations, not a delay that guesses whether
        // the contenders have got past their spin phase.
        while *lock.raw.gate.lock().unwrap() != 3 {
            thread::yield_now();
        }
        *owner = 1;
    });
    assert_eq!(lock.into_inner(), 4);
}

#[test]
fn contending_threads_update_non_sync_data() {
    let count = UnfairMutex::new(Cell::new(0));
    let threads = repetitions(8, 3);
    let updates = repetitions(20_000, 10);
    let start = Barrier::new(threads);
    thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                start.wait();
                for _ in 0..updates {
                    let value = count.lock();
                    value.set(value.get() + 1);
                }
            });
        }
    });
    assert_eq!(count.into_inner().get(), threads * updates);
}
