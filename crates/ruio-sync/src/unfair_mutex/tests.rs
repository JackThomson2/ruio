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

// Nothing in the lock counts its sleepers. The kernel knows which threads
// are asleep, and tells through /proc. Where there is no /proc, Loom alone
// checks this.
#[cfg(all(any(target_os = "linux", target_os = "android"), not(miri)))]
#[test]
fn one_release_drains_sleepers() {
    use crate::test_rt::sleepers::Sleepers;

    const CONTENDERS: usize = 3;

    let lock = &UnfairMutex::new(0);
    let sleepers = &Sleepers::new(CONTENDERS);
    thread::scope(|s| {
        let mut owner = lock.lock();
        for _ in 0..CONTENDERS {
            s.spawn(move || {
                sleepers.enter();
                *lock.lock() += 1;
            });
        }
        // Wait for real sleeps, not a delay that guesses whether the
        // contenders have got past their spin phase.
        sleepers.wait();
        *owner = 1;
    });
    assert_eq!(*lock.lock(), 1 + CONTENDERS);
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
