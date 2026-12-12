use std::rc::Rc;

use loom::cell::Cell;
use loom::model::Builder;
use loom::thread;

use super::UnfairMutex;

#[test]
fn release_races_sleep_and_barging() {
    let mut model = Builder::new();
    model.max_threads = 3;
    model.preemption_bound.get_or_insert(3);
    model.check(|| {
        // Rc introduces no extra synchronization between Loom coroutines.
        let lock = Rc::new(UnfairMutex::new(Cell::new(0)));
        let owner = lock.lock();
        let contend = || {
            let lock = Rc::clone(&lock);
            thread::spawn(move || {
                let guard = lock.lock();
                let value = guard.get();
                assert!(value >= 1);
                guard.set(value + 1);
            })
        };
        let first = contend();
        let second = contend();

        // Either contender can still be registering when we release.
        // If both sleep, the first to wake must re-arm the second's wake
        // even if we barge in the meantime.
        owner.set(1);
        drop(owner);
        let barged = lock
            .try_lock()
            .map(|guard| guard.set(guard.get() + 1))
            .is_ok();
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(lock.lock().get(), 3 + u32::from(barged));
    });
}
