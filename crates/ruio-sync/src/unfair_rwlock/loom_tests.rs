use std::rc::Rc;

use loom::cell::Cell;
use loom::model::Builder;
use loom::thread;

use super::UnfairRwLock;

fn model(f: impl Fn() + Sync + Send + 'static) {
    let mut model = Builder::new();
    model.max_threads = 3;
    model.preemption_bound.get_or_insert(3);
    model.check(f);
}

// Rc introduces no extra synchronization between Loom coroutines.
fn shared() -> Rc<UnfairRwLock<Cell<u32>>> {
    Rc::new(UnfairRwLock::new(Cell::new(0)))
}

#[test]
fn a_woken_writer_keeps_the_mark_for_the_next() {
    model(|| {
        let lock = shared();
        let owner = lock.write();
        let contend = || {
            let lock = Rc::clone(&lock);
            thread::spawn(move || {
                let guard = lock.write();
                let value = guard.get();
                assert!(value >= 1);
                guard.set(value + 1);
            })
        };
        let first = contend();
        let second = contend();

        // Either writer can still be marking the state when we release.
        // If both sleep, our release wakes one, and only the mark it
        // keeps gets the other woken.
        owner.set(1);
        drop(owner);
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(lock.read().get(), 3);
    });
}

#[test]
fn a_barging_writer_keeps_the_mark_of_a_sleeper() {
    model(|| {
        let lock = shared();
        let owner = lock.write();
        let sleeper = {
            let lock = Rc::clone(&lock);
            thread::spawn(move || {
                let guard = lock.write();
                guard.set(guard.get() + 1);
            })
        };
        let barger = {
            let lock = Rc::clone(&lock);
            thread::spawn(move || {
                lock.try_write()
                    .map(|guard| guard.set(guard.get() + 1))
                    .is_ok()
            })
        };

        // The barger can take the lock between our freeing it and our
        // waking the sleeper, whose mark is then on a lock we no longer
        // hold: the barger's release has to honour it.
        drop(owner);
        sleeper.join().unwrap();
        let barged = barger.join().unwrap();
        assert_eq!(lock.read().get(), 1 + u32::from(barged));
    });
}

#[test]
fn last_reader_out_wakes_a_writer_with_a_reader_behind_it() {
    model(|| {
        let lock = shared();
        let reader = lock.read();
        let writer = {
            let lock = Rc::clone(&lock);
            thread::spawn(move || {
                let guard = lock.write();
                guard.set(guard.get() + 1);
            })
        };
        let late = {
            let lock = Rc::clone(&lock);
            thread::spawn(move || lock.read().get())
        };

        // The late reader joins us, or finds the writer waiting and
        // sleeps behind it. Leaving must wake the writer, and the
        // writer's leaving the reader.
        drop(reader);
        writer.join().unwrap();
        assert!(late.join().unwrap() <= 1);
        assert_eq!(lock.read().get(), 1);
    });
}

#[test]
fn release_wakes_a_writer_and_it_the_readers() {
    model(|| {
        let lock = shared();
        let owner = lock.write();
        let writer = {
            let lock = Rc::clone(&lock);
            thread::spawn(move || {
                let guard = lock.write();
                let value = guard.get();
                assert!(value >= 1);
                guard.set(value + 1);
            })
        };
        let reader = {
            let lock = Rc::clone(&lock);
            thread::spawn(move || lock.read().get())
        };

        // With both asleep the release wakes the writer alone and leaves
        // the reader to it. With the writer only on its way to sleep,
        // the release must not count on it.
        owner.set(1);
        drop(owner);
        writer.join().unwrap();
        assert!((1..=2).contains(&reader.join().unwrap()));
        assert_eq!(lock.read().get(), 2);
    });
}
