use std::cell::RefCell;
use std::rc::Rc;

use loom::cell::Cell;
use loom::model::Builder;
use loom::sync::mpsc;
use loom::thread;

use super::{MODEL_BUCKET, WaitMutex, WaitRwLock};

loom::thread_local! {
    static ON_ENQUEUE: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
}

pub(super) fn on_enqueue() {
    if let Some(notify) = ON_ENQUEUE.with(|slot| slot.take()) {
        notify();
    }
}

fn model(f: impl Fn() + Send + Sync + 'static) {
    let mut builder = Builder::new();
    builder.max_threads = 3;
    builder.preemption_bound.get_or_insert(3);
    builder.check(move || {
        let _ = &*MODEL_BUCKET;
        f();
    });
}

#[test]
fn mutex_release_races_parking_and_barging() {
    model(|| {
        // Loom threads are coroutines on one OS thread. Rc adds no modeled
        // synchronization to the lock's publication path.
        let lock = Rc::new(WaitMutex::new(Cell::new(0)));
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

        // Release can race the first PARKED CAS or wake an already linked
        // waiter before it calls park. When both contenders queue, a barging
        // acquire must carry PARKED forward so the next unlock wakes the
        // remaining waiter. No additional unlock will rescue a lost waiter.
        owner.set(1);
        drop(owner);
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(lock.lock().get(), 3);
    });
}

#[test]
fn last_reader_publishes_both_readers_to_queued_writer() {
    model(|| {
        let lock = Rc::new(WaitRwLock::new(()));
        let first = lock.read();
        // Give each reader a separate location so neither can publish the
        // other's access. The writer checks both before any reader is joined.
        let cells = Rc::new([Cell::new(0), Cell::new(0)]);
        let (reading, second_is_reading) = mpsc::channel();
        let (queued_first, first_can_release) = mpsc::channel();
        let (queued_second, second_can_release) = mpsc::channel();
        let second = {
            let lock = Rc::clone(&lock);
            let cells = Rc::clone(&cells);
            thread::spawn(move || {
                let guard = lock.read();
                reading.send(()).unwrap();
                second_can_release.recv().unwrap();
                cells[1].set(2);
                drop(guard);
            })
        };

        second_is_reading.recv().unwrap();
        let writer = {
            let lock = Rc::clone(&lock);
            let cells = Rc::clone(&cells);
            thread::spawn(move || {
                ON_ENQUEUE.with(|slot| {
                    slot.replace(Some(Box::new(move || {
                        queued_first.send(()).unwrap();
                        queued_second.send(()).unwrap();
                    })));
                });
                let _guard = lock.write();
                assert_eq!([cells[0].get(), cells[1].get()], [1, 2]);
            })
        };

        // The only messages after the writer starts go from the writer to
        // the readers, so the harness cannot publish either protected write.
        first_can_release.recv().unwrap();
        cells[0].set(1);
        drop(first);
        writer.join().unwrap();
        second.join().unwrap();
    });
}
