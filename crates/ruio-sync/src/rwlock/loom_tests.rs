use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use loom::sync::mpsc::{self, Receiver, Sender};
use loom::{cell::Cell, thread};

use super::RwLock;

struct Value(Cell<u32>);

// SAFETY: Shared references can only read the cell; writing requires &mut Value.
unsafe impl Sync for Value {}

impl Value {
    fn get(&self) -> u32 {
        self.0.get()
    }

    fn set(&mut self, value: u32) {
        self.0.set(value);
    }
}

struct Signal(Sender<()>);

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.send(()).unwrap();
    }
}

struct Queued<F> {
    future: Pin<Box<F>>,
    waker: Waker,
    wakes: Receiver<()>,
}

impl<F: Future> Queued<F> {
    fn new(future: F) -> Self {
        let (signal, wakes) = mpsc::channel();
        let mut queued = Self {
            future: Box::pin(future),
            waker: Waker::from(Arc::new(Signal(signal))),
            wakes,
        };
        assert!(queued.poll().is_pending());
        queued
    }

    fn poll(&mut self) -> Poll<F::Output> {
        self.future
            .as_mut()
            .poll(&mut Context::from_waker(&self.waker))
    }

    fn finish<R>(mut self, check: impl FnOnce(F::Output) -> R) -> R {
        if let Poll::Ready(guard) = self.poll() {
            // A poll can observe the grant before the wake. Check the payload
            // before the wake's synchronization can hide a missing grant edge.
            let checked = check(guard);
            self.wakes.recv().unwrap();
            return checked;
        }

        self.wakes.recv().unwrap();
        let Poll::Ready(guard) = self.poll() else {
            panic!("woken without a grant");
        };
        check(guard)
    }
}

#[test]
fn queued_readers_see_the_write_and_hold_off_the_next_writer() {
    loom::model(|| {
        let lock = Arc::new(RwLock::new(Value(Cell::new(0))));
        let mut owner = lock.clone().try_write_owned().unwrap();
        let first = Queued::new(lock.read());
        let last = Queued::new(lock.read());
        let writer = Queued::new(lock.clone().write_owned());

        let worker = thread::spawn(move || {
            owner.set(1);
            drop(owner);
            writer.finish(|mut guard| {
                assert_eq!(guard.get(), 1);
                guard.set(2);
            });
        });

        let first = first.finish(|guard| {
            assert_eq!(guard.get(), 1);
            guard
        });
        let last = last.finish(|guard| {
            assert_eq!(guard.get(), 1);
            guard
        });
        drop(first);
        assert_eq!(last.get(), 1);
        drop(last);

        worker.join().unwrap();
        assert!(lock.try_write().is_ok());
    });
}

#[test]
fn cancelling_a_queued_writer_passes_the_handoff_to_the_reader() {
    loom::model(|| {
        let lock = Arc::new(RwLock::new(Value(Cell::new(0))));
        let mut owner = lock.clone().try_write_owned().unwrap();
        let mut writer = Box::pin(lock.write());
        assert!(
            writer
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let reader = Queued::new(lock.read());

        let worker = thread::spawn(move || owner.set(1));
        // Race unlinking the writer against returning an already granted slot.
        drop(writer);
        reader.finish(|guard| assert_eq!(guard.get(), 1));

        worker.join().unwrap();
        assert!(lock.try_write().is_ok());
    });
}

#[test]
fn replacing_the_last_waiters_waker_races_its_grant() {
    loom::model(|| {
        let lock = Arc::new(RwLock::new(Value(Cell::new(0))));
        let mut owner = lock.clone().try_write_owned().unwrap();
        let mut read = Box::pin(lock.read());
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        let worker = thread::spawn(move || owner.set(1));
        let (signal, wakes) = mpsc::channel();
        let waker = Waker::from(Arc::new(Signal(signal)));
        let mut cx = Context::from_waker(&waker);
        let guard = match read.as_mut().poll(&mut cx) {
            // No receive or join: the grant itself must publish the payload.
            Poll::Ready(guard) => guard,
            Poll::Pending => {
                wakes.recv().unwrap();
                let Poll::Ready(guard) = read.as_mut().poll(&mut cx) else {
                    panic!("replacement waker fired without a grant");
                };
                guard
            }
        };
        assert_eq!(guard.get(), 1);
        worker.join().unwrap();
    });
}

#[test]
fn a_racing_reader_cannot_steal_a_capped_grant() {
    loom::model(|| {
        let lock = Arc::new(RwLock::with_max_readers((), 1));
        let owner = lock.clone().try_write_owned().unwrap();
        let first = Queued::new(lock.read());
        let mut second = Queued::new(lock.read());
        let worker = thread::spawn(move || drop(owner));

        // Its speculative increment can overlap both the writer's release
        // and reservation of the single free slot for the head reader.
        assert!(lock.try_read().is_err());
        first.finish(|_guard| assert!(second.poll().is_pending()));
        second.finish(drop);
        worker.join().unwrap();
        assert!(lock.try_write().is_ok());
    });
}

#[test]
fn an_offered_writer_can_claim_before_receiving_its_wake() {
    loom::model(|| {
        let lock = Arc::new(RwLock::new(Value(Cell::new(0))).with_adaptive_handoff());
        let mut owner = lock.clone().try_write_owned().unwrap();
        let writer = Queued::new(lock.write());
        let worker = thread::spawn(move || owner.set(1));
        writer.finish(|guard| assert_eq!(guard.get(), 1));
        worker.join().unwrap();
    });
}

#[test]
fn an_offered_writer_claims_or_rearms_against_a_barger() {
    loom::model(|| {
        let lock = Arc::new(RwLock::new(Value(Cell::new(0))).with_adaptive_handoff());
        let mut owner = lock.try_write().unwrap();
        let mut writer = Queued::new(lock.write());
        owner.set(1);
        drop(owner);
        writer.wakes.recv().unwrap();

        let other = lock.clone();
        let worker = thread::spawn(move || {
            let Ok(mut guard) = other.try_write() else {
                return 0;
            };
            let value = guard.get();
            thread::yield_now();
            guard.set(value + 1);
            1
        });
        let mut guard = match writer.poll() {
            Poll::Ready(guard) => guard,
            Poll::Pending => {
                writer.wakes.recv().unwrap();
                let Poll::Ready(guard) = writer.poll() else {
                    panic!("rearmed writer was not granted the lock");
                };
                guard
            }
        };
        let value = guard.get();
        guard.set(value + 1);
        drop(guard);
        let barged = worker.join().unwrap();
        assert_eq!(lock.try_read().unwrap().get(), 2 + barged);
    });
}

#[test]
fn cancelling_an_offered_writer_does_not_release_the_bargers_slot() {
    loom::model(|| {
        let lock = Arc::new(RwLock::new(Value(Cell::new(0))).with_adaptive_handoff());
        let owner = lock.try_write().unwrap();
        let writer = Queued::new(lock.write());
        let reader = Queued::new(lock.read());
        drop(owner);
        let mut barger = lock.clone().try_write_owned().unwrap();
        let worker = thread::spawn(move || barger.set(1));
        drop(writer);
        reader.finish(|guard| assert_eq!(guard.get(), 1));
        worker.join().unwrap();
        assert!(lock.try_write().is_ok());
    });
}
