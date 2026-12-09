use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Waker};

use loom::{cell::Cell, future::block_on, thread};

use super::Mutex;

#[test]
fn guards_exclude_each_other_and_publish_the_value() {
    fn increment(lock: &Mutex<Cell<usize>>) {
        let guard = block_on(lock.lock());
        let previous = guard.get();
        thread::yield_now();
        guard.set(previous + 1);
    }
    loom::model(|| {
        let lock = Arc::new(Mutex::new(Cell::new(0)));
        let peer = lock.clone();
        let worker = thread::spawn(move || increment(&peer));
        increment(&lock);
        worker.join().unwrap();
        assert_eq!(lock.try_lock().unwrap().get(), 2);
    });
}

#[test]
fn cancelling_a_waiter_during_unlock_hands_off_to_its_successor() {
    loom::model(|| {
        let lock = Arc::new(Mutex::new(0));
        let mut owner = lock.clone().try_lock_owned().unwrap();
        let mut head = Box::pin(lock.lock());
        let mut next = pin!(lock.lock());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(head.as_mut().poll(&mut cx).is_pending());
        assert!(next.as_mut().poll(&mut cx).is_pending());

        let worker = thread::spawn(move || *owner = 1);
        drop(head);
        assert_eq!(*block_on(next), 1);
        worker.join().unwrap();
        assert!(lock.try_lock().is_ok());
    });
}

#[test]
fn replacing_the_last_waiter_races_unlock() {
    loom::model(|| {
        let lock = Arc::new(Mutex::new(Cell::new(0)));
        let owner = lock.clone().try_lock_owned().unwrap();
        let mut first = Box::pin(lock.lock());
        assert!(
            first
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        let worker = thread::spawn(move || owner.set(1));
        drop(first);
        // The owner can be on either unlock path as the queue empties and a
        // fresh waiter arrives. No join publishes the value to this reader.
        assert_eq!(block_on(lock.lock()).get(), 1);
        worker.join().unwrap();
    });
}
