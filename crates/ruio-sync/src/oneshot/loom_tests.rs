use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Waker};

use loom::cell::Cell;
use loom::future::block_on;
use loom::model::Builder;
use loom::sync::{Arc, Mutex};
use loom::thread::{self, ThreadId};

use super::{Receiver, RecvError, TryRecvError, channel};

const VALUE: u8 = 42;

fn model(f: impl Fn() + Send + Sync + 'static) {
    let mut builder = Builder::new();
    builder.max_threads = 2;
    builder.preemption_bound.get_or_insert(3);
    builder.check(f);
}

fn register_noop<T>(rx: &mut Receiver<T>) {
    let mut cx = Context::from_waker(Waker::noop());
    assert!(Pin::new(rx).poll(&mut cx).is_pending());
}

fn write_value() -> Cell<u8> {
    let value = Cell::new(0);
    // Register a write in the sender. Reading the Cell on the receiver
    // without a happens-before edge fails Loom's causality check.
    value.set(VALUE);
    value
}

#[derive(Clone, Copy)]
enum Finish {
    Send,
    Drop,
}

fn race_poll(finish: Finish, replace_waker: bool) {
    model(move || {
        let (tx, mut rx) = channel();
        if replace_waker {
            register_noop(&mut rx);
        }
        let sender = thread::spawn(move || match finish {
            Finish::Send => assert!(tx.send(write_value()).is_ok()),
            Finish::Drop => drop(tx),
        });

        // If this poll returns Pending, waking the old no-op waker cannot
        // make progress. Do not use join to publish the value or drive rx.
        let result = block_on(rx);
        match finish {
            Finish::Send => assert_eq!(result.unwrap().get(), VALUE),
            Finish::Drop => assert_eq!(result.unwrap_err(), RecvError(())),
        }
        sender.join().unwrap();
    });
}

#[test]
fn send_races_first_poll() {
    race_poll(Finish::Send, false);
}

#[test]
fn send_races_waker_replacement() {
    race_poll(Finish::Send, true);
}

#[test]
fn sender_drop_races_first_poll() {
    race_poll(Finish::Drop, false);
}

#[test]
fn sender_drop_races_waker_replacement() {
    race_poll(Finish::Drop, true);
}

struct Payload {
    value: Cell<u8>,
    dropped_by: Arc<Mutex<Option<ThreadId>>>,
}

impl Drop for Payload {
    fn drop(&mut self) {
        // Check publication before taking the tracking lock. In particular,
        // Receiver::drop must acquire the payload without a wake or join.
        assert_eq!(self.value.get(), VALUE);
        let mut dropped_by = self.dropped_by.lock().unwrap();
        assert_eq!(dropped_by.replace(thread::current().id()), None);
    }
}

fn race_teardown(close: bool) {
    model(move || {
        let (tx, mut rx) = channel();
        if close {
            // Exercise the LOCKED waker transfer on close and the direct
            // EMPTY -> RX_DROPPED transition on drop.
            register_noop(&mut rx);
        }
        let dropped_by = Arc::new(Mutex::new(None));
        let sender_dropped_by = dropped_by.clone();
        let sender = thread::spawn(move || {
            tx.send(Payload {
                value: write_value(),
                dropped_by: sender_dropped_by,
            })
            .is_ok()
        });

        let received = if close {
            rx.close();
            // A winning send stays readable after close; a losing one must
            // leave the receiver closed, not merely empty.
            Some(match rx.try_recv() {
                Ok(payload) => {
                    drop(payload);
                    true
                }
                Err(TryRecvError::Closed) => false,
                Err(TryRecvError::Empty) => panic!("empty receiver after close"),
            })
        } else {
            drop(rx);
            None
        };

        let receiver_id = thread::current().id();
        let sender_id = sender.thread().id();
        let sent = sender.join().unwrap();
        if let Some(received) = received {
            assert_eq!(sent, received);
        }
        let owner = if sent { receiver_id } else { sender_id };
        assert_eq!(*dropped_by.lock().unwrap(), Some(owner));
    });
}

#[test]
fn send_races_receiver_close() {
    race_teardown(true);
}

#[test]
fn send_races_receiver_drop() {
    race_teardown(false);
}
