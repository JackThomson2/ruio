use std::cell::Cell;
use std::future::poll_fn;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Wake, Waker};

use loom::future::block_on;
use loom::sync::atomic::{AtomicUsize, Ordering};
use loom::thread;

use super::{Buried, Completion, Grave, Left, Operation, Orphan, Relayed, Ticket, io, sys};

const SLOT: u64 = 7;
const SUCCESS: Completion = Completion::new(3, 0);
const REFUSED: Completion = Completion::new(-libc::EBUSY, 0);

#[test]
fn completion_races_waker_replacement() {
    loom::model(|| {
        let ticket = Arc::new(Ticket::new(Waker::noop().clone()));
        let mut relay = Relayed(ticket.clone());
        let driver = thread::spawn(move || {
            relay.0.queue(|| Ok(SLOT)).unwrap();
            relay.deliver(SUCCESS);
        });

        // The old waker cannot drive this future. Completion must see the
        // replacement, or poll must already see Done; join hides neither.
        assert_eq!(block_on(poll_fn(|cx| ticket.poll(cx.waker()))), SUCCESS);
        driver.join().unwrap();
    });
}

struct CountWake(AtomicUsize);

impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

struct CountComplete {
    count: Rc<Cell<usize>>,
    expected: Completion,
}

// SAFETY: the entry is a no-op, which names no memory and completes once.
unsafe impl Operation for CountComplete {
    type Output = ();

    fn prepare(&mut self, sqe: &mut sys::io_uring_sqe) {
        sqe.opcode = sys::IORING_OP_NOP;
    }

    fn complete(self, completion: Completion) {
        assert_eq!(completion, self.expected);
        self.count.set(self.count.get() + 1);
    }
}

fn race_leave(refuse: bool) {
    loom::model(move || {
        let ticket = Arc::new(Ticket::new(Waker::noop().clone()));
        let mut relay = Relayed(ticket.clone());
        let expected = if refuse { REFUSED } else { SUCCESS };
        let driver = thread::spawn(move || {
            let queued = relay.0.queue(|| {
                if refuse {
                    Err(io::Error::from_raw_os_error(libc::EBUSY))
                } else {
                    Ok(SLOT)
                }
            });
            let cancel = match queued {
                Ok((slot, cancel)) => {
                    assert!(!refuse);
                    assert_eq!(slot, SLOT);
                    cancel
                }
                Err(err) => {
                    assert!(refuse);
                    assert_eq!(Completion::from_error(&err), REFUSED);
                    false
                }
            };
            relay.deliver(expected);
            cancel
        });

        let wakes = Arc::new(CountWake(AtomicUsize::new(0)));
        let _ = ticket.poll(&Waker::from(wakes.clone()));
        let left = ticket.leave(true);
        let count = Rc::new(Cell::new(0));
        let operation = CountComplete {
            count: count.clone(),
            expected,
        };
        match left {
            Left::InFlight(slot) => {
                let mut grave = Buried {
                    operation: Some(operation),
                    ticket,
                    timed: false,
                };
                // A pending settle must retain the operation. Once Done
                // is visible, repeated settling and drop cannot run it twice.
                assert_eq!(usize::from(grave.settle()), count.get());
                let driver_cancel = driver.join().unwrap();
                match slot {
                    None => assert_eq!(driver_cancel, !refuse),
                    Some(slot) => {
                        assert!(!refuse);
                        assert_eq!(slot, SLOT);
                        assert!(!driver_cancel);
                    }
                }
                // Leave won the lock before complete could claim the waker.
                assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
                assert!(grave.settle());
                assert!(grave.settle());
                assert_eq!(count.get(), 1);
                drop(grave);
            }
            Left::Done(completion) => {
                // Complete may already have claimed the waker; allow it
                // to run even after leave. Neither side owes cancellation.
                operation.complete(completion);
                assert!(!driver.join().unwrap());
            }
        }
        assert_eq!(count.get(), 1);
    });
}

#[test]
fn leave_races_queue_and_completion() {
    race_leave(false);
}

#[test]
fn leave_races_queue_refusal() {
    race_leave(true);
}
