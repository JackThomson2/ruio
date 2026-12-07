//! The order ready tasks run in.

use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use ruio_executor::{Runtime, spawn, yield_now};

/// A flag one task sets and another waits for, on the same thread.
#[derive(Default)]
struct Signal {
    set: Cell<bool>,
    waker: Cell<Option<Waker>>,
}

impl Signal {
    fn notify(&self) {
        self.set.set(true);
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    async fn wait(&self) {
        poll_fn(|cx| {
            if self.set.replace(false) {
                Poll::Ready(())
            } else {
                self.waker.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        })
        .await;
    }
}

#[test]
fn a_task_woken_by_the_running_task_runs_next() {
    let runtime = Runtime::new().unwrap();
    let log = Rc::new(RefCell::new(Vec::new()));
    let signal = Rc::new(Signal::default());
    let earlier = Rc::new(Signal::default());
    let record = |name| {
        let log = log.clone();
        move || log.borrow_mut().push(name)
    };
    runtime.block_on(async {
        let wait = |signal: Rc<Signal>, name| {
            let record = record(name);
            spawn(async move {
                signal.wait().await;
                record();
            })
        };
        let displaced = wait(earlier.clone(), "displaced");
        let waiter = wait(signal.clone(), "waiter");
        yield_now().await;
        // The second wake displaces the first one to the back of the FIFO.
        let waker = {
            let record = record("waker");
            spawn(async move {
                record();
                earlier.notify();
                signal.notify();
            })
        };
        let first = spawn({
            let record = record("first");
            async move { record() }
        });
        let second = spawn({
            let record = record("second");
            async move { record() }
        });
        for task in [waiter, waker, first, second, displaced] {
            task.await.unwrap();
        }
    });
    assert_eq!(
        *log.borrow(),
        ["waker", "waiter", "first", "second", "displaced"]
    );
}

#[test]
fn a_batch_of_remote_wakes_runs_in_fifo_order() {
    let runtime = Runtime::new().unwrap();
    let log = Rc::new(RefCell::new(Vec::new()));
    let signals: [Rc<Signal>; 3] = std::array::from_fn(|_| Rc::default());
    let tasks: Vec<_> = signals
        .iter()
        .cloned()
        .enumerate()
        .map(|(i, signal)| {
            let log = log.clone();
            runtime.spawn(async move {
                signal.wait().await;
                log.borrow_mut().push(i);
            })
        })
        .collect();
    runtime.block_on(yield_now());
    // No runtime is entered, so these all arrive through the remote queue.
    for i in [2, 0, 1] {
        signals[i].notify();
    }
    runtime.block_on(async move {
        for task in tasks {
            task.await.unwrap();
        }
    });
    assert_eq!(*log.borrow(), [2, 0, 1]);
}

#[test]
fn tasks_waking_each_other_do_not_starve_the_queue() {
    let runtime = Runtime::new().unwrap();
    let ping = Rc::new(Signal::default());
    let pong = Rc::new(Signal::default());
    let exchanges = Rc::new(Cell::new(0));
    let seen = Rc::new([Cell::new(None), Cell::new(None)]);
    runtime.block_on(async {
        let pinger = {
            let (ping, pong, exchanges) = (ping.clone(), pong.clone(), exchanges.clone());
            spawn(async move {
                for _ in 0..100 {
                    pong.notify();
                    ping.wait().await;
                    exchanges.set(exchanges.get() + 1);
                }
            })
        };
        let ponger = {
            let (ping, pong) = (ping.clone(), pong.clone());
            spawn(async move {
                for _ in 0..100 {
                    pong.wait().await;
                    ping.notify();
                }
            })
        };
        // Queued behind the two, which would keep the LIFO slot to
        // themselves without a limit.
        let observe = |index: usize| {
            let (exchanges, seen) = (exchanges.clone(), seen.clone());
            spawn(async move { seen[index].set(Some(exchanges.get())) })
        };
        for task in [pinger, ponger, observe(0), observe(1)] {
            task.await.unwrap();
        }
    });
    assert_eq!(exchanges.get(), 100);
    let first = seen[0].get().expect("the first bystander ran");
    assert!(first < 10, "the FIFO waited for {first} exchanges");
    assert_eq!(
        seen[1].get(),
        Some(first),
        "the deferred task passed the FIFO tail"
    );
}
