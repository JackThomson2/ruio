//! Models of the handoffs between a scheduler and the other threads that
//! wake its tasks, spawn onto it and wait for it to shut down. Each runs a
//! real runtime on the model's first thread, on the modelled parker.

use std::future::poll_fn;
use std::task::{Context, Poll};

use loom::future::block_on;
use loom::sync::Arc;
use loom::sync::atomic::{AtomicBool, Ordering};
use loom::thread;

use crate::Runtime;
use crate::loom_support::{WakerSlot, check, check_within};

/// Two flags that two other threads set, each before waking the same waker.
/// Relaxed, so that only what the wake publishes shows them to the poll.
#[derive(Default)]
struct Flags {
    waker: WakerSlot,
    set: [AtomicBool; 2],
}

impl Flags {
    /// Ready once both are set; otherwise leaves `cx`'s waker to be woken.
    fn poll(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.waker.put(cx.waker());
        if self.set.iter().all(|flag| flag.load(Ordering::Relaxed)) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    /// Sets flag `index`, then wakes by reference the waker the poll left.
    fn signal(&self, index: usize) {
        let waker = self.waker.wait();
        self.set[index].store(true, Ordering::Relaxed);
        waker.wake_by_ref();
    }
}

/// Runs the two signals on threads of their own against `waiter`, which
/// returns once both flags are seen. A wake that finds the task's flag set
/// queues nothing, so the poll that clears it must see what that wake
/// published too, or the model deadlocks.
fn two_wakes(waiter: fn(&Runtime, Arc<Flags>)) {
    check_within(2, move || {
        let rt = Runtime::new().unwrap();
        let flags = Arc::new(Flags::default());
        let signals: Vec<_> = (0..2)
            .map(|index| {
                let flags = flags.clone();
                thread::spawn(move || flags.signal(index))
            })
            .collect();
        waiter(&rt, flags);
        for signal in signals {
            signal.join().unwrap();
        }
    });
}

#[test]
fn two_wakes_of_a_task_are_both_seen() {
    two_wakes(|rt, flags| {
        let task = rt.spawn(poll_fn(move |cx| flags.poll(cx)));
        rt.block_on(task).unwrap();
    });
}

#[test]
fn two_wakes_of_the_block_on_future_are_both_seen() {
    two_wakes(|rt, flags| rt.block_on(poll_fn(move |cx| flags.poll(cx))));
}

/// Spawns from another thread as the runtime shuts down. The task is either
/// refused, and cancelled where it was made, or taken in and cancelled by
/// the shutdown, and its future is dropped once either way.
#[test]
fn a_spawn_racing_shutdown_is_cancelled_once() {
    check(|| {
        let rt = Runtime::new().unwrap();
        let handle = rt.handle();
        let witness = Arc::new(());
        let held = witness.clone();
        let spawner = thread::spawn(move || {
            let join = handle.spawn(async move {
                let _held = held;
            });
            let error = block_on(join).unwrap_err();
            assert!(error.is_cancelled());
        });
        drop(rt);
        spawner.join().unwrap();
        assert_eq!(Arc::strong_count(&witness), 1, "the future is dropped once");
    });
}
