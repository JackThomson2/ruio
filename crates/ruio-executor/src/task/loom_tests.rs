//! Models of a task's reference counts: the references of its own thread,
//! the share they hold, and the wakers on other threads. Whoever lets go of
//! the last reference frees the task, and must see what the task's thread
//! wrote before it let go of its own: how the task holds its runtime.

use std::future::poll_fn;
use std::task::Poll;

use loom::sync::Arc;

use crate::Runtime;
use crate::loom_support::{WakerSlot, check, run_beside};

/// A task hands out a clone of its waker and finishes, and its runtime lets
/// go of it, as another thread wakes the clone or drops it. Whichever lets
/// go last frees the task, once, and the future is dropped once.
fn waker_goes_on_another_thread(wake: bool) {
    check(move || {
        let rt = Runtime::new().unwrap();
        let witness = Arc::new(());
        let slot = Arc::new(WakerSlot::default());
        let (held, sent) = (witness.clone(), slot.clone());
        drop(rt.spawn(async move {
            let _held = held;
            poll_fn(|cx| {
                sent.put(cx.waker());
                Poll::Ready(())
            })
            .await;
        }));
        run_beside(&rt, move || {
            let waker = slot.take();
            if wake {
                waker.wake();
            } else {
                drop(waker);
            }
        });
        drop(rt);
        assert_eq!(Arc::strong_count(&witness), 1, "the future is dropped once");
    });
}

#[test]
fn the_last_waker_dropped_elsewhere_frees_the_task() {
    waker_goes_on_another_thread(false);
}

#[test]
fn a_waker_woken_elsewhere_is_taken_over_or_freed() {
    waker_goes_on_another_thread(true);
}
