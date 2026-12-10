//! What the executor's models share: the bound on their schedules, a way to
//! keep the runtime's thread running while another thread works, and a way
//! to hand a task's waker to another thread.

use std::future::{Future, poll_fn};
use std::task::{Poll, Waker};

use loom::future::AtomicWaker;
use loom::sync::atomic::{AtomicBool, Ordering};
use loom::sync::{Arc, Condvar, Mutex};
use loom::thread;

use crate::Runtime;

/// How many times Loom may preempt a thread in a model. A runtime's turn
/// makes many scheduling points, which grow the exploration steeply with
/// each preemption, and the races these models look for need few.
const PREEMPTIONS: usize = 3;

/// Runs `model` under Loom, within [`PREEMPTIONS`]. The environment
/// (`LOOM_MAX_PREEMPTIONS`) overrides the bound, here and in [`check_within`].
pub(crate) fn check(model: impl Fn() + Sync + Send + 'static) {
    check_within(PREEMPTIONS, model);
}

/// Runs `model` under Loom within `preemptions`, for one with more threads,
/// whose exploration grows faster with each preemption.
pub(crate) fn check_within(preemptions: usize, model: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound.get_or_insert(preemptions);
    builder.check(model);
}

/// Holds the runtime's thread in `block_on` until the other thread is done,
/// so that the runtime runs its tasks, and is woken, meanwhile.
#[derive(Default)]
struct Done {
    set: AtomicBool,
    waker: AtomicWaker,
}

impl Done {
    fn set(&self) {
        self.set.store(true, Ordering::Release);
        self.waker.wake();
    }

    fn wait(&self) -> impl Future<Output = ()> + '_ {
        poll_fn(|cx| {
            self.waker.register_by_ref(cx.waker());
            if self.set.load(Ordering::Acquire) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
    }
}

/// Runs `work` on a second thread while this one runs `rt` until `work` is
/// done, and joins it.
pub(crate) fn run_beside(rt: &Runtime, work: impl FnOnce() + Send + 'static) {
    let done = Arc::new(Done::default());
    let finished = done.clone();
    let worker = thread::spawn(move || {
        work();
        finished.set();
    });
    rt.block_on(done.wait());
    worker.join().unwrap();
}

/// A waker that a task leaves for another thread, which waits for it.
#[derive(Default)]
pub(crate) struct WakerSlot {
    waker: Mutex<Option<Waker>>,
    put: Condvar,
}

impl WakerSlot {
    /// Leaves a clone of `waker` for the thread that waits.
    pub(crate) fn put(&self, waker: &Waker) {
        *self.waker.lock().unwrap() = Some(waker.clone());
        self.put.notify_all();
    }

    /// Waits for the waker, and returns a clone of it.
    pub(crate) fn wait(&self) -> Waker {
        let mut slot = self.waker.lock().unwrap();
        loop {
            match &*slot {
                Some(waker) => return waker.clone(),
                None => slot = self.put.wait(slot).unwrap(),
            }
        }
    }

    /// Waits for the waker, and takes it.
    pub(crate) fn take(&self) -> Waker {
        let mut slot = self.waker.lock().unwrap();
        loop {
            match slot.take() {
                Some(waker) => return waker,
                None => slot = self.put.wait(slot).unwrap(),
            }
        }
    }
}
