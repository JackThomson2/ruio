//! What the executor's models share: the bound on their schedules and a
//! way to keep the runtime's thread running while another thread works.

use std::future::{Future, poll_fn};
use std::task::Poll;

use loom::future::AtomicWaker;
use loom::sync::Arc;
use loom::sync::atomic::{AtomicBool, Ordering};
use loom::thread;

use crate::Runtime;

/// How many times Loom may preempt a thread in a model. A runtime's turn
/// makes many scheduling points, which grow the exploration steeply with
/// each preemption, and the races these models look for need few.
const PREEMPTIONS: usize = 3;

/// Runs `model` under Loom, within [`PREEMPTIONS`] unless the environment
/// (`LOOM_MAX_PREEMPTIONS`) says otherwise.
pub(crate) fn check(model: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound.get_or_insert(PREEMPTIONS);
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
