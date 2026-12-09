//! Blocking helpers for `blocking_*` methods called from non-async OS threads.

use std::future::Future;
use std::hint::spin_loop;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

struct ThreadUnpark(std::thread::Thread);

impl Wake for ThreadUnpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

thread_local! {
    static THREAD_UNPARK_WAKER: Waker = current_thread_waker();
}

fn current_thread_waker() -> Waker {
    Waker::from(Arc::new(ThreadUnpark(std::thread::current())))
}

/// Polls a blocking acquisition future to completion on the current OS thread.
///
/// Enqueues first with `Waker::noop()` and spins briefly in user-space (~10 us
/// max) so short FIFO handoffs avoid cross-core `Arc` refcount, `Thread::unpark`,
/// and OS park/unpark convoy overhead. If the wait outlasts the spin window,
/// swaps in the cached thread-local `ThreadUnpark` waker and sleeps in
/// `std::thread::park()` at 0% CPU.
#[inline]
pub(crate) fn block_on_sync_future<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let mut noop_cx = Context::from_waker(Waker::noop());
    if let Poll::Ready(out) = fut.as_mut().poll(&mut noop_cx) {
        return out;
    }
    for iter in 0..256u32 {
        let spins = if iter < 32 {
            1
        } else if iter < 96 {
            2
        } else if iter < 160 {
            4
        } else {
            8
        };
        for _ in 0..spins {
            spin_loop();
        }
        if let Poll::Ready(out) = fut.as_mut().poll(&mut noop_cx) {
            return out;
        }
    }
    park_thread(|cx| fut.as_mut().poll(cx))
}

/// Polls with this thread's cached waker and parks only after a pending poll.
pub(crate) fn park_thread<R>(mut poll: impl FnMut(&mut Context<'_>) -> Poll<R>) -> R {
    let mut wait = |waker: &Waker| {
        let mut cx = Context::from_waker(waker);
        loop {
            if let Poll::Ready(out) = poll(&mut cx) {
                return out;
            }
            std::thread::park();
        }
    };
    // Blocking operations can also run from another thread-local's destructor.
    THREAD_UNPARK_WAKER
        .try_with(&mut wait)
        .unwrap_or_else(|_| wait(&current_thread_waker()))
}

#[inline]
pub(crate) fn assert_not_in_async_context(op: &str) {
    assert!(
        !crate::coop::in_async_runtime(),
        "{op} cannot be called from within an async runtime context"
    );
}
