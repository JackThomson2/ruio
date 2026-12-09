//! The cooperative budget: how much a task may do in one poll before the
//! primitives it waits on make it yield.
//!
//! A channel, a lock or a semaphore can be ready again and again, and a task
//! looping on one would run on for ever, holding up the other tasks and the
//! I/O driver. So each poll of a task, and of the future given to `block_on`,
//! may take 128 steps: a primitive that is ready takes one, and once none are
//! left it returns `Pending` instead, having woken the task, which so goes to
//! the back of the run queue. Outside a runtime there is no budget, and
//! primitives always proceed.
//!
//! A primitive of another crate's that can be ready again and again takes
//! part with [`poll_proceed`]: I/O that completes without the ring, such as
//! a read of a nonblocking socket that finds data waiting, or a future of
//! its own that wraps a queue.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

/// How many steps one poll may take.
const BUDGET: u8 = 128;

const UNLIMITED: u8 = 0;
const SPENT: u8 = 1;

thread_local! {
    /// `UNLIMITED` outside a budget, otherwise `SPENT` plus the steps left.
    /// Neither sentinel moves when a previously obtained step is spent.
    static LEFT: Cell<u8> = const { Cell::new(UNLIMITED) };
}

/// Runs `poll`, a poll of a task or of the future given to `block_on`,
/// with a full budget, and gives the thread back the budget it had before.
#[inline]
pub fn budgeted<R>(poll: impl FnOnce() -> R) -> R {
    /// Restores the budget before, even if the poll panics.
    struct Restore(u8);

    impl Drop for Restore {
        #[inline]
        fn drop(&mut self) {
            let _ = LEFT.try_with(|left| left.set(self.0));
        }
    }

    let before = LEFT
        .try_with(|left| left.replace(SPENT + BUDGET))
        .unwrap_or(UNLIMITED);
    let _restore = Restore(before);
    poll()
}

/// Returns `true` when the calling thread is currently polling inside a
/// budgeted runtime poll (or a Tokio runtime when the `tokio-coop` feature is
/// enabled).
#[inline]
pub(crate) fn in_async_runtime() -> bool {
    if LEFT.try_with(Cell::get).is_ok_and(|left| left != UNLIMITED) {
        return true;
    }
    #[cfg(feature = "tokio-coop")]
    {
        if tokio::runtime::Handle::try_current().is_ok() {
            return true;
        }
    }
    false
}

/// Ready if the poll may take a step, which the primitive then spends with
/// [`Proceed::made_progress`] if it does make progress; otherwise wakes the
/// task, so that it is polled again after the others, and is `Pending`.
///
/// A primitive asks before it does anything: one that would be ready,
/// asked once the budget is spent, waits with the rest of the poll for the
/// task's next turn. One that is not ready drops the step unspent, and so
/// costs the budget nothing. Outside a runtime it is always ready.
#[inline]
pub fn poll_proceed(cx: &mut Context<'_>) -> Poll<Proceed> {
    if let Ok(SPENT) = LEFT.try_with(Cell::get) {
        std::hint::cold_path();
        cx.waker().wake_by_ref();
        return Poll::Pending;
    }
    #[cfg(feature = "tokio-coop")]
    {
        let tokio = ready!(tokio::task::coop::poll_proceed(cx));
        Poll::Ready(Proceed(TokioProceed { tokio }))
    }
    #[cfg(not(feature = "tokio-coop"))]
    {
        Poll::Ready(Proceed(()))
    }
}

/// A step that the poll may take; see [`poll_proceed`].
#[derive(Debug)]
#[must_use = "a step is spent with `made_progress`, or dropped unspent"]
pub struct Proceed(
    #[cfg(not(feature = "tokio-coop"))] (),
    #[cfg(feature = "tokio-coop")] TokioProceed,
);

#[cfg(feature = "tokio-coop")]
#[derive(Debug)]
struct TokioProceed {
    tokio: tokio::task::coop::RestoreOnPending,
}

#[cfg(feature = "tokio-coop")]
impl Proceed {
    /// Spends the step, for a primitive that was ready.
    #[inline]
    pub fn made_progress(self) {
        spend_ruio_step();
        self.0.tokio.made_progress();
    }
}

#[cfg(not(feature = "tokio-coop"))]
impl Proceed {
    /// Spends the step, for a primitive that was ready.
    #[inline]
    pub fn made_progress(self) {
        spend_ruio_step();
    }
}

#[inline]
fn spend_ruio_step() {
    let _ = LEFT.try_with(|left| {
        let encoded = left.get();
        if encoded > SPENT {
            left.set(encoded - 1);
        }
    });
}

/// Wraps a future so that each poll checks [`poll_proceed`] and spends a
/// budget step when the inner future completes.
pub(crate) fn cooperative<F: Future>(future: F) -> Cooperative<F> {
    Cooperative { future }
}

pub(crate) struct Cooperative<F> {
    future: F,
}

impl<F: Future> Future for Cooperative<F> {
    type Output = F::Output;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let proceed = ready!(poll_proceed(cx));
        // SAFETY: `Cooperative` does not move `future` after pinning; this is
        // standard structural pin projection.
        let future = unsafe { self.map_unchecked_mut(|this| &mut this.future) };
        let output = ready!(future.poll(cx));
        proceed.made_progress();
        Poll::Ready(output)
    }
}

#[cfg(all(test, not(ruio_loom)))]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::task::Waker;

    use super::*;

    fn spend_up_to(limit: u8) -> u8 {
        let mut cx = Context::from_waker(Waker::noop());
        for spent in 0..limit {
            let Poll::Ready(step) = poll_proceed(&mut cx) else {
                return spent;
            };
            step.made_progress();
        }
        limit
    }

    #[test]
    fn unwinding_a_nested_poll_restores_its_callers_remaining_steps() {
        budgeted(|| {
            assert_eq!(spend_up_to(1), 1);
            let mut inner = None;
            let result = catch_unwind(AssertUnwindSafe(|| {
                budgeted(|| {
                    inner = Some(spend_up_to(BUDGET + 1));
                    panic!("inner poll panicked");
                });
            }));
            assert!(result.is_err());
            assert_eq!(inner, Some(BUDGET));
            assert_eq!(spend_up_to(BUDGET), BUDGET - 1);
        });
        assert_eq!(spend_up_to(BUDGET + 1), BUDGET + 1);
    }

    #[test]
    fn blocking_ops_panic_inside_budgeted_context() {
        budgeted(|| {
            let m = crate::Mutex::new(0u32);
            assert!(catch_unwind(AssertUnwindSafe(|| m.blocking_lock())).is_err());

            let rw = crate::RwLock::new(0u32);
            assert!(catch_unwind(AssertUnwindSafe(|| rw.blocking_read())).is_err());
            assert!(catch_unwind(AssertUnwindSafe(|| rw.blocking_write())).is_err());

            let (_tx, mut rx) = crate::broadcast::channel::<u32>(4);
            assert!(catch_unwind(AssertUnwindSafe(|| rx.blocking_recv())).is_err());
        });
    }
}
