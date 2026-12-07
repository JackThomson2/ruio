//! The cooperative budget: how much a task may do in one poll before the
//! primitives it waits on make it yield.
//!
//! An io_uring operation always yields at least once, as its completion
//! comes through the ring. A channel, a lock or a semaphore can be ready
//! again and again, and a task looping on one would run on for ever,
//! holding up the other tasks and the ring. So each poll of a task, and of
//! the future given to `block_on`, may take 128 steps: a primitive that is
//! ready takes one, and once none are left it returns `Pending` instead,
//! having woken the task, which so goes to the back of the run queue.
//! Outside a runtime there is no budget, and primitives always proceed.
//!
//! A primitive of another crate's that can be ready again and again takes
//! part with [`poll_proceed`]: I/O that completes without the ring, such as
//! a read of a nonblocking socket that finds data waiting, or a future of
//! its own that wraps a queue.
//!
//! ```
//! use std::collections::VecDeque;
//! use std::future::poll_fn;
//! use std::task::Poll;
//!
//! use ruio_executor::coop;
//!
//! /// Takes the next value, or `None` once there are none, spending a step of
//! /// the task's budget for each value it takes.
//! async fn next(queue: &mut VecDeque<u32>) -> Option<u32> {
//!     poll_fn(|cx| {
//!         let proceed = std::task::ready!(coop::poll_proceed(cx));
//!         let value = queue.pop_front();
//!         if value.is_some() {
//!             proceed.made_progress();
//!         }
//!         Poll::Ready(value)
//!     })
//!     .await
//! }
//! # let mut queue = VecDeque::from([1, 2]);
//! # ruio_executor::Runtime::new().unwrap().block_on(async {
//! #     assert_eq!(next(&mut queue).await, Some(1));
//! # });
//! ```

use std::cell::Cell;
use std::task::{Context, Poll};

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
pub(crate) fn budgeted<R>(poll: impl FnOnce() -> R) -> R {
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
    Poll::Ready(Proceed(()))
}

/// A step that the poll may take; see [`poll_proceed`].
#[derive(Debug)]
#[must_use = "a step is spent with `made_progress`, or dropped unspent"]
pub struct Proceed(());

impl Proceed {
    /// Spends the step, for a primitive that was ready.
    #[inline]
    pub fn made_progress(self) {
        let _ = LEFT.try_with(|left| {
            let encoded = left.get();
            if encoded > SPENT {
                left.set(encoded - 1);
            }
        });
    }
}

#[cfg(test)]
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
}
