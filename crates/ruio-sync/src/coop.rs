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

    /// How many passes the thread's scheduler has begun.
    static PASS: Cell<u32> = const { Cell::new(0) };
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
            LEFT.set(self.0);
        }
    }

    let before = LEFT.replace(SPENT + BUDGET);
    let _restore = Restore(before);
    poll()
}

/// Counts a pass of the thread's scheduler over its ready tasks, which the
/// scheduler calls as it begins one.
#[inline]
pub fn next_pass() {
    PASS.set(PASS.get().wrapping_add(1));
}

/// How many passes the thread's scheduler has begun, modulo 2^32: the same
/// for every poll of a pass, and zero where no scheduler counts them.
///
/// A combinator that prefers one of its futures takes turns by it: preferring
/// another on one pass in so many costs the others a read of this, and every
/// task of the thread changes its preference at once, so that none can keep
/// in step with the count and never see it change.
#[inline]
pub fn pass() -> u32 {
    PASS.get()
}

/// Returns `true` when the calling thread is currently polling inside a
/// budgeted runtime poll (or a Tokio runtime when the `tokio-coop` feature is
/// enabled).
#[inline]
pub(crate) fn in_async_runtime() -> bool {
    if LEFT.get() != UNLIMITED {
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
    if LEFT.get() == SPENT {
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

/// Fast single-read cooperative check for primitives whose work between
/// checking and spending the step cannot alter the thread-local budget.
#[inline(always)]
pub(crate) fn poll_step(cx: &mut Context<'_>) -> Poll<Step> {
    let left = LEFT.get();
    if left == SPENT {
        std::hint::cold_path();
        cx.waker().wake_by_ref();
        return Poll::Pending;
    }
    #[cfg(feature = "tokio-coop")]
    {
        let tokio = ready!(tokio::task::coop::poll_proceed(cx));
        Poll::Ready(Step { left, tokio })
    }
    #[cfg(not(feature = "tokio-coop"))]
    {
        Poll::Ready(Step { left })
    }
}

/// A step checked with [`poll_step`], carrying the cached budget byte so
/// [`Step::made_progress`] does not reload `LEFT` across an atomic barrier.
#[must_use = "a step is spent with `made_progress`, or dropped unspent"]
pub(crate) struct Step {
    left: u8,
    #[cfg(feature = "tokio-coop")]
    tokio: tokio::task::coop::RestoreOnPending,
}

impl Step {
    #[inline(always)]
    pub(crate) fn made_progress(self) {
        if self.left > SPENT {
            LEFT.set(self.left - 1);
        }
        #[cfg(feature = "tokio-coop")]
        self.tokio.made_progress();
    }
}

/// Whether the poll may still take a step. Once it may not, every primitive
/// asked is `Pending` whatever it holds, so a combinator that finds its
/// futures pending cannot tell from them which are ready; it can tell from
/// this that the task's next poll is the time to ask them in another order.
/// Outside a runtime there is always a step.
#[inline]
pub fn has_budget_remaining() -> bool {
    if LEFT.get() == SPENT {
        return false;
    }
    #[cfg(feature = "tokio-coop")]
    {
        tokio::task::coop::has_budget_remaining()
    }
    #[cfg(not(feature = "tokio-coop"))]
    {
        true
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
    let encoded = LEFT.get();
    if encoded > SPENT {
        LEFT.set(encoded - 1);
    }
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
    fn a_spent_budget_is_reported_until_the_next_poll() {
        assert!(has_budget_remaining());
        budgeted(|| {
            assert_eq!(spend_up_to(BUDGET - 1), BUDGET - 1);
            assert!(has_budget_remaining());
            assert_eq!(spend_up_to(1), 1);
            assert!(!has_budget_remaining());
            assert_eq!(spend_up_to(1), 0);
        });
        assert!(has_budget_remaining());
        budgeted(|| assert!(has_budget_remaining()));
    }

    #[test]
    fn passes_are_counted_per_thread() {
        let before = pass();
        next_pass();
        assert_eq!(pass(), before.wrapping_add(1));
        #[cfg(not(target_family = "wasm"))]
        std::thread::spawn(|| assert_eq!(pass(), 0)).join().unwrap();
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
