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
//! A future that waits on several others and finds them all pending asks
//! [`has_budget_remaining`] why: once the budget is spent every primitive
//! is pending, ready or not, and the task's next poll is the time to ask
//! them in another order, so that one that is always ready does not keep
//! the rest waiting.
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

pub use ruio_sync::coop::{Proceed, has_budget_remaining, poll_proceed};
pub(crate) use ruio_sync::coop::{budgeted, next_pass, pass};
