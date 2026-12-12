//! Polling a future once: [`poll!`](crate::poll!).

/// Polls a future once with the current task's waker and returns its
/// [`Poll`](std::task::Poll), even when it is pending.
///
/// Use `poll!` in an `async` function or block. It takes its argument by
/// value and drops it after the poll. To keep a pending future, pass a
/// mutable reference instead. The argument must implement [`Unpin`], so
/// pin an `async` block with [`pin!`](crate::pin!) first:
///
/// ```
/// use std::task::Poll;
///
/// # ruio_executor::Runtime::new()?.block_on(async {
/// ruio_executor::pin! {
///     let work = async {
///         ruio_executor::yield_now().await;
///         42
///     };
/// }
/// assert_eq!(ruio_executor::poll!(&mut work), Poll::Pending);
/// assert_eq!(work.await, 42);
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
#[macro_export]
macro_rules! poll {
    ($future:expr $(,)?) => {
        // Keep temporaries the future borrows alive through the poll.
        match $future {
            mut future => {
                ::core::future::poll_fn(move |cx| {
                    let pinned = ::core::pin::Pin::new(&mut future);
                    ::core::task::Poll::Ready(::core::future::Future::poll(pinned, cx))
                })
                .await
            }
        }
    };
}
