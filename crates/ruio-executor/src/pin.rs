//! Pinning values in place: [`pin!`](crate::pin!).

/// Pins values in place, without allocating: each name it declares is a
/// `Pin<&mut T>` to a value that stays put until the enclosing block ends
/// and drops it.
///
/// A future that is polled through a reference, as one that outlasts the
/// turns of a loop of [`select!`](crate::select) is, must be pinned by its
/// owner first. [`Box::pin`] allocates for that; `pin!` keeps the value in
/// the block: on the stack or, in an `async` block or function, in its
/// future.
///
/// `pin! { let name = value; }` evaluates `value` into the place it stays
/// in, so a future that a function returns is written there by the
/// function, however large it is, rather than made elsewhere and moved:
///
/// ```
/// use std::time::Duration;
///
/// use ruio_executor::time::{sleep, timeout};
///
/// # ruio_executor::Runtime::new()?.block_on(async {
/// ruio_executor::pin! {
///     let work = sleep(Duration::from_millis(5));
/// }
/// // A timeout that runs out drops the reference it was lent, not the
/// // work, which the next wait takes up where the last one left it.
/// while timeout(Duration::from_millis(1), &mut work).await.is_err() {
///     println!("still at work");
/// }
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// `pin!(name)` pins a value that has its name already, as a function's
/// argument has, by moving it once into such a place. In either form the
/// name is the pinned reference from then on, and the value can be reached
/// through it alone:
///
/// ```
/// use std::future::Future;
/// use std::time::Duration;
///
/// use ruio_executor::time::{sleep, timeout};
///
/// /// Waits for `work`, with a word for every `period` it takes.
/// async fn watch<F: Future>(work: F, period: Duration) -> F::Output {
///     ruio_executor::pin!(work);
///     loop {
///         match timeout(period, &mut work).await {
///             Ok(output) => return output,
///             Err(_) => println!("still at work"),
///         }
///     }
/// }
///
/// # ruio_executor::Runtime::new()?.block_on(async {
/// let work = async {
///     sleep(Duration::from_millis(5)).await;
///     7
/// };
/// assert_eq!(watch(work, Duration::from_millis(1)).await, 7);
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// Both forms take several at once, as `pin! { let a = one(); let b = two(); }`
/// and `pin!(a, b)`, and are those of tokio's `pin!`. Where a pinned
/// reference is wanted as an expression rather than under a name,
/// [`std::pin::pin!`] makes one.
///
/// # Errors when built
///
/// A value that `pin!(name)` took, used after the block it was pinned in:
/// the value is that block's, and is dropped with it, not left free to move.
///
/// ```compile_fail
/// let name = String::new();
/// {
///     ruio_executor::pin!(name);
/// }
/// drop(name);
/// ```
#[macro_export]
macro_rules! pin {
    // Not `core::pin::pin!`, whose expansion is a labelled block: `$value`
    // could not `break` or `continue` a loop of the caller's from inside it.
    ($(let $name:ident = $value:expr;)*) => {
        $(
            let mut $name = $value;
            // SAFETY: the value is in the binding above, a local of the
            // caller's block that this binding shadows: nothing can name it
            // again, so it stays where it is until the block drops it. With
            // no type to coerce to, the reference is to that local itself.
            let mut $name = unsafe { ::core::pin::Pin::new_unchecked(&mut $name) };
        )*
    };
    // The rule above pins a local of the block it is used in, which the
    // `let` here makes of each value by moving it. Pinned where it stood, in
    // an outer block or outside a closure that borrowed it, a value could
    // be moved once this block had ended.
    ($($name:ident),* $(,)?) => {
        $crate::pin! {
            $(let $name = $name;)*
        }
    };
}
