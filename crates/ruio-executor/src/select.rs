//! Waiting on several futures for the first to finish: what the expansion
//! of [`select!`](crate::select) is made of.
//!
//! The futures of a `select!` are the arms of a list, a pair of the first arm
//! and the list of the rest, down to `()`. Polling the list is a function of
//! its type, which the compiler inlines arm by arm: the first poll of a
//! `select!` is the polls of its futures one after another, and nothing else.

use std::fmt;
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::coop;

/// On one pass of the scheduler in this many, a select begins with a later
/// arm than its first.
const TURN: u32 = 64;

/// The output of a list with no arms, which never finishes.
#[derive(Debug)]
pub enum Never {}

/// Which arm of a list finished, with its output.
#[derive(Debug)]
pub enum Won<H, T> {
    /// The list's first arm.
    First(H),
    /// One of the arms after it.
    Rest(T),
}

/// One arm of a `select!`.
pub trait Arm {
    /// What the arm's future gives.
    type Output;

    /// Polls the arm's future, if it has one.
    fn poll_arm(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output>;
}

/// An arm with no guard.
pub struct Always<F>(pub F);

/// An arm whose guard may have left it without its future.
pub struct Guarded<F>(pub Option<F>);

impl<F: Future> Arm for Always<F> {
    type Output = F::Output;

    #[inline(always)]
    fn poll_arm(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        // SAFETY: the future is pinned with its arm, which never moves it.
        unsafe { self.map_unchecked_mut(|arm| &mut arm.0) }.poll(cx)
    }
}

impl<F: Future> Arm for Guarded<F> {
    type Output = F::Output;

    #[inline(always)]
    fn poll_arm(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        // SAFETY: the future is pinned with its arm, which never moves it.
        match unsafe { self.map_unchecked_mut(|arm| &mut arm.0) }.as_pin_mut() {
            Some(future) => future.poll(cx),
            None => Poll::Pending,
        }
    }
}

impl<F> fmt::Debug for Always<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Always").finish_non_exhaustive()
    }
}

impl<F> fmt::Debug for Guarded<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Guarded")
            .field("on", &self.0.is_some())
            .finish_non_exhaustive()
    }
}

/// The arms of a `select!`: `()`, or an arm and the arms after it.
pub trait Arms {
    /// Which arm finished, with its output.
    type Output;

    /// How many arms there are.
    const LEN: u32;

    /// Polls the arms in order, up to the first that is ready.
    fn poll_in_order(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output>;

    /// Polls in order the arms after the first `skip`.
    fn poll_after(self: Pin<&mut Self>, cx: &mut Context<'_>, skip: u32) -> Poll<Self::Output>;

    /// Polls in order the first `count` arms.
    fn poll_first(self: Pin<&mut Self>, cx: &mut Context<'_>, count: u32) -> Poll<Self::Output>;
}

impl Arms for () {
    type Output = Never;

    const LEN: u32 = 0;

    #[inline(always)]
    fn poll_in_order(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Never> {
        Poll::Pending
    }

    fn poll_after(self: Pin<&mut Self>, _: &mut Context<'_>, _: u32) -> Poll<Never> {
        Poll::Pending
    }

    fn poll_first(self: Pin<&mut Self>, _: &mut Context<'_>, _: u32) -> Poll<Never> {
        Poll::Pending
    }
}

impl<H: Arm, T: Arms> Arms for (H, T) {
    type Output = Won<H::Output, T::Output>;

    const LEN: u32 = 1 + T::LEN;

    #[inline(always)]
    fn poll_in_order(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (head, tail) = split(self);
        if let Poll::Ready(output) = head.poll_arm(cx) {
            return Poll::Ready(Won::First(output));
        }
        tail.poll_in_order(cx).map(Won::Rest)
    }

    fn poll_after(self: Pin<&mut Self>, cx: &mut Context<'_>, skip: u32) -> Poll<Self::Output> {
        let (head, tail) = split(self);
        if skip > 0 {
            return tail.poll_after(cx, skip - 1).map(Won::Rest);
        }
        if let Poll::Ready(output) = head.poll_arm(cx) {
            return Poll::Ready(Won::First(output));
        }
        tail.poll_after(cx, 0).map(Won::Rest)
    }

    fn poll_first(self: Pin<&mut Self>, cx: &mut Context<'_>, count: u32) -> Poll<Self::Output> {
        if count == 0 {
            return Poll::Pending;
        }
        let (head, tail) = split(self);
        if let Poll::Ready(output) = head.poll_arm(cx) {
            return Poll::Ready(Won::First(output));
        }
        tail.poll_first(cx, count - 1).map(Won::Rest)
    }
}

/// A pinned list's first arm and the arms after it, each pinned.
#[inline(always)]
fn split<H, T>(list: Pin<&mut (H, T)>) -> (Pin<&mut H>, Pin<&mut T>) {
    // SAFETY: nothing moves out of the pair through this reference.
    let (head, tail) = unsafe { list.get_unchecked_mut() };
    // SAFETY: the head is pinned with the list.
    let head = unsafe { Pin::new_unchecked(head) };
    // SAFETY: so is the tail.
    let tail = unsafe { Pin::new_unchecked(tail) };
    (head, tail)
}

/// Finishes with the first of its arms to be ready.
///
/// The arms are polled in order, so an arm that is ready every time would
/// keep those after it from ever being taken. A `FAIR` select begins a poll
/// with a later arm instead, and goes round to the first: after a poll that
/// the task's budget cut short, which is the poll of a task that never has
/// to wait, and on one pass of the scheduler in sixty-four, which reaches a
/// task whose own waits keep its budget from running out. Neither costs the
/// poll that finds an arm ready more than a read of the pass.
pub struct Select<L, const FAIR: bool> {
    arms: L,
    /// The arm the next poll begins with, if not the first.
    start: u32,
}

/// A select whose polls take turns among its arms; see [`Select`].
#[inline(always)]
pub fn fair<L: Arms>(arms: L) -> Select<L, true> {
    Select { arms, start: 0 }
}

/// A select that always polls its arms in order.
#[inline(always)]
pub fn biased<L: Arms>(arms: L) -> Select<L, false> {
    Select { arms, start: 0 }
}

/// An arm after the first, a different one from pass to pass.
#[cold]
fn later(len: u32) -> u32 {
    let pass = coop::pass();
    1 + (pass / TURN).wrapping_add(pass) % (len - 1)
}

/// Polls the arms from `start` on, then those before it.
#[cold]
#[inline(never)]
fn poll_around<L: Arms>(
    mut arms: Pin<&mut L>,
    cx: &mut Context<'_>,
    start: u32,
) -> Poll<L::Output> {
    if let Poll::Ready(won) = arms.as_mut().poll_after(cx, start) {
        return Poll::Ready(won);
    }
    arms.poll_first(cx, start)
}

impl<L: Arms, const FAIR: bool> Future for Select<L, FAIR> {
    type Output = L::Output;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<L::Output> {
        // SAFETY: nothing moves out of the select through this reference.
        let this = unsafe { self.get_unchecked_mut() };
        // SAFETY: the arms are pinned with the select.
        let arms = unsafe { Pin::new_unchecked(&mut this.arms) };
        if !FAIR || L::LEN < 2 {
            return arms.poll_in_order(cx);
        }
        if this.start == 0 && coop::pass() % TURN == TURN - 1 {
            this.start = later(L::LEN);
        }
        let polled = if this.start == 0 {
            arms.poll_in_order(cx)
        } else {
            poll_around(arms, cx, mem::take(&mut this.start))
        };
        if polled.is_pending() && !coop::has_budget_remaining() {
            this.start = later(L::LEN);
        }
        polled
    }
}

impl<L, const FAIR: bool> fmt::Debug for Select<L, FAIR> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Select")
            .field("fair", &FAIR)
            .finish_non_exhaustive()
    }
}

/// Waits on several futures at once, and runs the branch of the first to
/// finish.
///
/// ```
/// use std::time::Duration;
///
/// use ruio_executor::sync::oneshot;
/// use ruio_executor::time::sleep;
///
/// # ruio_executor::Runtime::new()?.block_on(async {
/// let (answer, reply) = oneshot::channel();
/// answer.send(42).unwrap();
/// let got = ruio_executor::select! {
///     reply = reply => reply.ok(),
///     () = sleep(Duration::from_secs(5)) => None,
/// };
/// assert_eq!(got, Some(42));
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// A branch is `pattern = future => handler`, with a comma after it unless
/// the handler is a block; the future is anything that is [`IntoFuture`].
/// The futures are made in the order written and polled together, on the
/// task that awaits the `select!`. As soon as one is ready, the others are
/// dropped, its output is bound to its pattern, and the `select!` is its
/// handler's value. A handler runs once the futures are gone, so it can use
/// what they borrowed, and it is code of the enclosing function: `?`,
/// `break`, `continue` and `return` mean what they do outside the
/// `select!`. Every handler gives the same type.
///
/// A pattern has to match whatever its future gives, as a `let` does. One
/// that might not match is an error when the program is built, rather than
/// a branch that is silently left out.
///
/// # Order
///
/// The futures are polled in the order written, and the first that is ready
/// wins. So the cheapest first poll is the one that finds its first future
/// ready, which then costs that future's poll alone: no later future is
/// polled, and none has to arm a wait only to drop it.
///
/// A future that is ready every time would keep the others from ever
/// winning, so now and then a `select!` begins with a later future and
/// goes round to the first: in the poll after one that the
/// [budget](crate::coop) cut short, and on one pass of the runtime over its
/// tasks in sixty-four. `biased;` before the first branch turns that off,
/// for a `select!` whose order is a priority.
///
/// ```
/// # ruio_executor::Runtime::new()?.block_on(async {
/// let urgent = async { 1 };
/// let routine = async { 2 };
/// let first = ruio_executor::select! {
///     biased;
///     value = urgent => value,
///     value = routine => value,
/// };
/// assert_eq!(first, 1);
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// # Guards
///
/// `pattern = future, if guard => handler` takes part only if `guard` is
/// true. The guards are evaluated first, in order, before any future is
/// made, and a branch whose guard is false does not make its future at all.
/// When every branch has a guard, an `else` branch says what the `select!`
/// is if none of them holds.
///
/// ```
/// # ruio_executor::Runtime::new()?.block_on(async {
/// let mut pending: Option<u32> = None;
/// let value = ruio_executor::select! {
///     value = async { pending.take().unwrap() }, if pending.is_some() => value,
///     else => 0,
/// };
/// assert_eq!(value, 0);
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// A future in a guarded branch cannot borrow a temporary of its own
/// expression: bind the temporary with a `let` first.
///
/// # Waits that outlast a branch
///
/// A future that loses is dropped, and what it was waiting for with it. In
/// a loop, a wait that rarely ends, for a shutdown say, is made and dropped
/// again every time round. To keep one wait for the whole loop, pin the
/// future outside it and select on a reference:
///
/// ```
/// use std::pin::pin;
///
/// use ruio_executor::sync::{CancellationToken, mpsc};
///
/// # ruio_executor::Runtime::new()?.block_on(async {
/// let (sender, mut receiver) = mpsc::unbounded_channel();
/// let shutdown = CancellationToken::new();
/// sender.send(1).unwrap();
/// drop(sender);
///
/// let mut cancelled = pin!(shutdown.cancelled());
/// let mut sum = 0;
/// loop {
///     ruio_executor::select! {
///         () = &mut cancelled => break,
///         message = receiver.recv() => match message {
///             Some(value) => sum += value,
///             None => break,
///         },
///     }
/// }
/// assert_eq!(sum, 1);
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// # Errors when built
///
/// A pattern that its future's output might not match:
///
/// ```compile_fail
/// # async fn refutable(mut receiver: ruio_executor::sync::mpsc::UnboundedReceiver<u32>) {
/// ruio_executor::select! {
///     Some(value) = receiver.recv() => drop(value),
/// }
/// # }
/// ```
///
/// Guards on every branch, and nothing for when none holds:
///
/// ```compile_fail
/// # async fn unguarded(on: bool) {
/// ruio_executor::select! {
///     () = async {}, if on => {}
/// }
/// # }
/// ```
///
/// An `else` that could never run, as a branch without a guard always takes
/// part:
///
/// ```compile_fail
/// # async fn unreachable() {
/// ruio_executor::select! {
///     () = async {} => {}
///     else => {}
/// }
/// # }
/// ```
#[macro_export]
macro_rules! select {
    // Every branch is read: a branch without a guard always takes part,
    // and without one an `else` says what happens when none does. These
    // come before the rules that read a branch, which take `else` for the
    // start of a pattern.
    (@branch $order:ident [$($free:tt)+] ($($path:tt)*) {$($done:tt)+}) => {
        $crate::select!(@wait $order $($done)+)
    };
    (@branch $order:ident [] ($($path:tt)*)
        {$({($($at:tt)*) $p:pat = $f:expr, $g:tt => $h:expr})+} else => $e:expr $(,)?) => {{
        #[allow(unused_parens)]
        let __on = $crate::select!(@guards $($g)+);
        if false $(|| __on $($at)* . 0)+ {
            $crate::select!(@wait_on __on $order $({($($at)*) $p = $f, $g => $h})+)
        } else {
            $e
        }
    }};
    (@branch $order:ident [] ($($path:tt)*) {$($done:tt)+}) => {
        ::core::compile_error!(
            "every branch of this `select!` has a guard: add an `else` branch for when none holds"
        )
    };
    (@branch $order:ident [$($free:tt)+] ($($path:tt)*) {$($done:tt)+} else => $e:expr $(,)?) => {
        ::core::compile_error!(
            "this `else` never runs: a branch without a guard always takes part, and its pattern always matches"
        )
    };

    // A branch is read into `{ (path) pattern = future,
    // guard => handler }`, where the path is the `. 1`s that lead to the
    // branch in a list, and the guard is `(if condition)` or `()`. A `+` is
    // kept for each branch without a guard.
    (@branch $order:ident [$($free:tt)*] ($($path:tt)*) {$($done:tt)*}
        $p:pat = $f:expr, if $c:expr => $h:block, $($rest:tt)*) => {
        $crate::select!(@branch $order [$($free)*] ($($path)* . 1)
            {$($done)* {($($path)*) $p = $f, (if $c) => $h}} $($rest)*)
    };
    (@branch $order:ident [$($free:tt)*] ($($path:tt)*) {$($done:tt)*}
        $p:pat = $f:expr, if $c:expr => $h:block $($rest:tt)*) => {
        $crate::select!(@branch $order [$($free)*] ($($path)* . 1)
            {$($done)* {($($path)*) $p = $f, (if $c) => $h}} $($rest)*)
    };
    (@branch $order:ident [$($free:tt)*] ($($path:tt)*) {$($done:tt)*}
        $p:pat = $f:expr, if $c:expr => $h:expr, $($rest:tt)*) => {
        $crate::select!(@branch $order [$($free)*] ($($path)* . 1)
            {$($done)* {($($path)*) $p = $f, (if $c) => $h}} $($rest)*)
    };
    (@branch $order:ident [$($free:tt)*] ($($path:tt)*) {$($done:tt)*}
        $p:pat = $f:expr, if $c:expr => $h:expr) => {
        $crate::select!(@branch $order [$($free)*] ($($path)* . 1)
            {$($done)* {($($path)*) $p = $f, (if $c) => $h}})
    };
    (@branch $order:ident [$($free:tt)*] ($($path:tt)*) {$($done:tt)*}
        $p:pat = $f:expr => $h:block, $($rest:tt)*) => {
        $crate::select!(@branch $order [$($free)* +] ($($path)* . 1)
            {$($done)* {($($path)*) $p = $f, () => $h}} $($rest)*)
    };
    (@branch $order:ident [$($free:tt)*] ($($path:tt)*) {$($done:tt)*}
        $p:pat = $f:expr => $h:block $($rest:tt)*) => {
        $crate::select!(@branch $order [$($free)* +] ($($path)* . 1)
            {$($done)* {($($path)*) $p = $f, () => $h}} $($rest)*)
    };
    (@branch $order:ident [$($free:tt)*] ($($path:tt)*) {$($done:tt)*}
        $p:pat = $f:expr => $h:expr, $($rest:tt)*) => {
        $crate::select!(@branch $order [$($free)* +] ($($path)* . 1)
            {$($done)* {($($path)*) $p = $f, () => $h}} $($rest)*)
    };
    (@branch $order:ident [$($free:tt)*] ($($path:tt)*) {$($done:tt)*}
        $p:pat = $f:expr => $h:expr) => {
        $crate::select!(@branch $order [$($free)* +] ($($path)* . 1)
            {$($done)* {($($path)*) $p = $f, () => $h}})
    };

    (@wait $order:ident $({($($at:tt)*) $p:pat = $f:expr, $g:tt => $h:expr})+) => {{
        #[allow(unused_variables, unused_parens)]
        let __on = $crate::select!(@guards $($g)+);
        $crate::select!(@wait_on __on $order $({($($at)*) $p = $f, $g => $h})+)
    }};
    // The futures live to the end of this statement, and are gone before
    // any handler runs.
    (@wait_on $on:ident $order:ident $({($($at:tt)*) $p:pat = $f:expr, $g:tt => $h:expr})+) => {{
        let __won = $crate::__private::select::$order(
            $crate::select!(@arms $on $({($($at)*) $f, $g})+)
        ).await;
        $crate::select!(@take __won $({$p => $h})+)
    }};

    (@guards) => { () };
    (@guards () $($rest:tt)*) => { (true, $crate::select!(@guards $($rest)*)) };
    (@guards (if $c:expr) $($rest:tt)*) => { ($c, $crate::select!(@guards $($rest)*)) };

    (@arms $on:ident) => { () };
    (@arms $on:ident {($($at:tt)*) $f:expr, ()} $($rest:tt)*) => {
        (
            $crate::__private::select::Always(::core::future::IntoFuture::into_future($f)),
            $crate::select!(@arms $on $($rest)*),
        )
    };
    (@arms $on:ident {($($at:tt)*) $f:expr, (if $c:expr)} $($rest:tt)*) => {
        (
            $crate::__private::select::Guarded(if $on $($at)* . 0 {
                ::core::option::Option::Some(::core::future::IntoFuture::into_future($f))
            } else {
                ::core::option::Option::None
            }),
            $crate::select!(@arms $on $($rest)*),
        )
    };

    (@take $won:ident) => { match $won {} };
    (@take $won:ident {$p:pat => $h:expr} $($rest:tt)*) => {
        match $won {
            $crate::__private::select::Won::First(__output) => {
                let $p = __output;
                $h
            }
            $crate::__private::select::Won::Rest($won) => $crate::select!(@take $won $($rest)*),
        }
    };

    (biased; $($branches:tt)+) => {
        $crate::select!(@branch biased [] () {} $($branches)+)
    };
    ($($branches:tt)+) => {
        $crate::select!(@branch fair [] () {} $($branches)+)
    };
    () => {
        ::core::compile_error!("`select!` needs at least one branch")
    };
}
