//! Running several futures on one task until all have finished: what the
//! expansions of [`join!`](crate::join) and [`try_join!`](crate::try_join)
//! are made of.
//!
//! The futures are the slots of a list, a pair of the first slot and the
//! list of the rest, down to `()`, and polling the list is a function of its
//! type, which the compiler inlines slot by slot. A slot holds its future
//! or, once that has finished while others have not, its value, in the same
//! memory; which one, two bits of a word of the join say. So making a join
//! writes one word beside the futures, and a poll in which every future
//! finishes hands their values over without writing any slot: it costs what
//! awaiting the futures one after another does.

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::coop;

/// A slot's two bits when it holds its future.
const RUNNING: u64 = 0;
/// When it holds the value its future gave.
const KEPT: u64 = 1;
/// When it holds nothing: its future is dropped and its value taken.
const EMPTY: u64 = 2;
/// The bits of one slot.
const SLOT: u64 = 3;

/// What a join makes of a future's output: a value to keep, or a reason to
/// stop at once.
pub trait Policy<O> {
    /// What the join gives for the future.
    type Value;
    /// What ends the join early.
    type Break;

    /// Sorts an output into one or the other.
    fn judge(output: O) -> ControlFlow<Self::Break, Self::Value>;
}

/// `join!`: every output is a value.
#[derive(Debug)]
pub struct All;

/// `try_join!`: an `Err` ends the join.
#[derive(Debug)]
pub struct Try;

impl<O> Policy<O> for All {
    type Value = O;
    type Break = Infallible;

    #[inline(always)]
    fn judge(output: O) -> ControlFlow<Infallible, O> {
        ControlFlow::Continue(output)
    }
}

impl<T, E> Policy<Result<T, E>> for Try {
    type Value = T;
    type Break = E;

    #[inline(always)]
    fn judge(output: Result<T, E>) -> ControlFlow<E, T> {
        match output {
            Ok(value) => ControlFlow::Continue(value),
            Err(error) => ControlFlow::Break(error),
        }
    }
}

/// A future of a join or, once it has finished, the value it gave. The
/// join's state says which.
pub union Slot<F: Future, P: Policy<F::Output>> {
    future: ManuallyDrop<F>,
    value: ManuallyDrop<P::Value>,
}

/// A slot that holds `future`.
#[inline(always)]
pub fn slot<F: Future, P: Policy<F::Output>>(future: F) -> Slot<F, P> {
    Slot {
        future: ManuallyDrop::new(future),
    }
}

impl<F: Future, P: Policy<F::Output>> Slot<F, P> {
    /// The future the slot holds.
    ///
    /// # Safety
    ///
    /// The slot holds its future, and is pinned.
    #[inline(always)]
    unsafe fn future(&mut self) -> Pin<&mut F> {
        // SAFETY: the slot holds its future.
        let future = unsafe { &mut self.future };
        // SAFETY: the slot is pinned, and its future with it.
        unsafe { Pin::new_unchecked(&mut **future) }
    }

    /// Drops the future the slot holds, where it is pinned.
    ///
    /// # Safety
    ///
    /// The slot holds its future, which is not used again.
    #[inline(always)]
    unsafe fn drop_future(&mut self) {
        // SAFETY: the slot holds its future.
        let future = unsafe { &mut self.future };
        // SAFETY: nothing uses the future after this.
        unsafe { ManuallyDrop::drop(future) };
    }

    /// Drops the value the slot keeps.
    ///
    /// # Safety
    ///
    /// The slot keeps a value, which is not used again.
    #[inline(always)]
    unsafe fn drop_value(&mut self) {
        // SAFETY: the slot keeps a value.
        let value = unsafe { &mut self.value };
        // SAFETY: nothing uses the value after this.
        unsafe { ManuallyDrop::drop(value) };
    }

    /// Drops the future and keeps `value` in its place.
    ///
    /// # Safety
    ///
    /// The slot holds its future, and `state` is its join's, with the
    /// slot's bits at `bit`.
    #[inline]
    unsafe fn keep(&mut self, value: P::Value, state: &mut u64, bit: u32) {
        // Empty while the future drops, so that a panic in its destructor
        // leaves nothing to drop twice.
        *state |= EMPTY << bit;
        // SAFETY: the slot holds its future, and the state no longer says so.
        unsafe { self.drop_future() };
        self.value = ManuallyDrop::new(value);
        *state ^= (EMPTY | KEPT) << bit;
    }

    /// Takes the value the slot keeps.
    ///
    /// # Safety
    ///
    /// The slot keeps a value, and `state` is its join's, with the slot's
    /// bits at `bit`.
    #[inline]
    unsafe fn take(&mut self, state: &mut u64, bit: u32) -> P::Value {
        *state ^= (KEPT | EMPTY) << bit;
        // SAFETY: the slot keeps a value.
        let value = unsafe { &mut self.value };
        // SAFETY: the state now says the value is gone.
        unsafe { ManuallyDrop::take(value) }
    }
}

impl<F: Future, P: Policy<F::Output>> fmt::Debug for Slot<F, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Slot").finish_non_exhaustive()
    }
}

/// The slots of a join: `()`, or a slot and the slots after it.
///
/// `state` is the join's, and `bit` where the list's first slot has its
/// bits in it.
pub trait Slots<P, B> {
    /// The futures' values, as a list.
    type Values;

    /// How many slots there are.
    const LEN: u32;

    /// Polls in order the futures still running. Gives the values once
    /// every future has finished, and until then keeps those of the futures
    /// that have.
    ///
    /// # Safety
    ///
    /// `state` and `bit` are this list's.
    unsafe fn poll_all(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: &mut u64,
        bit: u32,
    ) -> ControlFlow<B, Option<Self::Values>>;

    /// Polls in order those of the `count` futures after the first `skip`
    /// that still run, and keeps the values of those that finish. Whether
    /// any of them still runs.
    ///
    /// # Safety
    ///
    /// `state` and `bit` are this list's.
    unsafe fn poll_kept(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: &mut u64,
        bit: u32,
        skip: u32,
        count: u32,
    ) -> ControlFlow<B, bool>;

    /// Takes the values, which every slot keeps.
    ///
    /// # Safety
    ///
    /// `state` and `bit` are this list's, and every slot keeps a value.
    unsafe fn take_all(&mut self, state: &mut u64, bit: u32) -> Self::Values;

    /// Drops what each slot holds.
    ///
    /// # Safety
    ///
    /// `state` and `bit` are this list's, which is not used again.
    unsafe fn drop_all(&mut self, state: u64, bit: u32);
}

impl<P, B> Slots<P, B> for () {
    type Values = ();

    const LEN: u32 = 0;

    #[inline(always)]
    unsafe fn poll_all(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut u64,
        _: u32,
    ) -> ControlFlow<B, Option<()>> {
        ControlFlow::Continue(Some(()))
    }

    #[inline(always)]
    unsafe fn poll_kept(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut u64,
        _: u32,
        _: u32,
        _: u32,
    ) -> ControlFlow<B, bool> {
        ControlFlow::Continue(false)
    }

    #[inline(always)]
    unsafe fn take_all(&mut self, _: &mut u64, _: u32) {}

    #[inline(always)]
    unsafe fn drop_all(&mut self, _: u64, _: u32) {}
}

impl<P, B, F, T> Slots<P, B> for (Slot<F, P>, T)
where
    F: Future,
    P: Policy<F::Output, Break = B>,
    T: Slots<P, B>,
{
    type Values = (P::Value, T::Values);

    const LEN: u32 = 1 + T::LEN;

    #[inline(always)]
    unsafe fn poll_all(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: &mut u64,
        bit: u32,
    ) -> ControlFlow<B, Option<Self::Values>> {
        // SAFETY: nothing moves out of the pair through this reference but
        // a value its slot keeps, which is not pinned.
        let (head, tail) = unsafe { self.get_unchecked_mut() };
        // SAFETY: the tail is pinned with the list.
        let tail = unsafe { Pin::new_unchecked(tail) };
        if *state >> bit & SLOT != RUNNING {
            // SAFETY: the tail's bits follow the head's.
            let values = unsafe { tail.poll_all(cx, state, bit + 2) }?;
            return ControlFlow::Continue(values.map(|values| {
                // SAFETY: a slot whose future has finished keeps its value
                // until the join does.
                (unsafe { head.take(state, bit) }, values)
            }));
        }
        // SAFETY: the slot holds its future, and is pinned with the list.
        let future = unsafe { head.future() };
        match future.poll(cx) {
            Poll::Ready(output) => {
                let value = P::judge(output)?;
                // SAFETY: the tail's bits follow the head's.
                let values = unsafe { tail.poll_all(cx, state, bit + 2) }?;
                ControlFlow::Continue(match values {
                    // The join is done: the future stays where it is until
                    // the join drops, and no slot is written.
                    Some(values) => Some((value, values)),
                    None => {
                        // SAFETY: the slot holds its future.
                        unsafe { head.keep(value, state, bit) };
                        None
                    }
                })
            }
            Poll::Pending => {
                // SAFETY: the tail's bits follow the head's.
                unsafe { tail.poll_kept(cx, state, bit + 2, 0, u32::MAX) }?;
                ControlFlow::Continue(None)
            }
        }
    }

    #[inline(never)]
    unsafe fn poll_kept(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: &mut u64,
        bit: u32,
        skip: u32,
        count: u32,
    ) -> ControlFlow<B, bool> {
        // SAFETY: nothing moves out of the pair through this reference.
        let (head, tail) = unsafe { self.get_unchecked_mut() };
        // SAFETY: the tail is pinned with the list.
        let tail = unsafe { Pin::new_unchecked(tail) };
        if skip > 0 {
            // SAFETY: the tail's bits follow the head's.
            return unsafe { tail.poll_kept(cx, state, bit + 2, skip - 1, count) };
        }
        if count == 0 {
            return ControlFlow::Continue(false);
        }
        let mut running = false;
        if *state >> bit & SLOT == RUNNING {
            // SAFETY: the slot holds its future, and is pinned with the list.
            let future = unsafe { head.future() };
            match future.poll(cx) {
                Poll::Ready(output) => {
                    let value = P::judge(output)?;
                    // SAFETY: the slot holds its future.
                    unsafe { head.keep(value, state, bit) };
                }
                Poll::Pending => running = true,
            }
        }
        // SAFETY: the tail's bits follow the head's.
        let rest = unsafe { tail.poll_kept(cx, state, bit + 2, 0, count - 1) }?;
        ControlFlow::Continue(running | rest)
    }

    #[inline]
    unsafe fn take_all(&mut self, state: &mut u64, bit: u32) -> Self::Values {
        // SAFETY: every slot keeps a value, this one too.
        let value = unsafe { self.0.take(state, bit) };
        // SAFETY: the tail's bits follow the head's.
        (value, unsafe { self.1.take_all(state, bit + 2) })
    }

    #[inline(always)]
    unsafe fn drop_all(&mut self, state: u64, bit: u32) {
        match state >> bit & SLOT {
            // SAFETY: the slot holds its future.
            RUNNING => unsafe { self.0.drop_future() },
            // SAFETY: the slot keeps a value.
            KEPT => unsafe { self.0.drop_value() },
            _ => {}
        }
        // SAFETY: the tail's bits follow the head's.
        unsafe { self.1.drop_all(state, bit + 2) };
    }
}

/// Finishes once every future of its slots has, with their values, or as
/// soon as one of them ends it.
///
/// The futures are polled in order. One that is ready with more work every
/// time it is polled would spend the task's budget before the others are
/// asked, poll after poll, so after a poll that the budget cut short the
/// next begins one future further on, and goes round.
pub struct Join<L: Slots<P, B>, P, B> {
    slots: L,
    /// Two bits a slot, the first slot's lowest.
    state: u64,
    /// The slot a poll begins with.
    start: u32,
    policy: PhantomData<fn() -> (P, B)>,
}

/// A join for `join!`.
#[inline(always)]
pub fn all<L: Slots<All, Infallible>>(slots: L) -> Join<L, All, Infallible> {
    Join::new(slots)
}

/// A join for `try_join!`.
#[inline(always)]
pub fn try_all<L: Slots<Try, B>, B>(slots: L) -> Join<L, Try, B> {
    Join::new(slots)
}

impl<L: Slots<P, B>, P, B> Join<L, P, B> {
    /// A word of state has two bits for each of this many slots.
    const FITS: () = assert!(L::LEN <= 32, "a join takes at most 32 futures");

    #[inline(always)]
    fn new(slots: L) -> Self {
        let () = Self::FITS;
        Self {
            slots,
            state: 0,
            start: 0,
            policy: PhantomData,
        }
    }

    /// Polls the futures from `start` on, then those before it.
    #[cold]
    #[inline(never)]
    fn poll_around(
        mut slots: Pin<&mut L>,
        cx: &mut Context<'_>,
        state: &mut u64,
        start: u32,
    ) -> ControlFlow<B, Option<L::Values>> {
        // SAFETY: the state is these slots', from its lowest bit.
        let after = unsafe { slots.as_mut().poll_kept(cx, state, 0, start, u32::MAX) }?;
        // SAFETY: as above.
        let before = unsafe { slots.as_mut().poll_kept(cx, state, 0, 0, start) }?;
        if after | before {
            return ControlFlow::Continue(None);
        }
        // SAFETY: values are not pinned, and are all that the slots hold.
        let slots = unsafe { slots.get_unchecked_mut() };
        // SAFETY: no future still runs, so every slot keeps its value.
        ControlFlow::Continue(Some(unsafe { slots.take_all(state, 0) }))
    }
}

impl<L: Slots<P, B>, P, B> Future for Join<L, P, B> {
    type Output = ControlFlow<B, L::Values>;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: nothing moves out of the join through this reference.
        let this = unsafe { self.get_unchecked_mut() };
        // SAFETY: the slots are pinned with the join.
        let slots = unsafe { Pin::new_unchecked(&mut this.slots) };
        let polled = if this.start == 0 {
            // SAFETY: the state is these slots', from its lowest bit.
            unsafe { slots.poll_all(cx, &mut this.state, 0) }
        } else {
            Self::poll_around(slots, cx, &mut this.state, this.start)
        };
        match polled {
            ControlFlow::Break(stop) => Poll::Ready(ControlFlow::Break(stop)),
            ControlFlow::Continue(Some(values)) => Poll::Ready(ControlFlow::Continue(values)),
            ControlFlow::Continue(None) => {
                if L::LEN > 1 && !coop::has_budget_remaining() {
                    this.start = (this.start + 1) % L::LEN;
                }
                Poll::Pending
            }
        }
    }
}

impl<L: Slots<P, B>, P, B> Drop for Join<L, P, B> {
    #[inline(always)]
    fn drop(&mut self) {
        // SAFETY: the state is these slots', which nothing uses after this.
        unsafe { self.slots.drop_all(self.state, 0) };
    }
}

impl<L: Slots<P, B>, P, B> fmt::Debug for Join<L, P, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Join").finish_non_exhaustive()
    }
}

/// Runs several futures at once on the task that awaits it, and gives
/// their outputs, in the order written, once all have finished.
///
/// ```
/// # ruio_executor::Runtime::new()?.block_on(async {
/// let (one, two) = ruio_executor::join!(async { 1 }, async { "two" });
/// assert_eq!((one, two), (1, "two"));
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// Each argument is anything that is [`IntoFuture`]; there may be up to 32.
/// The futures take turns on one task, so they run concurrently and not in
/// parallel: for work that should use another core, [`spawn_on`] a task and
/// join its handle. A future that panics takes the others with it.
///
/// Futures that are all ready when first polled cost what awaiting them one
/// after another does; the join keeps a future's output only while it
/// waits for another's. They are polled in the order written, and a future
/// that spends the task's [budget](crate::coop) before the others are
/// asked goes last in the poll after.
///
/// [`spawn_on`]: crate::spawn_on
#[macro_export]
macro_rules! join {
    // Each future is read with the path of `. 1`s that leads to its value in
    // the list of them.
    (@read $join:ident ($($path:tt)*) {$($done:tt)*} $f:expr, $($rest:tt)*) => {
        $crate::join!(@read $join ($($path)* . 1) {$($done)* {($($path)*) $f}} $($rest)*)
    };
    // The futures live to the end of the statement that awaits them.
    (@read $join:ident ($($path:tt)*) {$({($($at:tt)*) $f:expr})+}) => {
        $crate::join!(@$join ($crate::__private::join::$join($crate::join!(@slots $($f,)+)).await)
            $(($($at)*))+)
    };
    (@all ($joined:expr) $(($($at:tt)*))+) => {
        match $joined {
            ::core::ops::ControlFlow::Continue(__values) => ($(__values $($at)* . 0,)+),
        }
    };
    (@try_all ($joined:expr) $(($($at:tt)*))+) => {
        match $joined {
            ::core::ops::ControlFlow::Continue(__values) => {
                ::core::result::Result::Ok(($(__values $($at)* . 0,)+))
            }
            ::core::ops::ControlFlow::Break(__error) => ::core::result::Result::Err(__error),
        }
    };

    (@slots) => { () };
    (@slots $f:expr, $($rest:expr,)*) => {
        (
            $crate::__private::join::slot(::core::future::IntoFuture::into_future($f)),
            $crate::join!(@slots $($rest,)*),
        )
    };

    () => { () };
    ($($f:expr),+ $(,)?) => {
        $crate::join!(@read all () {} $($f,)+)
    };
}

/// Runs several futures that give `Result`s at once on the task that
/// awaits it: `Ok` of their values, in the order written, once all have
/// finished, or the first `Err` as soon as one of them gives it, the
/// others dropped where they are.
///
/// ```
/// # ruio_executor::Runtime::new()?.block_on(async {
/// let both: Result<(u32, &str), String> =
///     ruio_executor::try_join!(async { Ok(1) }, async { Ok("two") });
/// assert_eq!(both, Ok((1, "two")));
///
/// let failed: Result<(u32, u32), &str> =
///     ruio_executor::try_join!(async { Err("failed") }, std::future::pending());
/// assert_eq!(failed, Err("failed"));
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// The futures share one error type. Otherwise it is [`join!`](crate::join).
#[macro_export]
macro_rules! try_join {
    () => { ::core::result::Result::Ok(()) };
    ($($f:expr),+ $(,)?) => {
        $crate::join!(@read try_all () {} $($f,)+)
    };
}
