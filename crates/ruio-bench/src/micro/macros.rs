//! `select!`, `join!`, `try_join!`, `task_local!` and `pin!` against
//! tokio's, each over its own runtime's channels and cancellation token.
//!
//! `select ready` and `join ready` are the macros alone, over futures that
//! are ready when first polled and that the compiler cannot see into.
//! `select recv` takes a message that is there from a channel, with a
//! token's cancellation as the branch after it. The two round trips run
//! that select in an echo task, which has to wait for each message:
//! `select round trip` makes the token's wait anew every time round, and
//! `select kept round trip` pins it outside the loop and selects on a
//! reference, the wait first. `task local poll` polls a scope whose future
//! reads the value and is pending, with a value of 8 bytes and one of 128;
//! `task local read` reads a value inside a scope.
//!
//! `pin` makes a future of 4 KiB that does nothing, with a function the
//! compiler cannot see into, as it cannot into a library's that builds a
//! connection's, pins it with the `let` form of `pin!` and awaits it, in a
//! task. ruio's has the function write the future into the task's state;
//! tokio's has it written to the stack, and moves it.

use std::future::{Future, poll_fn};
use std::hint::black_box;
use std::io;
use std::mem::MaybeUninit;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

use futures_util::FutureExt;

use super::sync::measure;
use super::{Micro, rate};

mod on_ruio {
    pub(super) use ruio::sync::{CancellationToken, mpsc};
    pub(super) use ruio::{join, pin, select, spawn, task_local, try_join};

    pub(super) fn runtime() -> std::io::Result<ruio::Runtime> {
        ruio::Runtime::new()
    }
}

mod on_tokio {
    pub(super) use tokio::sync::mpsc;
    pub(super) use tokio::{join, pin, select, spawn, task_local, try_join};
    pub(super) use tokio_util::sync::CancellationToken;

    pub(super) fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    }
}

/// The two timed loops differ only in which runtime supplies the macros and
/// what they wait on.
macro_rules! pair {
    ($name:literal, |$rt:ident, $load:ident| $body:block) => {
        Micro {
            name: $name,
            ruio: |$load| {
                use on_ruio as $rt;
                $body
            },
            tokio: Some(|$load| {
                use on_tokio as $rt;
                $body
            }),
        }
    };
}

/// Ready with its value, by a poll the compiler does not inline.
struct Opaque<T>(Option<T>);

fn opaque<T>(value: T) -> Opaque<T> {
    Opaque(Some(value))
}

impl<T: Unpin> Future for Opaque<T> {
    type Output = T;

    #[inline(never)]
    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<T> {
        Poll::Ready(black_box(self.0.take()).expect("polled once"))
    }
}

/// Never ready, by a poll the compiler does not inline.
struct Never;

impl Future for Never {
    type Output = u64;

    #[inline(never)]
    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<u64> {
        black_box(Poll::Pending)
    }
}

pub(super) const SELECT_READY: Micro = pair!("select ready", |rt, load| {
    measure(load, async || {
        black_box(rt::select! {
            value = opaque(1_u64) => value,
            value = Never => value,
        });
    })
});

pub(super) const SELECT_RECV: Micro = pair!("select recv", |rt, load| {
    let (sender, mut receiver) = rt::mpsc::unbounded_channel::<u64>();
    let shutdown = rt::CancellationToken::new();
    measure(load, async || {
        sender.send(1).expect("the receiver is held");
        rt::select! {
            message = receiver.recv() => {
                black_box(message.expect("the sender is held"));
            }
            () = shutdown.cancelled() => unreachable!("nothing cancels the token"),
        }
    })
});

pub(super) const SELECT_ROUND_TRIP: Micro = pair!("select round trip", |rt, load| {
    let measure = load.measure;
    rt::runtime()?.block_on(async move {
        let (to_echo, mut echo_rx) = rt::mpsc::unbounded_channel::<u32>();
        let (to_main, mut main_rx) = rt::mpsc::unbounded_channel::<u32>();
        let shutdown = rt::CancellationToken::new();
        let stop = shutdown.clone();
        let echo = rt::spawn(async move {
            loop {
                rt::select! {
                    message = echo_rx.recv() => {
                        let Some(value) = message else { break };
                        if to_main.send(value).is_err() {
                            break;
                        }
                    }
                    () = stop.cancelled() => break,
                }
            }
        });
        let rate = rate(measure, async || {
            to_echo.send(1).expect("the echo task runs");
            main_rx.recv().await.expect("the echo task answers");
        })
        .await;
        shutdown.cancel();
        echo.await.map_err(io::Error::other)?;
        Ok(rate)
    })
});

pub(super) const SELECT_KEPT_ROUND_TRIP: Micro = pair!("select kept round trip", |rt, load| {
    let measure = load.measure;
    rt::runtime()?.block_on(async move {
        let (to_echo, mut echo_rx) = rt::mpsc::unbounded_channel::<u32>();
        let (to_main, mut main_rx) = rt::mpsc::unbounded_channel::<u32>();
        let shutdown = rt::CancellationToken::new();
        let stop = shutdown.clone();
        let echo = rt::spawn(async move {
            let mut cancelled = pin!(stop.cancelled());
            loop {
                rt::select! {
                    () = &mut cancelled => break,
                    message = echo_rx.recv() => {
                        let Some(value) = message else { break };
                        if to_main.send(value).is_err() {
                            break;
                        }
                    }
                }
            }
        });
        let rate = rate(measure, async || {
            to_echo.send(1).expect("the echo task runs");
            main_rx.recv().await.expect("the echo task answers");
        })
        .await;
        shutdown.cancel();
        echo.await.map_err(io::Error::other)?;
        Ok(rate)
    })
});

pub(super) const JOIN_READY: Micro = pair!("join ready", |rt, load| {
    measure(load, async || {
        black_box(rt::join!(opaque(1_u64), opaque(2_u64), opaque(3_u64)));
    })
});

pub(super) const TRY_JOIN_READY: Micro = pair!("try join ready", |rt, load| {
    measure(load, async || {
        let joined: Result<(u64, u64, u64), ()> =
            rt::try_join!(opaque(Ok(1_u64)), opaque(Ok(2_u64)), opaque(Ok(3_u64)));
        black_box(joined).expect("no future fails");
    })
});

/// One poll of `scope`, which stays pending.
async fn poll_once(mut scope: Pin<&mut impl Future>) {
    poll_fn(|cx| {
        assert!(scope.as_mut().poll(cx).is_pending(), "the scope finished");
        Poll::Ready(())
    })
    .await;
}

pub(super) const TASK_LOCAL_POLL: Micro = pair!("task local poll", |rt, load| {
    rt::task_local! {
        static VALUE: u64;
    }
    let mut scope = pin!(VALUE.scope(
        7,
        poll_fn(|_| {
            black_box(VALUE.with(|value| *value));
            Poll::<()>::Pending
        })
    ));
    measure(load, async || poll_once(scope.as_mut()).await)
});

pub(super) const TASK_LOCAL_POLL_128: Micro = pair!("task local poll 128", |rt, load| {
    rt::task_local! {
        static VALUE: [u64; 16];
    }
    let mut scope = pin!(VALUE.scope(
        [7; 16],
        poll_fn(|_| {
            black_box(VALUE.with(|value| value[15]));
            Poll::<()>::Pending
        })
    ));
    measure(load, async || poll_once(scope.as_mut()).await)
});

pub(super) const TASK_LOCAL_READ: Micro = pair!("task local read", |rt, load| {
    rt::task_local! {
        static VALUE: u64;
    }
    VALUE
        .scope(
            7,
            rate(load.measure, async || {
                black_box(VALUE.with(|value| *value));
            }),
        )
        .now_or_never()
        .ok_or_else(|| io::Error::other("a benchmark step did not finish on its driving poll"))
});

/// How big the future that `pin` pins is: a page, as the buffer of a task
/// that reads into one of its own is.
const PINNED: usize = 4096;

/// A future of [`PINNED`] bytes, unwritten as a task's buffer is before
/// its first poll, that is ready at once.
struct Idle([MaybeUninit<u8>; PINNED]);

impl Idle {
    /// The function that makes one, as the compiler sees a library's that
    /// it has not inlined: a call, which returns the future whole.
    fn constructor() -> fn() -> Self {
        black_box(|| Self([MaybeUninit::uninit(); PINNED]))
    }
}

impl Future for Idle {
    type Output = ();

    /// Ready at once, having read the future as far as the compiler can
    /// tell, as a poll reads its own.
    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        black_box(&self.0);
        Poll::Ready(())
    }
}

/// The timed loop is a task's, and not `measure`'s, so that the pinned
/// future is in a task's state, as it is in a server's.
pub(super) const PIN: Micro = pair!("pin", |rt, load| {
    let measure = load.measure;
    let make = Idle::constructor();
    rt::runtime()?.block_on(async move {
        let pinning = rt::spawn(rate(measure, async move || {
            rt::pin! {
                let idle = make();
            }
            idle.await;
        }));
        pinning.await.map_err(io::Error::other)
    })
});
