//! `select!`: the first of several futures to finish.

use std::cell::Cell;
use std::future::{Future, pending, poll_fn, ready};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use ruio_executor::sync::mpsc::unbounded_channel;
use ruio_executor::sync::{CancellationToken, oneshot};
use ruio_executor::time::timeout;
use ruio_executor::{Runtime, select, spawn, yield_now};

/// Long enough for any of these to finish; a lost wake runs it out.
const PATIENCE: Duration = Duration::from_secs(20);

/// Runs `future` on a runtime of its own, failing if it takes longer than
/// [`PATIENCE`], as it does if a wake is lost.
fn run<F: Future>(future: F) -> F::Output {
    Runtime::new()
        .unwrap()
        .block_on(timeout(PATIENCE, future))
        .expect("finished in time, with no wake lost")
}

/// Ready with its value, counting its polls.
struct Counted<'a>(&'a Cell<u32>, u32);

impl Future for Counted<'_> {
    type Output = u32;

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<u32> {
        self.0.set(self.0.get() + 1);
        Poll::Ready(self.1)
    }
}

/// Sets its flag when dropped.
struct DropFlag(Rc<Cell<bool>>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

#[test]
fn the_first_ready_future_wins_and_later_ones_are_not_polled() {
    run(async {
        let (first, second) = (Cell::new(0), Cell::new(0));
        let won = select! {
            value = Counted(&first, 1) => value,
            value = Counted(&second, 2) => value,
        };
        assert_eq!((won, first.get(), second.get()), (1, 1, 0));
    });
}

#[test]
fn a_later_future_wins_while_the_first_waits() {
    run(async {
        let (sender, receiver) = oneshot::channel::<u32>();
        let task = spawn(async move {
            yield_now().await;
            sender.send(7).unwrap();
        });
        let won = select! {
            () = pending() => 0,
            value = receiver => value.unwrap(),
        };
        assert_eq!(won, 7);
        task.await.unwrap();
    });
}

#[test]
fn the_losers_are_dropped_before_the_handler_runs() {
    run(async {
        let dropped = Rc::new(Cell::new(false));
        let flag = DropFlag(Rc::clone(&dropped));
        let mut log = Vec::new();
        select! {
            () = ready(()) => {
                // The handler has what the other future borrowed.
                log.push(dropped.get());
            }
            () = async { let _held = (&mut log, flag); pending().await } => {}
        }
        assert_eq!(log, [true]);
    });
}

#[test]
fn handlers_are_code_of_the_enclosing_function() {
    async fn first_error() -> Result<u32, &'static str> {
        let mut seen = 0;
        loop {
            seen += 1;
            select! {
                biased;
                value = ready(seen) => {
                    if value < 3 {
                        continue;
                    }
                    break;
                }
                () = pending() => unreachable!(),
            }
        }
        let value = select! {
            result = ready(Err::<u32, _>("failed")) => result?,
        };
        Ok(value + seen)
    }
    run(async { assert_eq!(first_error().await, Err("failed")) });
}

#[test]
fn a_future_keeps_the_temporaries_of_its_expression() {
    async fn length(text: &str) -> usize {
        yield_now().await;
        text.len()
    }
    run(async {
        let won = select! {
            length = length(&String::from("four")) => length,
        };
        assert_eq!(won, 4);
    });
}

#[test]
fn a_false_guard_leaves_its_future_unmade() {
    run(async {
        let made = Cell::new(false);
        let mut absent: Option<u32> = None;
        let won = select! {
            value = { made.set(true); ready(absent.take().unwrap()) }, if absent.is_some() => value,
            value = ready(2) => value,
        };
        assert_eq!((won, made.get()), (2, false));
    });
}

#[test]
fn guards_are_evaluated_before_any_future_borrows() {
    run(async {
        let (sender, mut receiver) = unbounded_channel::<u32>();
        sender.send(5).unwrap();
        let won = select! {
            message = receiver.recv() => message,
            () = pending(), if receiver.is_empty() => None,
        };
        assert_eq!(won, Some(5));
    });
}

#[test]
fn else_runs_when_every_guard_is_false() {
    run(async {
        for on in [false, true] {
            let won = select! {
                value = ready(1), if on => value,
                value = ready(2), if on => value,
                else => 0,
            };
            assert_eq!(won, u32::from(on));
        }
    });
}

#[test]
fn a_reference_to_a_pinned_future_keeps_its_wait_between_selects() {
    run(async {
        let (sender, mut receiver) = unbounded_channel::<u32>();
        let shutdown = CancellationToken::new();
        let stop = shutdown.clone();
        let task = spawn(async move {
            for value in 0..3 {
                sender.send(value).unwrap();
                yield_now().await;
            }
            stop.cancel();
            sender
        });
        let mut cancelled = pin!(shutdown.cancelled());
        let mut sum = 0;
        loop {
            select! {
                () = &mut cancelled => break,
                message = receiver.recv() => sum += message.unwrap(),
            }
        }
        assert_eq!(sum, 3);
        drop(task.await.unwrap());
    });
}

/// How many messages a loop over two channels takes: enough for several
/// budgets and several turns of the pass, fewer where Miri interprets them.
const ROUNDS: u32 = if cfg!(miri) { 300 } else { 1_000 };

/// Counts how often the second of two channels wins a select over both, in
/// a loop that takes [`ROUNDS`] messages; the first never runs dry.
async fn share_of_the_second(biased: bool, wait_in_handler: bool) -> u32 {
    let (busy, mut first) = unbounded_channel::<u32>();
    let (other, mut second) = unbounded_channel::<u32>();
    for value in 0..ROUNDS {
        busy.send(value).unwrap();
        other.send(value).unwrap();
    }
    let mut from_second = 0;
    for _ in 0..ROUNDS {
        let second_won = if biased {
            select! {
                biased;
                message = first.recv() => { message.unwrap(); false }
                message = second.recv() => { message.unwrap(); true }
            }
        } else {
            select! {
                message = first.recv() => { message.unwrap(); false }
                message = second.recv() => { message.unwrap(); true }
            }
        };
        from_second += u32::from(second_won);
        if wait_in_handler {
            yield_now().await;
        }
    }
    from_second
}

/// The second channel's share when it is given its turns and no more.
fn is_a_turn_now_and_then(taken: u32) -> bool {
    (ROUNDS / 150..=ROUNDS / 8).contains(&taken)
}

#[test]
fn a_spent_budget_gives_a_later_future_its_turn() {
    run(async {
        // The messages take several budgets: each ends the first channel's
        // run, and the second is asked first after it.
        let taken = share_of_the_second(false, false).await;
        assert!(
            is_a_turn_now_and_then(taken),
            "the second won {taken} times"
        );
    });
}

#[test]
fn a_pass_in_sixty_four_gives_a_later_future_its_turn() {
    run(async {
        // The handler waits, so the budget never runs out; the passes go by.
        let taken = share_of_the_second(false, true).await;
        assert!(
            is_a_turn_now_and_then(taken),
            "the second won {taken} times"
        );
    });
}

#[test]
fn a_biased_select_keeps_its_order() {
    run(async {
        assert_eq!(share_of_the_second(true, false).await, 0);
        assert_eq!(share_of_the_second(true, true).await, 0);
    });
}

#[test]
fn every_later_future_gets_a_turn() {
    run(async {
        let (busy, mut first) = unbounded_channel::<u32>();
        let (other, mut second) = unbounded_channel::<u32>();
        let (last, mut third) = unbounded_channel::<u32>();
        for value in 0..2 * ROUNDS {
            busy.send(value).unwrap();
            other.send(value).unwrap();
            last.send(value).unwrap();
        }
        let mut wins = [0u32; 3];
        for _ in 0..2 * ROUNDS {
            let winner = select! {
                message = first.recv() => { message.unwrap(); 0 }
                message = second.recv() => { message.unwrap(); 1 }
                message = third.recv() => { message.unwrap(); 2 }
            };
            wins[winner] += 1;
        }
        assert!(wins[1] > 0 && wins[2] > 0, "the futures won {wins:?} times");
        assert!(
            wins[0] > wins[1] + wins[2],
            "the futures won {wins:?} times"
        );
    });
}

#[test]
fn a_select_outside_a_runtime_polls_in_order() {
    let mut select = pin!(async {
        select! {
            () = pending() => 0,
            value = ready(1) => value,
        }
    });
    let mut cx = Context::from_waker(std::task::Waker::noop());
    assert_eq!(select.as_mut().poll(&mut cx), Poll::Ready(1));
    let polls = Cell::new(0);
    let mut waits = pin!(poll_fn(|_| {
        polls.set(polls.get() + 1);
        Poll::<()>::Pending
    }));
    let mut select = pin!(async {
        select! {
            () = &mut waits => 0,
            () = pending() => 1,
        }
    });
    for _ in 0..200 {
        assert!(select.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(polls.get(), 200);
}
