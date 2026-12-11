//! `join!` and `try_join!`: several futures on one task.

use std::cell::Cell;
use std::future::{Future, pending, ready};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use ruio_executor::sync::mpsc::unbounded_channel;
use ruio_executor::sync::oneshot;
use ruio_executor::time::timeout;
use ruio_executor::{Runtime, join, spawn, try_join, yield_now};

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

/// Counts its drops.
struct Counted(Rc<Cell<u32>>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

/// Ready with `value` at its `polls`th poll, waking itself until then;
/// holds a drop counter while it runs and gives one with its value.
struct After {
    polls: u32,
    value: u32,
    held: Option<Counted>,
    given: Rc<Cell<u32>>,
}

impl After {
    fn new(polls: u32, value: u32, held: &Rc<Cell<u32>>, given: &Rc<Cell<u32>>) -> Self {
        Self {
            polls,
            value,
            held: Some(Counted(Rc::clone(held))),
            given: Rc::clone(given),
        }
    }
}

impl Future for After {
    type Output = (u32, Counted);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        assert!(self.held.is_some(), "polled after it finished");
        self.polls -= 1;
        if self.polls > 0 {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.held = None;
        Poll::Ready((self.value, Counted(Rc::clone(&self.given))))
    }
}

#[test]
fn outputs_come_in_the_order_written() {
    run(async {
        let (first, second, third) = join!(
            async {
                yield_now().await;
                1
            },
            ready("two"),
            async { 3.0 },
        );
        assert_eq!((first, second, third), (1, "two", 3.0));
        let (only,) = join!(ready(1));
        assert_eq!(only, 1);
        let () = join!();
    });
}

#[test]
fn the_futures_run_at_once() {
    run(async {
        let (ask, question) = oneshot::channel::<u32>();
        let (answer, reply) = oneshot::channel::<u32>();
        let (asked, replied) = join!(
            async {
                ask.send(20).unwrap();
                reply.await.unwrap()
            },
            async {
                let question = question.await.unwrap();
                answer.send(question + 1).unwrap();
                question
            },
        );
        assert_eq!((asked, replied), (21, 20));
    });
}

#[test]
fn a_future_keeps_the_temporaries_of_its_expression() {
    async fn length(text: &str) -> usize {
        yield_now().await;
        text.len()
    }
    run(async {
        let (four, five) = join!(
            length(&String::from("four")),
            length(&String::from("fiveo"))
        );
        assert_eq!((four, five), (4, 5));
    });
}

#[test]
fn every_future_and_value_is_dropped_once() {
    run(async {
        let (held, given) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(0)));
        // Finishing at different polls, in every order, so that values are
        // kept in slots and taken from them.
        for polls in [[1, 1, 1], [1, 2, 3], [3, 2, 1], [2, 1, 2], [1, 3, 1]] {
            held.set(0);
            given.set(0);
            let values = join!(
                After::new(polls[0], 10, &held, &given),
                After::new(polls[1], 20, &held, &given),
                After::new(polls[2], 30, &held, &given),
            );
            assert_eq!((values.0.0, values.1.0, values.2.0), (10, 20, 30));
            assert_eq!(
                (held.get(), given.get()),
                (3, 0),
                "finishing at polls {polls:?}"
            );
            drop(values);
            assert_eq!(given.get(), 3);
        }
    });
}

#[test]
fn a_join_dropped_unfinished_drops_what_it_holds() {
    let (held, given) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(0)));
    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut join = pin!(async {
            join!(
                After::new(1, 1, &held, &given),
                After::new(2, 2, &held, &given),
                After::new(9, 3, &held, &given),
            )
        });
        assert!(join.as_mut().poll(&mut cx).is_pending());
        assert!(join.as_mut().poll(&mut cx).is_pending());
        // Two futures have finished and left their values in the join.
        assert_eq!((held.get(), given.get()), (2, 0));
    }
    assert_eq!((held.get(), given.get()), (3, 2));
}

#[test]
fn try_join_gives_the_values_or_the_first_error() {
    run(async {
        let all: Result<(u32, &str), String> = try_join!(ready(Ok(1)), async {
            yield_now().await;
            Ok("two")
        });
        assert_eq!(all, Ok((1, "two")));
        let none: Result<(), String> = try_join!();
        assert_eq!(none, Ok(()));

        let (held, given) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(0)));
        let failed: Result<((u32, Counted), u32, ()), &str> = try_join!(
            async { Ok(After::new(1, 1, &held, &given).await) },
            async {
                yield_now().await;
                Err("failed")
            },
            async {
                let _held = Counted(Rc::clone(&held));
                pending().await
            },
        );
        assert_eq!(failed.err(), Some("failed"));
        // The value the first gave and the future still running are gone.
        assert_eq!((held.get(), given.get()), (2, 1));
    });
}

#[test]
fn a_spent_budget_puts_its_spender_last() {
    run(async {
        let (busy, mut work) = unbounded_channel::<u32>();
        let (other, mut rest) = unbounded_channel::<u32>();
        for value in 0..2_000 {
            busy.send(value).unwrap();
        }
        other.send(1).unwrap();
        drop((busy, other));
        // The first future takes a budget of messages a poll. Asked first
        // every time, it would leave the second none until it had finished.
        let left = Cell::new(2_000);
        let (drained, left_at_first) = join!(
            async {
                let mut drained = 0;
                while work.recv().await.is_some() {
                    drained += 1;
                    left.set(left.get() - 1);
                }
                drained
            },
            async {
                rest.recv().await.unwrap();
                left.get()
            },
        );
        assert_eq!(drained, 2_000);
        assert!(left_at_first > 1_500, "{left_at_first} messages were left");
    });
}

#[test]
fn joined_tasks_run_on_their_own() {
    run(async {
        let (one, two) = join!(spawn(async { 1 }), spawn(async { 2 }));
        assert_eq!((one.unwrap(), two.unwrap()), (1, 2));
    });
}
