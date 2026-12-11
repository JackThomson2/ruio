//! Task-local values.

use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use ruio_executor::task_local::AccessError;
use ruio_executor::time::timeout;
use ruio_executor::{Runtime, join, spawn, task_local, yield_now};

task_local! {
    static NUMBER: u32;
    static NAME: String;
    static LARGE: [u64; 64]
}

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

#[test]
fn a_scope_has_its_value_and_nothing_outside_it_does() {
    assert!(NUMBER.try_with(|_| ()).is_err());
    run(async {
        let seen = NUMBER
            .scope(7, async {
                let before = NUMBER.get();
                yield_now().await;
                before + NUMBER.with(|number| *number)
            })
            .await;
        assert_eq!(seen, 14);
        assert_eq!(
            NUMBER.try_with(|number| *number),
            Err::<u32, AccessError>(NUMBER.try_with(|_| ()).unwrap_err())
        );
    });
    assert_eq!(NUMBER.sync_scope(3, || NUMBER.get()), 3);
    assert!(NUMBER.try_with(|_| ()).is_err());
}

#[test]
fn tasks_and_joined_futures_each_find_their_own_value() {
    async fn name_after_a_turn() -> String {
        yield_now().await;
        NAME.get()
    }
    run(async {
        let tasks: Vec<_> = ["one", "two", "three"]
            .into_iter()
            .map(|name| spawn(NAME.scope(name.to_owned(), name_after_a_turn())))
            .collect();
        for (task, name) in tasks.into_iter().zip(["one", "two", "three"]) {
            assert_eq!(task.await.unwrap(), name);
        }
        let (left, right) = join!(
            NAME.scope("left".to_owned(), name_after_a_turn()),
            NAME.scope("right".to_owned(), name_after_a_turn()),
        );
        assert_eq!((left.as_str(), right.as_str()), ("left", "right"));
    });
}

#[test]
fn an_inner_scope_hides_the_outer_value_while_it_runs() {
    run(async {
        NUMBER
            .scope(1, async {
                let inner = NUMBER.scope(2, async {
                    yield_now().await;
                    NUMBER.get()
                });
                assert_eq!(inner.await, 2);
                assert_eq!(NUMBER.get(), 1);
                assert_eq!(NUMBER.sync_scope(3, || NUMBER.get()), 3);
                assert_eq!(NUMBER.get(), 1);
            })
            .await;
    });
}

#[test]
fn a_value_stays_where_its_scope_keeps_it() {
    run(async {
        let scope = LARGE.scope([9; 64], async {
            let first = LARGE.with(std::ptr::from_ref);
            yield_now().await;
            // The same value, not a copy moved in for the poll.
            assert_eq!(LARGE.with(std::ptr::from_ref), first);
            LARGE.with(|large| large[63])
        });
        assert_eq!(scope.await, 9);
    });
}

/// Reads [`NAME`] as it is dropped.
struct ReadsOnDrop(Rc<Cell<Option<String>>>);

impl Drop for ReadsOnDrop {
    fn drop(&mut self) {
        self.0.set(NAME.try_with(Clone::clone).ok());
    }
}

#[test]
fn a_future_dropped_unfinished_still_finds_the_value() {
    let read = Rc::new(Cell::new(None));
    let reader = ReadsOnDrop(Rc::clone(&read));
    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut scope = pin!(NAME.scope("kept".to_owned(), async move {
            let _reader = reader;
            poll_fn(|_| Poll::<()>::Pending).await;
        }));
        assert!(scope.as_mut().poll(&mut cx).is_pending());
        assert!(NAME.try_with(|_| ()).is_err());
    }
    assert_eq!(read.take().as_deref(), Some("kept"));
    assert!(NAME.try_with(|_| ()).is_err());
}

#[test]
fn a_poll_that_panics_takes_the_value_away_again() {
    let mut cx = Context::from_waker(Waker::noop());
    NUMBER.sync_scope(1, || {
        let mut scope = pin!(NUMBER.scope(2, async { panic!("the future panicked") }));
        let polled = catch_unwind(AssertUnwindSafe(|| scope.as_mut().poll(&mut cx)));
        assert!(polled.is_err());
        assert_eq!(NUMBER.get(), 1);
    });
    assert!(NUMBER.try_with(|_| ()).is_err());
}

#[test]
#[should_panic(expected = "outside a scope of its key")]
fn reading_outside_a_scope_panics() {
    NUMBER.get();
}

#[test]
fn a_scope_is_as_send_as_its_parts() {
    fn assert_send<T: Send>(_: &T) {}
    assert_send(&NAME.scope(String::new(), async {}));
}
