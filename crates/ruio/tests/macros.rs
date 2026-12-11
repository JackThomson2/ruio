//! `#[ruio::test]`, and through it the expansion `#[ruio::main]` shares;
//! and `pin!`.

use std::future::{Future, poll_fn};
use std::io;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

#[ruio::test]
async fn a_test_runs_on_a_runtime() {
    let task = ruio::spawn(async {
        ruio::time::sleep(Duration::from_millis(1)).await;
        3
    });
    assert_eq!(task.await.unwrap(), 3);
}

#[ruio::test]
async fn a_test_can_return_a_result() -> io::Result<()> {
    ruio::yield_now().await;
    Ok(())
}

#[ruio::test]
#[should_panic(expected = "from the test body")]
async fn other_attributes_still_apply() {
    ruio::yield_now().await;
    panic!("from the test body");
}

/// `#[ruio::main]` works on any function, and keeps its other qualifiers,
/// its arguments and its return type.
///
/// # Safety
///
/// None needed; `unsafe` is here to check that the qualifier survives.
#[ruio::main]
async unsafe fn doubled(n: u32) -> u32 {
    ruio::yield_now().await;
    n * 2
}

#[test]
fn main_keeps_qualifiers_arguments_and_the_output() {
    // SAFETY: `doubled` has no safety requirements.
    assert_eq!(unsafe { doubled(21) }, 42);
}

/// With `cores`, every core runs the body.
#[ruio::test(cores = "all")]
async fn a_test_runs_on_every_core() {
    let core = ruio::core().expect("the test runs on a core");
    assert_eq!(ruio::core_count(), ruio::Cores::all().unwrap().count());
    let next = (core.index() + 1) % ruio::core_count();
    let there = ruio::spawn_on(next, async { ruio::core().unwrap().index() });
    assert_eq!(there.await.unwrap(), next);
}

#[ruio::test(cores = 1)]
async fn a_test_on_cores_can_return_a_result() -> io::Result<()> {
    assert_eq!(ruio::core_count(), 1);
    ruio::yield_now().await;
    Ok(())
}

/// Every core runs the body, which copies the argument, and the output is
/// the first core's error, in core order.
#[ruio::main(cores = "all")]
async fn fails_from(first: usize) -> Result<(), usize> {
    let index = ruio::core().unwrap().index();
    if index >= first { Err(index) } else { Ok(()) }
}

#[test]
fn main_on_cores_returns_the_first_error() {
    let count = ruio::Cores::all().unwrap().count();
    assert_eq!(fails_from(0), Err(0));
    assert_eq!(fails_from(count - 1), Err(count - 1));
    assert_eq!(fails_from(count), Ok(()));
}

#[ruio::test]
async fn early_returns_leave_the_body() {
    if ruio::spawn(async {}).await.is_ok() {
        return;
    }
    unreachable!();
}

/// `value`, a turn of the scheduler later.
async fn after_a_yield(value: u32) -> u32 {
    ruio::yield_now().await;
    value
}

/// Each name `pin!` declares, in either form, is a pinned reference: a poll
/// through `&mut` leaves the future there for the next to go on from.
#[ruio::test]
async fn pin_declares_pinned_references() {
    async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
        poll_fn(|cx| Poll::Ready(Pin::new(&mut *future).poll(cx))).await
    }

    ruio::pin! {
        let first = after_a_yield(1);
        let second = after_a_yield(2);
    }
    let third = after_a_yield(3);
    let fourth = after_a_yield(4);
    ruio::pin!(third, fourth,);

    assert!(poll_once(&mut first).await.is_pending());
    assert!(poll_once(&mut third).await.is_pending());
    assert_eq!(first.await, 1);
    assert_eq!(second.await, 2);
    assert_eq!(third.await, 3);
    assert_eq!(fourth.await, 4);
}

/// The value of a `pin!` is an initializer like any other, which may leave
/// a loop of the caller's.
#[ruio::test]
async fn a_pinned_value_may_leave_a_loop() {
    let mut total = 0;
    for value in [Some(1), None, Some(3)] {
        ruio::pin! {
            let future = match value {
                Some(value) => after_a_yield(value),
                None => continue,
            };
        }
        total += future.await;
    }
    assert_eq!(total, 4);
}
