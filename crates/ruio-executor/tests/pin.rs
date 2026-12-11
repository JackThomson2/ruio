//! `pin!`: values pinned in the place they are made in.

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::Poll;

use ruio_executor::{Runtime, pin, yield_now};

/// `value`, a turn of the scheduler later.
async fn after_a_yield(value: u32) -> u32 {
    yield_now().await;
    value
}

/// Each name `pin!` declares, in either form, is a pinned reference: a poll
/// through `&mut` leaves the future there for the next to go on from.
#[test]
fn each_name_is_a_pinned_reference() {
    async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
        poll_fn(|cx| Poll::Ready(Pin::new(&mut *future).poll(cx))).await
    }

    Runtime::new().unwrap().block_on(async {
        pin! {
            let first = after_a_yield(1);
            let second = after_a_yield(2);
        }
        let third = after_a_yield(3);
        let fourth = after_a_yield(4);
        pin!(third, fourth,);

        assert!(poll_once(&mut first).await.is_pending());
        assert!(poll_once(&mut third).await.is_pending());
        assert_eq!(first.await, 1);
        assert_eq!(second.await, 2);
        assert_eq!(third.await, 3);
        assert_eq!(fourth.await, 4);
    });
}

/// The value of a `pin!` is an initializer like any other, which may leave
/// a loop of the caller's.
#[test]
fn a_value_may_leave_a_loop() {
    Runtime::new().unwrap().block_on(async {
        let mut total = 0;
        for value in [Some(1), None, Some(3)] {
            pin! {
                let future = match value {
                    Some(value) => after_a_yield(value),
                    None => continue,
                };
            }
            total += future.await;
        }
        assert_eq!(total, 4);
    });
}
