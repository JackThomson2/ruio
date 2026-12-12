//! `poll!` through the runtime's public API.

use std::future::poll_fn;
use std::task::Poll;

#[ruio::test]
async fn polls_once_with_the_current_tasks_waker() {
    let waker = poll_fn(|cx| Poll::Ready(cx.waker().clone())).await;
    let mut polls = 0;
    let mut work = poll_fn(|cx| {
        assert!(cx.waker().will_wake(&waker));
        polls += 1;
        if polls == 1 {
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(polls)
        }
    });

    assert_eq!(ruio::poll!(&mut work), Poll::Pending);
    assert_eq!(ruio::poll!(work,), Poll::Ready(2));
}
