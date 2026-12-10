//! Models of the remote task's state word: the handle registering,
//! replacing and dropping its waker, aborting and detaching, each against the
//! task's thread finishing the task. They run a real runtime on the model's
//! first thread, whose park is Loom's, with the handle on a second.

use std::future::{self, poll_fn};
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use loom::future::block_on;
use loom::sync::Arc;

use crate::Runtime;
use crate::loom_support::{check, run_beside};

#[test]
fn a_replaced_join_waker_is_woken_by_completion() {
    check(|| {
        let rt = Runtime::new().unwrap();
        let join = rt.handle().spawn(async { 7 });
        run_beside(&rt, move || {
            let mut join = join;
            // The first poll registers a waker that block_on's then
            // replaces; a task that finishes in between must wake the
            // second, or the model deadlocks.
            match Pin::new(&mut join).poll(&mut Context::from_waker(Waker::noop())) {
                Poll::Ready(output) => assert_eq!(output.unwrap(), 7),
                Poll::Pending => assert_eq!(block_on(join).unwrap(), 7),
            }
        });
    });
}

/// Drops the handle, after registering a waker if `registered`, as the task
/// finishes. Exactly one of them drops the output.
fn drop_races_completion(registered: bool) {
    check(move || {
        let rt = Runtime::new().unwrap();
        let witness = Arc::new(());
        let output = witness.clone();
        let join = rt.handle().spawn(async move { output });
        run_beside(&rt, move || {
            let mut join = join;
            if registered {
                let _ = Pin::new(&mut join).poll(&mut Context::from_waker(Waker::noop()));
            }
            drop(join);
        });
        drop(rt);
        assert_eq!(Arc::strong_count(&witness), 1, "the output is dropped once");
    });
}

#[test]
fn dropping_the_handle_races_completion() {
    drop_races_completion(false);
}

#[test]
fn dropping_a_registered_handle_races_completion() {
    drop_races_completion(true);
}

/// Aborts the task from the handle's thread as the runtime runs it. A task
/// that never finishes on its own can only end by the abort; one that yields
/// once may finish first.
fn abort_races_run(forever: bool) {
    check(move || {
        let rt = Runtime::new().unwrap();
        let witness = Arc::new(());
        let held = witness.clone();
        let join = rt.handle().spawn(async move {
            let _held = held;
            if forever {
                future::pending::<()>().await;
            } else {
                let mut yielded = false;
                poll_fn(|cx| {
                    if yielded {
                        return Poll::Ready(());
                    }
                    yielded = true;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                })
                .await;
            }
            7
        });
        run_beside(&rt, move || {
            join.abort();
            match block_on(join) {
                Ok(value) => assert!(!forever && value == 7),
                Err(error) => assert!(error.is_cancelled()),
            }
        });
        drop(rt);
        assert_eq!(Arc::strong_count(&witness), 1, "the future is dropped once");
    });
}

#[test]
fn an_abort_ends_a_task_that_never_finishes() {
    abort_races_run(true);
}

#[test]
fn an_abort_races_a_task_that_finishes() {
    abort_races_run(false);
}
