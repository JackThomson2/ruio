//! Models of the remote clock: a sleep armed from another thread against
//! the owner's turns and against its shutdown. Loom has no time, so each
//! sleeps for an hour: what is checked is that every arm reaches the owner's
//! wheel, or is answered with the runtime's closing, and none is left
//! waiting for a turn that will not come.

use std::future::poll_fn;
use std::io;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use loom::future::block_on;
use loom::sync::{Arc, Mutex};
use loom::thread;

use super::State;
use crate::Runtime;
use crate::loom_support::{check, check_within, run_beside};

const FAR: Duration = Duration::from_secs(3600);

/// A sleep that arms on its first poll, which is all these models need.
fn arm(handle: &crate::Handle) -> super::RemoteSleep {
    let mut sleep = handle.sleep(FAR);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(std::pin::Pin::new(&mut sleep).poll(&mut cx).is_pending());
    sleep
}

/// Runs one more turn of the runtime, for the owner to take what the turn
/// it was in the middle of may have left.
fn turn(rt: &Runtime) {
    let mut yielded = false;
    rt.block_on(poll_fn(|cx| {
        if std::mem::replace(&mut yielded, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }));
}

/// Two threads arm sleeps while the owner turns. Once both are done and
/// the owner has turned again, both are on its wheel and nothing waits in
/// the inbox: a batch posted as the owner cleared its flag, or as it took
/// the inbox, is not lost.
#[test]
fn arms_posted_during_a_turn_reach_the_wheel() {
    check_within(2, || {
        let rt = Runtime::new().unwrap();
        let handle = rt.handle();
        let sleeps = Arc::new(Mutex::new(Vec::new()));
        let armed = (handle.clone(), sleeps.clone());
        run_beside(&rt, move || {
            let (handle, sleeps) = armed;
            let other = {
                let handle = handle.clone();
                thread::spawn(move || arm(&handle))
            };
            let mine = arm(&handle);
            sleeps.lock().unwrap().extend([mine, other.join().unwrap()]);
        });
        turn(&rt);
        let clock = handle.shared.timer_clock();
        let state = clock.lock();
        let State::Open(inbox) = &*state else {
            panic!("the runtime is open");
        };
        assert!(inbox.changed.is_empty(), "a posted change was not taken");
        assert!(
            inbox.slots.iter().all(|slot| slot.key.is_some()),
            "an armed sleep is not on the wheel"
        );
        drop(state);
        drop(sleeps);
    });
}

/// A sleep armed from another thread as the runtime shuts down is answered
/// with the runtime's closing, whether it reached the clock before the
/// shutdown, which wakes it, or after, which refuses it.
#[test]
fn an_arm_racing_shutdown_is_closed() {
    check(|| {
        let rt = Runtime::new().unwrap();
        let handle = rt.handle();
        let sleeper = thread::spawn(move || {
            let error = block_on(handle.sleep(FAR)).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        });
        drop(rt);
        sleeper.join().unwrap();
    });
}
