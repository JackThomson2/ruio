//! A paused clock: time that passes as a test has it pass.

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::thread;
use std::time::{Duration, Instant};

use ruio_executor::blocking::Pool;
use ruio_executor::sync::oneshot;
use ruio_executor::time::{self, MissedTickBehavior, interval, sleep, timeout};
use ruio_executor::{Runtime, spawn, yield_now};

const HOUR: Duration = Duration::from_secs(3600);

/// How late a timer may fire on a loaded machine before a test fails.
const SLACK: Duration = Duration::from_millis(250);

/// A runtime whose clock starts paused.
fn paused() -> Runtime {
    Runtime::builder().start_paused(true).build().unwrap()
}

/// A blocking pool whose thread goes as soon as it has nothing to do, so
/// that none outlives the tests.
fn pool() -> Pool {
    Pool::builder().keep_alive(Duration::ZERO).build()
}

/// Polls `future` once, with the waker of the task that awaits this.
async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

/// Timers fire in the order of their deadlines, each with the clock at its
/// own, and the hours take no time.
#[test]
fn a_paused_clock_moves_on_to_each_timer_in_turn() {
    let woken = Rc::new(RefCell::new(Vec::new()));
    paused().block_on(async {
        let start = time::now();
        for hours in [3, 1, 2] {
            let woken = woken.clone();
            drop(spawn(async move {
                sleep(HOUR * hours).await;
                woken.borrow_mut().push((hours, time::now() - start));
            }));
        }
        sleep(HOUR * 4).await;
        assert_eq!(time::now() - start, HOUR * 4);
    });
    assert_eq!(*woken.borrow(), [(1, HOUR), (2, HOUR * 2), (3, HOUR * 3)]);
}

/// While any task has something to do the clock stands: a timeout does not
/// run out on work that takes turns of the runtime, however many.
#[test]
fn no_time_passes_while_a_task_has_work() {
    paused().block_on(async {
        let start = time::now();
        let turns = spawn(async {
            for _ in 0..1000 {
                yield_now().await;
            }
        });
        let finished = timeout(Duration::from_nanos(1), turns).await;
        assert!(matches!(finished, Ok(Ok(()))));
        assert_eq!(time::now(), start);
    });
}

/// What the engine has ready ends a wait before the clock moves: here an
/// operation that was only queued when the runtime ran out of work.
#[cfg(ruio_uring)]
#[test]
fn a_completion_that_is_ready_comes_before_the_next_timer() {
    paused().block_on(async {
        let start = time::now();
        let nop = ruio_executor::driver().op(ruio_uring::ops::Nop);
        assert!(matches!(
            timeout(Duration::from_nanos(1), nop).await,
            Ok(Ok(()))
        ));
        assert_eq!(time::now(), start);
    });
}

#[test]
fn a_paused_clock_stands_while_the_systems_runs() {
    paused().block_on(async {
        let start = time::now();
        let mut nap = pin!(sleep(Duration::from_millis(1)));
        assert!(poll_once(nap.as_mut()).await.is_pending());
        thread::sleep(Duration::from_millis(20));
        yield_now().await;
        assert_eq!(time::now(), start);
        assert!(!nap.is_elapsed());
        assert!(poll_once(nap.as_mut()).await.is_pending());
    });
}

/// `advance` moves the clock by exactly what it is told, which ends the
/// sleeps due by then and none after, one armed while the clock ran among
/// them.
#[test]
fn advance_ends_the_sleeps_due_by_the_instant_it_moves_to() {
    Runtime::new().unwrap().block_on(async {
        let mut early = pin!(sleep(Duration::from_millis(5)));
        assert!(poll_once(early.as_mut()).await.is_pending());
        time::pause();
        let start = time::now();
        let mut late = pin!(sleep(Duration::from_millis(20)));
        assert!(poll_once(late.as_mut()).await.is_pending());

        time::advance(Duration::from_millis(5)).await;
        assert_eq!(time::now() - start, Duration::from_millis(5));
        assert!(early.is_elapsed());
        assert!(poll_once(early.as_mut()).await.is_ready());
        assert!(poll_once(late.as_mut()).await.is_pending());

        time::advance(Duration::from_nanos(14_999_999)).await;
        assert!(poll_once(late.as_mut()).await.is_pending());
        time::advance(Duration::from_nanos(1)).await;
        assert_eq!(time::now() - start, Duration::from_millis(20));
        assert!(poll_once(late.as_mut()).await.is_ready());
    });
}

#[test]
fn advance_lets_the_tasks_it_wakes_run_before_it_returns() {
    paused().block_on(async {
        let woken = Rc::new(Cell::new(0));
        for _ in 0..3 {
            let woken = woken.clone();
            drop(spawn(async move {
                sleep(HOUR).await;
                woken.set(woken.get() + 1);
            }));
        }
        // The tasks arm their sleeps.
        yield_now().await;
        time::advance(HOUR).await;
        assert_eq!(woken.get(), 3);
    });
}

/// Paused part of the way through a millisecond of the wheel's, as a clock
/// that has run is, it still ends a wait of whole milliseconds on the
/// instant: also one past the wheel's reach, whose timer fires at that
/// edge on the way and is armed again.
#[test]
fn a_clock_paused_as_it_runs_ends_whole_milliseconds_on_the_instant() {
    Runtime::new().unwrap().block_on(async {
        time::pause();
        for wait in [1, 7, 250, 86_400_000, 8_640_000_000] {
            let wait = Duration::from_millis(wait);
            let before = time::now();
            sleep(wait).await;
            assert_eq!(time::now() - before, wait);
        }
    });
}

/// A resumed clock runs on from where it stood, an hour ahead of the
/// system's here, and a timer armed while it stood takes its time from
/// then.
#[test]
fn a_resumed_clock_runs_on_from_where_it_stood() {
    paused().block_on(async {
        let start = time::now();
        time::advance(HOUR).await;
        let wait = Duration::from_millis(20);
        let mut nap = pin!(sleep(wait));
        assert!(poll_once(nap.as_mut()).await.is_pending());
        // A pass ends, having told the engine of no timer to wake for.
        yield_now().await;
        let resumed = Instant::now();
        time::resume();
        nap.await;
        let taken = resumed.elapsed();
        assert!(taken >= wait && taken < wait + SLACK, "{taken:?}");
        let read = time::now() - start;
        assert!(
            read >= HOUR + wait && read < HOUR + wait + SLACK,
            "{read:?}"
        );
    });
}

/// An interval counts on the paused clock: its first tick is at once, and
/// a tick taken late is late by that clock.
#[test]
fn an_interval_ticks_on_the_paused_clock() {
    paused().block_on(async {
        let start = time::now();
        let mut ticks = interval(HOUR);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        assert_eq!(ticks.tick().await, start);
        assert_eq!(time::now(), start);
        sleep(HOUR * 5 / 2).await;
        // An hour and a half late for the second tick, so the third comes
        // an hour after that one is taken.
        assert_eq!(ticks.tick().await, start + HOUR);
        assert_eq!(ticks.tick().await, start + HOUR * 7 / 2);
        assert_eq!(time::now(), start + HOUR * 7 / 2);
    });
}

/// A sleep that a handle makes on another thread counts from its runtime's
/// clock and ends by it, which moves on to it as to the runtime's own
/// timers: here to a deadline that the system's clock had passed before the
/// sleep was made.
#[test]
fn a_handles_sleep_is_on_its_runtimes_paused_clock() {
    let runtime = paused();
    let clock = runtime.handle();
    runtime.block_on(async {
        let start = time::now();
        let nap = Duration::from_millis(5);
        thread::sleep(nap * 4);
        let (slept, deadline) = oneshot::channel();
        let sleeper = thread::spawn(move || {
            Runtime::new().unwrap().block_on(async {
                let nap = clock.sleep(nap);
                let deadline = nap.deadline();
                nap.await.unwrap();
                let _ = slept.send(deadline);
            });
        });
        assert_eq!(deadline.await, Ok(start + nap));
        assert_eq!(time::now(), start + nap);
        sleeper.join().unwrap();
    });
}

/// A job that a task gave the blocking pool holds the clock: the wait for
/// it takes no time on the clock, however long the job takes, and a timeout
/// around it does not run out.
#[test]
fn a_blocking_job_holds_the_paused_clock() {
    paused().block_on(async {
        let start = time::now();
        let job = pool().spawn(|| thread::sleep(Duration::from_millis(30)));
        assert!(matches!(
            timeout(Duration::from_millis(1), job).await,
            Ok(Ok(()))
        ));
        assert_eq!(time::now(), start);
    });
}

/// The clock moves on once the last hold goes, though nothing else wakes
/// the runtime: here that of a job nobody awaits.
#[test]
fn the_clock_moves_on_once_a_job_nobody_awaits_is_over() {
    paused().block_on(async {
        let start = time::now();
        let over = Arc::new(AtomicBool::new(false));
        let done = over.clone();
        drop(pool().spawn(move || {
            thread::sleep(Duration::from_millis(30));
            done.store(true, Ordering::Release);
        }));
        sleep(HOUR).await;
        assert!(over.load(Ordering::Acquire));
        assert_eq!(time::now() - start, HOUR);
    });
}

/// A clock held by hand waits for what only real time brings, here a
/// reply from another thread, moves when it is advanced, and on to the
/// next timer again once it is let go of.
#[test]
fn a_held_clock_moves_only_by_hand() {
    paused().block_on(async {
        let start = time::now();
        let (reply, replied) = oneshot::channel();
        let peer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(30));
            let _ = reply.send(7);
        });
        let held = time::hold();
        assert_eq!(timeout(Duration::from_millis(1), replied).await, Ok(Ok(7)));
        assert_eq!(time::now(), start);
        time::advance(HOUR).await;
        assert_eq!(time::now() - start, HOUR);
        drop(held);
        sleep(HOUR).await;
        assert_eq!(time::now() - start, HOUR * 2);
        peer.join().unwrap();
    });
}

#[test]
#[should_panic(expected = "paused already")]
fn pausing_a_paused_clock_panics() {
    paused().block_on(async { time::pause() });
}

#[test]
#[should_panic(expected = "is not paused")]
fn resuming_a_running_clock_panics() {
    Runtime::new().unwrap().block_on(async { time::resume() });
}

#[test]
#[should_panic(expected = "is not paused")]
fn advancing_a_running_clock_panics() {
    Runtime::new().unwrap().block_on(time::advance(HOUR));
}

#[test]
#[should_panic(expected = "inside a ruio runtime")]
fn pausing_outside_a_runtime_panics() {
    time::pause();
}
