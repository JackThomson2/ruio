//! Timers: sleep, sleep_until and timeout.

use std::cell::{Cell, RefCell};
use std::future::{Future, pending, ready};
use std::io;
use std::mem::size_of_val;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use ruio_executor::time::{Elapsed, Sleep, sleep, sleep_until, timeout, timeout_at};
use ruio_executor::{Runtime, spawn, yield_now};

/// How late a timer may fire on a loaded machine before a test fails.
const SLACK: Duration = Duration::from_millis(250);

#[test]
fn a_sleep_waits_for_its_duration() {
    let runtime = Runtime::new().unwrap();
    let start = Instant::now();
    runtime.block_on(sleep(Duration::from_millis(20)));
    let elapsed = start.elapsed();
    assert!(elapsed >= Duration::from_millis(20), "{elapsed:?}");
    assert!(elapsed < Duration::from_millis(20) + SLACK, "{elapsed:?}");
}

#[test]
fn sleeps_end_in_deadline_order() {
    const TIMERS: u32 = if cfg!(miri) { 6 } else { 50 };
    let spacing = Duration::from_millis(if cfg!(miri) { 100 } else { 2 });
    let runtime = Runtime::new().unwrap();
    let order = Rc::new(RefCell::new(Vec::new()));
    // Leave time to register all the sleeps before the first is due. Tasks
    // first polling an already elapsed deadline finish in run-queue order.
    let first = Instant::now() + spacing * TIMERS;
    runtime.block_on(async {
        let tasks: Vec<_> = (0..TIMERS)
            .rev()
            .map(|n| {
                let order = order.clone();
                spawn(async move {
                    sleep_until(first + spacing * n).await;
                    order.borrow_mut().push(n);
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
    });
    let order = order.borrow();
    assert!(order.is_sorted(), "{order:?}");
    assert_eq!(order.len(), TIMERS as usize);
    assert!(Instant::now() < first + spacing * (TIMERS - 1) + SLACK);
}

#[test]
fn a_timeout_has_only_one_slot_for_the_wrapped_future() {
    let deadline = Instant::now();
    let small = timeout_at(deadline, ready([0u8; 1]));
    let large = timeout_at(deadline, ready([0u8; 1025]));
    // Same alignment: the extra KiB lives inline, exactly once.
    assert_eq!(size_of_val(&large), size_of_val(&small) + 1024);
}

#[test]
fn ready_work_wins_over_an_elapsed_timeout() {
    let runtime = Runtime::new().unwrap();
    let result = runtime.block_on(timeout(Duration::ZERO, async { 5 }));
    assert_eq!(result, Ok(5));
}

#[test]
fn finishing_before_the_timeout_releases_the_timer_waker() {
    let runtime = Runtime::new().unwrap();
    let count = Arc::new(Count::default());
    let waker = Waker::from(count.clone());
    let work = async {
        // Keep a borrow into the wrapped future across the pending poll.
        let mut value = 0;
        let slot = &mut value;
        yield_now().await;
        *slot = 5;
        value
    };
    let mut timed = pin!(timeout(Duration::from_secs(60), work));
    runtime.block_on(async {
        let mut cx = Context::from_waker(&waker);
        assert!(timed.as_mut().poll(&mut cx).is_pending());
        assert_eq!(timed.as_mut().poll(&mut cx), Poll::Ready(Ok(5)));
    });
    drop(waker);
    // The completed timeout is still alive, but its timer must not be.
    assert_eq!(Arc::strong_count(&count), 1);
}

#[test]
fn a_timeout_drops_the_future_when_time_runs_out() {
    let runtime = Runtime::new().unwrap();
    let dropped = Rc::new(Cell::new(false));
    struct Flag(Rc<Cell<bool>>);
    impl Drop for Flag {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }
    let flag = Flag(dropped.clone());
    let start = Instant::now();
    let mut timed = pin!(timeout(Duration::from_millis(20), async move {
        let _flag = flag;
        pending::<()>().await;
    }));
    let elapsed: Elapsed = runtime.block_on(timed.as_mut()).unwrap_err();
    assert_eq!(elapsed.to_string(), "deadline has elapsed");
    assert!(dropped.get());
    assert!(start.elapsed() >= Duration::from_millis(20));

    let err = io::Error::from(elapsed);
    assert_eq!(err.kind(), io::ErrorKind::TimedOut);
}

#[test]
fn past_deadlines_end_at_once() {
    let runtime = Runtime::new().unwrap();
    let start = Instant::now();
    runtime.block_on(async {
        sleep(Duration::ZERO).await;
        sleep_until(start).await;
    });
    assert!(start.elapsed() < SLACK);
}

#[test]
fn a_reset_sleep_waits_for_the_new_deadline() {
    let runtime = Runtime::new().unwrap();
    let start = Instant::now();
    runtime.block_on(async {
        let mut nap = sleep(Duration::from_secs(60));
        nap.reset(Instant::now() + Duration::from_millis(10));
        nap.await;
    });
    assert!(start.elapsed() < Duration::from_millis(10) + SLACK);
}

/// A sleep with a tolerance ends no earlier than its deadline, and no later
/// than its tolerance lets it: when in between is the system's choice on
/// macOS and iOS, and at the deadline elsewhere.
#[test]
fn a_tolerant_sleep_ends_within_its_tolerance() {
    let runtime = Runtime::new().unwrap();
    let duration = Duration::from_millis(20);
    let tolerance = Duration::from_millis(100);
    let start = Instant::now();
    runtime.block_on(async {
        let mut nap = sleep(duration);
        nap.set_tolerance(tolerance);
        nap.await;
    });
    let elapsed = start.elapsed();
    assert!(elapsed >= duration, "{elapsed:?}");
    assert!(elapsed < duration + tolerance + SLACK, "{elapsed:?}");
}

#[test]
fn dropped_and_endless_sleeps_do_not_hold_the_runtime() {
    let runtime = Runtime::new().unwrap();
    let start = Instant::now();
    runtime.block_on(async {
        let endless = spawn(sleep(Duration::MAX));
        let long = spawn(sleep(Duration::from_secs(60)));
        yield_now().await;
        long.abort();
        sleep(Duration::from_millis(10)).await;
        endless.abort();
    });
    assert!(start.elapsed() < Duration::from_millis(10) + SLACK);
}

#[cfg(ruio_uring)]
#[test]
fn timers_cost_the_kernel_one_timeout() {
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        // One deadline for all, however long spawning takes: with a deadline
        // each, a slow machine spreads them over several ticks, and the
        // ring is entered once per tick.
        let deadline = Instant::now() + Duration::from_millis(20);
        let tasks: Vec<_> = (0..1000).map(|_| spawn(sleep_until(deadline))).collect();
        for task in tasks {
            task.await.unwrap();
        }
    });
    let stats = runtime.driver().stats();
    // No kernel operations at all: one wait for the ring, or a few if it is
    // woken early.
    assert_eq!(stats.operations, 0);
    assert!(stats.enters <= 3, "{stats:?}");
}

#[test]
fn timers_fire_while_tasks_keep_yielding() {
    let tasks = if cfg!(miri) { 3 } else { 100 };
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        let late_turns = Rc::new(Cell::new(None));
        let due = Rc::new(Cell::new(Instant::now()));
        let duration = Duration::from_millis(20);
        let spinners: Vec<_> = (0..tasks)
            .map(|_| {
                let late_turns = late_turns.clone();
                let due = due.clone();
                spawn(async move {
                    loop {
                        // Count once the ordinary latency allowance is past:
                        // rounding a deadline up to a wheel tick is not starvation.
                        let late = late_turns.get().unwrap_or(0)
                            + usize::from(Instant::now() >= due.get() + SLACK);
                        assert!(late <= 256, "runnable tasks starved a due timer");
                        late_turns.set(Some(late));
                        yield_now().await;
                    }
                })
            })
            .collect();
        let start = Instant::now();
        due.set(start + duration);
        sleep_until(start + duration).await;
        assert!(
            late_turns.get().is_some(),
            "no runnable task overlapped the timer"
        );
        // The interpreter checks scheduling progress in turns, not host latency.
        if !cfg!(miri) {
            assert!(start.elapsed() < duration + SLACK);
        }
        for spinner in &spinners {
            assert!(!spinner.is_finished(), "a spinner hit the starvation bound");
            spinner.abort();
        }
    });
}

/// A waker that counts its wakes.
#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Polls `nap` once inside `runtime`, with a waker that counts: its timer
/// goes into that runtime's wheel.
fn arm(runtime: &Runtime, nap: &mut Sleep) -> Arc<Count> {
    let count = Arc::new(Count::default());
    let waker = Waker::from(count.clone());
    runtime.block_on(async {
        let polled = Pin::new(nap).poll(&mut Context::from_waker(&waker));
        assert!(polled.is_pending());
    });
    count
}

#[test]
fn sleeps_and_timeouts_can_be_sent() {
    fn send_sync<T: Send + Sync>(_: &T) {}
    fn send<T: Send>(_: &T) {}
    send_sync(&sleep(Duration::from_secs(1)));
    send(&timeout(
        Duration::from_secs(1),
        sleep(Duration::from_secs(1)),
    ));
}

/// A future spawned from another thread, which must be `Send`, can sleep
/// and time out.
#[test]
fn a_future_sent_to_a_runtime_can_sleep() {
    let runtime = Runtime::new().unwrap();
    let handle = runtime.handle();
    let start = Instant::now();
    let task = thread::spawn(move || {
        handle.spawn(async {
            sleep(Duration::from_millis(20)).await;
            timeout(Duration::from_millis(10), pending::<()>()).await
        })
    })
    .join()
    .unwrap();
    assert!(runtime.block_on(task).unwrap().is_err());
    let elapsed = start.elapsed();
    assert!(elapsed >= Duration::from_millis(30), "{elapsed:?}");
    assert!(elapsed < Duration::from_millis(30) + SLACK, "{elapsed:?}");
}

/// Polled by a runtime on another thread, a sleep armed in one ends at its
/// deadline there, and its timer leaves the first runtime's wheel, which
/// would otherwise wake whoever polled it there.
#[test]
fn a_sleep_polled_by_another_runtime_moves_its_timer_there() {
    let first = Runtime::new().unwrap();
    let deadline = Instant::now() + Duration::from_millis(30);
    let mut nap = sleep_until(deadline);
    let woken = arm(&first, &mut nap);
    let nap = thread::spawn(move || {
        let second = Runtime::new().unwrap();
        // A timer in the same place of this wheel as the nap's in the
        // first, which the nap must not take for its own.
        let mut long = sleep(Duration::from_secs(60));
        arm(&second, &mut long);
        let ended = second.block_on(timeout(Duration::from_secs(10), &mut nap));
        assert_eq!(ended, Ok(()));
        let now = Instant::now();
        assert!(now >= deadline);
        assert!(now < deadline + SLACK, "{:?} late", now - deadline);
        nap
    })
    .join()
    .unwrap();
    assert!(nap.is_elapsed());
    // Past the deadline, the first runtime has no timer of the sleep's left
    // to fire.
    first.block_on(sleep(Duration::from_millis(10)));
    assert_eq!(woken.0.load(Ordering::SeqCst), 0);
}

/// A sleep dropped on another thread takes its timer out of its runtime's
/// wheel.
#[test]
fn a_sleep_dropped_on_another_thread_removes_its_timer() {
    let runtime = Runtime::new().unwrap();
    let deadline = Instant::now() + Duration::from_millis(20);
    let mut nap = sleep_until(deadline);
    let woken = arm(&runtime, &mut nap);
    thread::spawn(move || drop(nap)).join().unwrap();
    runtime.block_on(sleep_until(deadline + Duration::from_millis(10)));
    assert_eq!(woken.0.load(Ordering::SeqCst), 0);
}

/// A sleep can outlive the runtime its timer was in, and be polled by
/// another.
#[test]
fn a_sleep_outlives_its_runtime() {
    let first = Runtime::new().unwrap();
    let mut nap = sleep(Duration::from_millis(50));
    arm(&first, &mut nap);
    drop(first);
    Runtime::new().unwrap().block_on(&mut nap);

    let mut nap = sleep(Duration::from_secs(60));
    let first = Runtime::new().unwrap();
    arm(&first, &mut nap);
    drop(first);
    drop(nap);
}

#[test]
#[should_panic(expected = "inside a ruio runtime")]
fn polling_a_sleep_outside_a_runtime_panics() {
    let mut nap = sleep(Duration::from_secs(1));
    let _ = Pin::new(&mut nap).poll(&mut Context::from_waker(Waker::noop()));
}
