//! A driven runtime's wheel as a timer for tasks polled elsewhere.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use ruio_executor::blocking::Pool;
use ruio_executor::sync::oneshot;
use ruio_executor::time::RemoteSleep;
use ruio_executor::{Handle, Runtime, try_handle};

const WATCHDOG: Duration = Duration::from_secs(10);
const LONG: Duration = Duration::from_secs(3600);

struct Signal(mpsc::SyncSender<()>);

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        let _ = self.0.try_send(());
    }
}

fn signal() -> (Waker, mpsc::Receiver<()>) {
    let (tx, rx) = mpsc::sync_channel(1);
    (Waker::from(Arc::new(Signal(tx))), rx)
}

fn poll(sleep: &mut RemoteSleep, waker: &Waker) -> Poll<io::Result<()>> {
    Pin::new(sleep).poll(&mut Context::from_waker(waker))
}

/// Poll just once before waiting for a real notification. The watchdog
/// fails the test; it never polls a timer on the caller's behalf.
fn wait(sleep: &mut RemoteSleep) -> io::Result<()> {
    let (waker, wakes) = signal();
    let limit = Instant::now() + WATCHDOG;
    loop {
        if let Poll::Ready(result) = poll(sleep, &waker) {
            return result;
        }
        wakes
            .recv_timeout(limit.saturating_duration_since(Instant::now()))
            .unwrap();
    }
}

fn with_clock(f: impl FnOnce(Handle)) {
    thread::scope(|scope| {
        let (send, receive) = mpsc::sync_channel(1);
        let (stop, stopped) = oneshot::channel::<()>();
        scope.spawn(move || {
            let runtime = Runtime::new().unwrap();
            send.send(runtime.handle()).unwrap();
            let _ = runtime.block_on(stopped);
        });
        f(receive.recv_timeout(WATCHDOG).unwrap());
        drop(stop);
    });
}

#[test]
fn an_armed_sleep_wakes_a_plain_thread_on_its_deadline() {
    fn movable<T: Send + Sync + Unpin>(_: &T) {}
    with_clock(|clock| {
        assert!(try_handle().is_none());
        let deadline = Instant::now() + Duration::from_millis(50);
        let mut sleep = clock.sleep_until(deadline);
        movable(&sleep);
        wait(&mut sleep).unwrap();
        assert!(Instant::now() >= deadline, "sleep completed early");
    });
}

#[test]
fn a_blocking_job_waits_without_entering_any_runtime() {
    let runtime = Runtime::new().unwrap();
    let clock = runtime.handle();
    let pool = Pool::builder().keep_alive(Duration::ZERO).build();
    let job = pool.spawn(move || {
        assert!(try_handle().is_none());
        let start = Instant::now();
        let mut sleep = clock.sleep(Duration::from_millis(40));
        assert!(sleep.deadline() >= start + Duration::from_millis(40));
        wait(&mut sleep).unwrap();
        assert!(sleep.is_elapsed());
    });
    runtime.block_on(job).unwrap();
}

#[test]
fn reset_wakes_only_the_latest_poller_without_an_owner_turn() {
    let owner = Runtime::new().unwrap();
    let (old, stale) = signal();
    let (current, wakes) = signal();
    let mut sleep = owner.handle().sleep(LONG);
    assert!(poll(&mut sleep, &old).is_pending());
    assert!(poll(&mut sleep, &current).is_pending());

    let earlier = Instant::now();
    sleep.reset(earlier);
    assert_eq!(wakes.try_recv(), Ok(()));
    assert_eq!(stale.try_recv(), Err(mpsc::TryRecvError::Empty));
    assert_eq!(sleep.deadline(), earlier);
    assert!(matches!(poll(&mut sleep, &current), Poll::Ready(Ok(()))));
    sleep.reset(Instant::now() + LONG);
    assert!(poll(&mut sleep, &current).is_pending());
}

#[test]
fn late_adoption_does_not_restart_the_duration_or_complete_a_later_arm() {
    let owner = Runtime::new().unwrap();
    let clock = owner.handle();
    let (waker, wakes) = signal();
    let mut sleep = clock.sleep(Duration::from_millis(40));
    if let Poll::Ready(result) = poll(&mut sleep, &waker) {
        result.unwrap();
        assert!(sleep.is_elapsed(), "already complete before the deadline");
    } else {
        // Do not let the owner adopt the request until its deadline has
        // passed. The fence runs after the owner drains its updates.
        while !sleep.is_elapsed() {
            thread::sleep(sleep.deadline().saturating_duration_since(Instant::now()));
        }
        owner.block_on(clock.spawn(async {})).unwrap();
        assert_eq!(wakes.try_recv(), Ok(()), "delivery needs no second delay");
    }
    // The previous arm's result is ready. It cannot satisfy the new one.
    sleep.reset(Instant::now() + LONG);
    assert!(poll(&mut sleep, &waker).is_pending());
}

#[test]
fn shutdown_wakes_queued_and_installed_arms_even_with_a_retained_handle() {
    let other = Runtime::new().unwrap();
    for install in [false, true] {
        let owner = Runtime::new().unwrap();
        let clock = owner.handle();
        let (old, stale) = signal();
        let (waker, wakes) = signal();
        let mut sleep = clock.sleep(LONG);
        // The polling thread's current wheel must not take this timer.
        other.block_on(async { assert!(poll(&mut sleep, &old).is_pending()) });
        thread::scope(|scope| {
            scope
                .spawn(|| assert!(poll(&mut sleep, &waker).is_pending()))
                .join()
                .unwrap()
        });
        if install {
            // The owner installs the earlier timer update before the fence runs.
            owner.block_on(clock.spawn(async {})).unwrap();
        }
        drop(owner);
        wakes.recv_timeout(WATCHDOG).unwrap();
        assert_eq!(stale.try_recv(), Err(mpsc::TryRecvError::Empty));
        assert!(
            matches!(poll(&mut sleep, &waker), Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::BrokenPipe)
        );
        assert!(
            matches!(poll(&mut clock.sleep(LONG), &waker), Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::BrokenPipe)
        );
        assert!(matches!(
            poll(&mut clock.sleep(Duration::ZERO), &waker),
            Poll::Ready(Ok(()))
        ));
    }
}

#[test]
fn dropping_a_pending_sleep_does_not_detach_a_long_timer() {
    let owner = Runtime::new().unwrap();
    let clock = owner.handle();
    for install in [false, true] {
        let (waker, wakes) = signal();
        let mut sleep = clock.sleep(Duration::MAX);
        assert!(poll(&mut sleep, &waker).is_pending());
        if install {
            owner.block_on(clock.spawn(async {})).unwrap();
        }
        drop((sleep, waker));
        owner.block_on(clock.spawn(async {})).unwrap();
        // A leaked registration would still own the delivery waker.
        assert_eq!(wakes.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    }
}
