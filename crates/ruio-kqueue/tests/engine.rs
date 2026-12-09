//! Drives the backend through the same contract as the scheduler.
#![cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]

use std::io::{self, Write};
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use ruio_engine::{Build, Engine, Unpark, Window};
use ruio_kqueue::{
    Builder, Handle, Interest, Kqueue, PortableReadiness, clear_foreign_kqueue, set_foreign_kqueue,
};

#[test]
fn engine_conformance() {
    ruio_engine::conformance::check::<Kqueue>(&Builder::new());
}

// No park, submit or has_work may probe the queue on behalf of the busy turn.
fn drive_busy(engine: &Kqueue, mut poll: impl FnMut() -> Poll<io::Result<()>>) -> io::Result<()> {
    let start = Instant::now();
    loop {
        engine.turn_while_busy()?;
        if let Poll::Ready(result) = poll() {
            return result;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "readiness starved"
        );
        std::thread::yield_now();
    }
}

#[test]
fn busy_turns_deliver_local_and_off_thread_filters() -> io::Result<()> {
    let engine = Builder::new().build()?;
    let (socket, mut peer) = UnixStream::pair()?;
    let reg = engine.handle().register(socket.as_fd())?;
    let mut local = pin!(reg.readable());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(local.as_mut().poll(&mut cx).is_pending());
    peer.write_all(b"x")?;
    drive_busy(&engine, || local.as_mut().poll(&mut cx))?;

    {
        let _entered = engine.enter();
        set_foreign_kqueue()?;
    }
    // Arm from another thread, then cancel a sibling and unpublish the
    // fallback. Only the outstanding ticket still requires a kernel probe.
    let mut remote = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let mut cx = Context::from_waker(Waker::noop());
                let mut keep = PortableReadiness::new();
                for wait in [&mut keep, &mut PortableReadiness::new()] {
                    assert!(
                        wait.poll_ready(&mut cx, socket.as_fd(), Interest::Readable)
                            .is_pending()
                    );
                }
                keep
            })
            .join()
            .unwrap()
    });
    clear_foreign_kqueue();
    drive_busy(&engine, || {
        remote.poll_ready(&mut cx, socket.as_fd(), Interest::Readable)
    })
}

#[test]
fn probe_and_submit_preserve_a_single_remote_permit_for_park() {
    let engine = Builder::new().build().unwrap();
    let remote = engine.unparker();
    std::thread::spawn(move || {
        remote.unpark();
        remote.unpark();
    })
    .join()
    .unwrap();
    assert!(engine.has_work());
    engine.submit().unwrap();
    assert!(engine.has_work());
    engine.unparker().unpark();
    let start = Instant::now();
    engine.park(Some(Duration::from_secs(5))).unwrap();
    assert!(start.elapsed() < Duration::from_secs(5));
    assert!(!engine.has_work());
}

#[test]
fn timeout_does_not_fire_a_later_timer_and_submit_remembers_expiry() {
    let engine = Builder::new().build().unwrap();
    engine
        .wake_at(Kqueue::monotonic_now() + Duration::from_secs(60))
        .unwrap();
    let short = Duration::from_millis(10);
    let start = Instant::now();
    engine.park(Some(short)).unwrap();
    assert!(start.elapsed() >= short);
    assert!(!engine.timer_fired());

    engine.wake_at(Kqueue::monotonic_now()).unwrap();
    engine.submit().unwrap();
    assert!(!engine.has_work());
    let start = Instant::now();
    engine.park(Some(short)).unwrap();
    assert!(
        start.elapsed() >= short,
        "an unread wake must not keep park ready"
    );
    assert!(engine.timer_fired());
    assert!(!engine.timer_fired());
    assert!(!engine.has_work());
}

#[test]
fn wheel_snapshots_leave_public_wakes_independent() -> io::Result<()> {
    let engine = Builder::new().build()?;
    let due = Window::new(Duration::ZERO, Duration::ZERO);
    let later = Kqueue::monotonic_now() + Duration::from_secs(60);

    engine.set_wheel_wake(Some(due))?;
    engine.wake_at(Duration::ZERO)?;
    engine.set_wheel_wake(Some(Window::new(later, later)))?;
    engine.park(Some(Duration::ZERO))?;
    assert!(engine.timer_fired());
    assert!(!engine.wheel_fired());

    engine.set_wheel_wake(Some(due))?;
    engine.set_wheel_wake(None)?;
    engine.submit()?;
    assert!(!engine.wheel_fired());

    engine.set_wheel_wake(Some(due))?;
    engine.park(Some(Duration::ZERO))?;
    assert!(engine.wheel_fired());
    assert!(!engine.wheel_fired());
    assert!(!engine.timer_fired());
    Ok(())
}

#[test]
fn nested_entry_restores_the_previous_handle() {
    assert!(Handle::current().is_none());
    let (socket, _peer) = UnixStream::pair().unwrap();
    let outer = Builder::new().build().unwrap();
    let entered = outer.enter();
    let inner = Builder::new().build().unwrap();
    let inner_guard = inner.enter();
    let inside = Handle::current().unwrap();
    drop(inner_guard);
    drop(inner);
    assert!(inside.register(socket.as_fd()).is_err());
    Handle::current().unwrap().register(socket.as_fd()).unwrap();
    drop(entered);
    assert!(Handle::current().is_none());
}

#[test]
fn dropping_an_older_guard_does_not_leave_a_stale_current_engine() {
    let engine = Builder::new().build().unwrap();
    let first = engine.enter();
    let second = engine.enter();
    drop(first);
    assert!(Handle::current().is_some());
    drop(second);
    assert!(Handle::current().is_none());
}
