//! Drives the backend through the same contract as the scheduler.
#![cfg(target_os = "macos")]

use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use ruio_engine::{Build, Engine, Unpark};
use ruio_kqueue::{Builder, Handle, Kqueue};

#[test]
fn engine_conformance() {
    ruio_engine::conformance::check::<Kqueue>(&Builder::new());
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
    assert!(engine.has_work());
    let start = Instant::now();
    engine.park(Some(Duration::from_secs(5))).unwrap();
    assert!(start.elapsed() < Duration::from_secs(5));
    assert!(engine.timer_fired());
    assert!(!engine.timer_fired());
    assert!(!engine.has_work());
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
