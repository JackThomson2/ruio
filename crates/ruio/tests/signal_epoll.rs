//! The thread that hands the epoll build's signals on, which the first
//! listener starts: but only for a signal that can be listened for.
//!
//! One test, in a process of its own, so that no other test's listener has
//! started the thread.

#![cfg(ruio_epoll)]

use std::fs;
use std::io::ErrorKind;

use libc::c_int;
use ruio::signal::{SignalKind, signal};

/// Whether the process has the thread that hands signals on, by its name.
fn dispatching() -> bool {
    fs::read_dir("/proc/self/task").unwrap().any(|task| {
        let name = fs::read_to_string(task.unwrap().path().join("comm"));
        name.is_ok_and(|name| name.trim_end() == "ruio-signal")
    })
}

#[test]
fn a_listener_that_is_refused_starts_no_dispatcher() {
    extern "C" fn once(_: c_int) {}
    // SAFETY: a zeroed `sigaction` is a valid one, filled in below.
    let mut one_shot: libc::sigaction = unsafe { std::mem::zeroed() };
    one_shot.sa_sigaction = once as extern "C" fn(c_int) as usize;
    one_shot.sa_flags = libc::SA_RESETHAND;
    // SAFETY: `one_shot` is a valid action, and the old one is not asked for.
    let installed = unsafe { libc::sigaction(libc::SIGUSR1, &one_shot, std::ptr::null_mut()) };
    assert_eq!(installed, 0);

    // A handler that is to run once cannot be called after another.
    let refused = signal(SignalKind::user_defined1()).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Unsupported);
    assert!(!dispatching(), "the refusal left a thread behind");

    let _listener = signal(SignalKind::user_defined2()).unwrap();
    assert!(
        dispatching(),
        "a listener has nothing to hand it its signals"
    );
}
