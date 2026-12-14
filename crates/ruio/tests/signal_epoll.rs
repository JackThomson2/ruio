//! The thread that hands the epoll build's signals on, which the first
//! listener starts: but only for a signal that can be listened for.
//!
//! One test, in a process of its own, so that no other test starts a
//! thread or a listener beside it.

#![cfg(ruio_epoll)]

use std::fs;
use std::io::ErrorKind;

use libc::c_int;
use ruio::signal::{SignalKind, signal};

/// How many threads the process has. A thread counts from the moment it
/// is made, where its name is its own to set once it runs.
fn threads() -> usize {
    fs::read_dir("/proc/self/task").unwrap().count()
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
    let before = threads();

    // A handler that is to run once cannot be called after another.
    let refused = signal(SignalKind::user_defined1()).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Unsupported);
    assert_eq!(threads(), before, "the refusal left a thread behind");

    let _listener = signal(SignalKind::user_defined2()).unwrap();
    assert_eq!(
        threads(),
        before + 1,
        "a listener has nothing to hand it its signals"
    );
}
