//! The engine through its contract, as the executor drives it.
#![cfg(any(target_os = "linux", target_os = "android"))]

use std::io;
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::ptr;
use std::thread;
use std::time::{Duration, Instant};

use ruio_engine::{Build, Engine, conformance};
use ruio_epoll::{Builder, Epoll, Handle};

/// Says that a test skips what the system cannot run.
///
/// # Panics
///
/// If `RUIO_REQUIRE_EPOLL_CHECKS` is set, as CI sets it, so that a run
/// that passes there ran the test.
fn skipped(reason: &str) {
    assert!(
        std::env::var_os("RUIO_REQUIRE_EPOLL_CHECKS").is_none(),
        "RUIO_REQUIRE_EPOLL_CHECKS is set, but {reason}"
    );
    eprintln!("skipped: {reason}");
}

/// Whether the calling thread has `epoll_pwait2`: a wait on no descriptor
/// then fails for the descriptor, and otherwise for the call.
fn has_epoll_pwait2() -> bool {
    let mut events = [libc::epoll_event { events: 0, u64: 0 }];
    // SAFETY: the kernel has room for an event, which it does not write,
    // and is given no timeout and no signal mask.
    let waited = unsafe {
        libc::syscall(
            libc::SYS_epoll_pwait2,
            -1,
            events.as_mut_ptr(),
            1,
            ptr::null::<libc::timespec>(),
            ptr::null::<libc::sigset_t>(),
            0usize,
        )
    };
    waited == -1 && io::Error::last_os_error().raw_os_error() == Some(libc::EBADF)
}

/// Whether Android lets its apps make `epoll_pwait2`, as it does from
/// Android 15, API level 35, on: below the level that `Resolution::probe`
/// checks for too, the engine does not try the call.
#[cfg(target_os = "android")]
fn apps_may_make_epoll_pwait2() -> bool {
    let level = std::process::Command::new("getprop")
        .arg("ro.build.version.sdk")
        .output()
        .unwrap();
    String::from_utf8_lossy(&level.stdout)
        .trim()
        .parse::<u32>()
        .is_ok_and(|level| level >= 35)
}

/// Has the kernel fail the calling thread's `epoll_pwait2` from now on
/// with `ENOSYS`, as a kernel older than the call does, and that of the
/// threads it starts: by a seccomp filter, which a thread may install for
/// itself once it has given up gaining privileges.
fn hide_epoll_pwait2() -> io::Result<()> {
    // Classic BPF's opcodes, as <linux/filter.h> numbers them on every
    // architecture: the libc crate has them on Linux, not on Android.
    const BPF_LD: u16 = 0x00;
    const BPF_W: u16 = 0x00;
    const BPF_ABS: u16 = 0x20;
    const BPF_JMP: u16 = 0x05;
    const BPF_JEQ: u16 = 0x10;
    const BPF_K: u16 = 0x00;
    const BPF_RET: u16 = 0x06;
    let instruction = |code, jf, k| libc::sock_filter { code, jt: 0, jf, k };
    // Loads the system call's number, the first field of the kernel's
    // `struct seccomp_data`; goes on to fail the call if it is
    // `epoll_pwait2`'s, and skips that to allow any other.
    let filter = [
        instruction(BPF_LD | BPF_W | BPF_ABS, 0, 0),
        instruction(BPF_JMP | BPF_JEQ | BPF_K, 1, libc::SYS_epoll_pwait2 as u32),
        instruction(
            BPF_RET | BPF_K,
            0,
            libc::SECCOMP_RET_ERRNO | libc::ENOSYS as u32,
        ),
        instruction(BPF_RET | BPF_K, 0, libc::SECCOMP_RET_ALLOW),
    ];
    let program = libc::sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_ptr().cast_mut(),
    };
    // SAFETY: the call takes no pointer, and changes the calling thread
    // alone.
    let unprivileged = unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) };
    if unprivileged != 0 {
        return Err(io::Error::last_os_error());
    }
    let mode = libc::SECCOMP_MODE_FILTER;
    // SAFETY: the kernel copies the program during the call, and applies
    // it to the calling thread alone.
    let filtered = unsafe { libc::prctl(libc::PR_SET_SECCOMP, mode, &raw const program) };
    if filtered != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[test]
fn the_engine_keeps_the_contract() {
    conformance::check::<Epoll>(&Builder::new());
}

/// A timeout in milliseconds, rounded up, would take one whole.
#[test]
fn a_park_keeps_time_within_the_millisecond() {
    #[cfg(target_os = "android")]
    if !apps_may_make_epoll_pwait2() {
        return skipped("Android before 15 does not let its apps make epoll_pwait2");
    }
    if !has_epoll_pwait2() {
        return skipped("the kernel has no epoll_pwait2");
    }
    let engine = Builder::new().build().unwrap();
    let timeout = Duration::from_micros(100);
    // The shortest of several, which nothing else delayed.
    let parks = (0..16).map(|_| {
        let started = Instant::now();
        engine.park(Some(timeout)).unwrap();
        started.elapsed()
    });
    let shortest = parks.min().unwrap();
    assert!(
        (timeout..Duration::from_millis(1)).contains(&shortest),
        "a park of {timeout:?} took {shortest:?}"
    );
}

/// On a thread of its own, which the filter dies with.
#[test]
fn the_engine_keeps_the_contract_without_epoll_pwait2() {
    let older_kernel = thread::spawn(|| {
        if let Err(refused) = hide_epoll_pwait2() {
            return skipped(&format!("no seccomp filter may be installed: {refused}"));
        }
        assert!(!has_epoll_pwait2(), "the filter hides the call");
        conformance::check::<Epoll>(&Builder::new());
    });
    older_kernel.join().unwrap();
}

#[test]
fn nested_entry_restores_the_previous_handle() {
    assert!(Handle::current().is_none());
    assert!(!Handle::has_current());
    let (socket, _peer) = UnixStream::pair().unwrap();
    let outer = Builder::new().build().unwrap();
    let entered = outer.enter();
    let inner = Builder::new().build().unwrap();
    let inner_guard = inner.enter();
    let inside = Handle::current().unwrap();
    drop(inner_guard);
    drop(inner);
    assert!(inside.register(socket.as_fd()).is_err());
    let registration = Handle::current().unwrap().register(socket.as_fd()).unwrap();
    assert!(registration.is_current());
    drop(entered);
    assert!(!registration.is_current());
    assert!(Handle::current().is_none());
    assert!(!Handle::has_current());
}

#[test]
fn an_engine_dropped_while_entered_is_current_no_more() {
    let outer = Builder::new().build().unwrap();
    let _outer_entered = outer.enter();
    let inner = Builder::new().build().unwrap();
    let _inner_entered = inner.enter();
    let (socket, _peer) = UnixStream::pair().unwrap();
    drop(inner);
    let registration = Handle::current().unwrap().register(socket.as_fd()).unwrap();
    assert!(
        registration.is_current(),
        "the outer engine is current again"
    );
    drop(outer);
    assert!(Handle::current().is_none());
    assert!(!Handle::has_current());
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
