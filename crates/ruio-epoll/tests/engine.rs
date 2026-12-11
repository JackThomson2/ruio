//! The engine through its contract, as the executor drives it.
#![cfg(target_os = "linux")]

use std::io;
use std::ptr;
use std::thread;
use std::time::{Duration, Instant};

use ruio_engine::{Build, Engine, conformance};
use ruio_epoll::{Builder, Epoll};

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

/// Has the kernel fail the calling thread's `epoll_pwait2` from now on
/// with `ENOSYS`, as a kernel older than the call does, and that of the
/// threads it starts: by a seccomp filter, which a thread may install for
/// itself once it has given up gaining privileges.
fn hide_epoll_pwait2() -> io::Result<()> {
    let instruction = |code, jf, k| libc::sock_filter {
        code: code as u16,
        jt: 0,
        jf,
        k,
    };
    // Loads the system call's number, the first field of the kernel's
    // `struct seccomp_data`; goes on to fail the call if it is
    // `epoll_pwait2`'s, and skips that to allow any other.
    let filter = [
        instruction(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0),
        instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            1,
            libc::SYS_epoll_pwait2 as u32,
        ),
        instruction(
            libc::BPF_RET | libc::BPF_K,
            0,
            libc::SECCOMP_RET_ERRNO | libc::ENOSYS as u32,
        ),
        instruction(libc::BPF_RET | libc::BPF_K, 0, libc::SECCOMP_RET_ALLOW),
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
    conformance::check::<Epoll>(&Builder::default());
}

/// A timeout in milliseconds, rounded up, would take one whole.
#[test]
fn a_park_keeps_time_within_the_millisecond() {
    if !has_epoll_pwait2() {
        return skipped("the kernel has no epoll_pwait2");
    }
    let engine = Builder::default().build().unwrap();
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
        conformance::check::<Epoll>(&Builder::default());
    });
    older_kernel.join().unwrap();
}
