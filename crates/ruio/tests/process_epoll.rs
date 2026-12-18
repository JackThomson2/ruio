//! The epoll build's children where the kernel has no `pidfd_open`, as
//! one older than Linux 5.3 has none, or a sandbox refuses it: the reaper
//! is told of no exit, and looks for each every 25 ms.
//!
//! One test, in a process of its own: the filter that hides the call has
//! to be on the thread that starts the process's reaper, and stays on it.

#![cfg(ruio_epoll)]

mod support;

use std::io;
use std::time::{Duration, Instant};

use ruio::process::Command;

use support::{PATIENCE, skipped, unreaped, within};

/// Whether the calling thread has `pidfd_open`: it then refuses the
/// process ID zero, and otherwise the call.
fn has_pidfd_open() -> bool {
    // SAFETY: pidfd_open takes a process ID and flags, and touches no
    // memory.
    let opened = unsafe { libc::syscall(libc::SYS_pidfd_open, 0, 0) };
    opened == -1 && io::Error::last_os_error().raw_os_error() == Some(libc::EINVAL)
}

/// Has the kernel fail the calling thread's `pidfd_open` from now on with
/// `ENOSYS`, as a kernel older than the call does, and that of the threads
/// and processes it starts: by a seccomp filter, which a thread may install
/// for itself once it has given up gaining privileges.
fn hide_pidfd_open() -> io::Result<()> {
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
    // `pidfd_open`'s, and skips that to allow any other.
    let filter = [
        instruction(BPF_LD | BPF_W | BPF_ABS, 0, 0),
        instruction(BPF_JMP | BPF_JEQ | BPF_K, 1, libc::SYS_pidfd_open as u32),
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

/// A shell that runs `script`.
fn shell(script: &str) -> Command {
    let mut command = Command::new("/bin/sh");
    command.args(["-c", script]);
    command
}

#[test]
fn children_are_waited_for_and_reaped_without_pidfd_open() -> io::Result<()> {
    if let Err(refused) = hide_pidfd_open() {
        skipped(&format!("no seccomp filter may be installed: {refused}"));
        return Ok(());
    }
    assert!(!has_pidfd_open(), "the filter hides the call");
    ruio::Runtime::new()?.block_on(async {
        // A wait that finds the child running is woken once it has exited,
        // and not by the timer that bounds the test's patience.
        let mut child = shell("sleep 0.1; exit 7").spawn()?;
        assert!(child.try_wait()?.is_none(), "still running");
        let started = Instant::now();
        assert_eq!(within(child.wait()).await?.code(), Some(7));
        assert!(started.elapsed() < PATIENCE / 2, "the reaper woke nothing");

        // A child dropped while it runs is reaped once it has exited.
        let child = shell("sleep 0.1").spawn()?;
        let pid = child.id().unwrap();
        drop(child);
        let deadline = Instant::now() + PATIENCE;
        while unreaped(pid) {
            assert!(Instant::now() < deadline, "still a zombie");
            ruio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    })
}
