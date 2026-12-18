//! The queue a reaper of child processes waits on.
#![cfg(any(target_os = "linux", target_os = "android"))]

use std::io;
use std::mem::MaybeUninit;
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command, Stdio};
use std::ptr;
use std::time::{Duration, Instant};

use ruio_epoll::ProcessQueue;

/// How long a test waits for anything before it is considered hung.
const PATIENCE: Duration = Duration::from_secs(10);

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

/// Whether the calling thread has `pidfd_open`, which Linux has from 5.3:
/// it then refuses the process ID zero, and otherwise the call.
fn has_pidfd_open() -> bool {
    // SAFETY: pidfd_open takes a process ID and flags, and touches no
    // memory.
    let opened = unsafe { libc::syscall(libc::SYS_pidfd_open, 0, 0) };
    opened == -1 && io::Error::last_os_error().raw_os_error() == Some(libc::EINVAL)
}

/// A child that runs until it is killed, or until its input ends as this
/// process does.
fn child() -> Child {
    Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap()
}

/// Kills `child`, waits until it has exited, and leaves it to be reaped.
fn end(child: &mut Child) {
    child.kill().unwrap();
    let mut info = MaybeUninit::<libc::siginfo_t>::zeroed();
    // SAFETY: waitid writes the one `siginfo_t` it is given.
    let waited = unsafe {
        libc::waitid(
            libc::P_PID,
            child.id(),
            info.as_mut_ptr(),
            libc::WEXITED | libc::WNOWAIT,
        )
    };
    assert_eq!(waited, 0, "waitid: {}", io::Error::last_os_error());
}

/// The process IDs `queue` reports in one wait of at most `timeout`.
fn reports(queue: &ProcessQueue, timeout: Duration) -> Vec<u32> {
    let mut exited = Vec::new();
    queue.wait(timeout, |pid| exited.push(pid)).unwrap();
    exited
}

/// A process with a copy of every descriptor this one had open as it was
/// forked, as one forked to run a command has until it execs. Killed when
/// dropped. While it lives it holds the other tests' pipes open too, which
/// is why their children are killed and not left to read to the end.
struct Fork(libc::pid_t);

impl Fork {
    fn new() -> Self {
        // SAFETY: the child makes system calls alone, alarm and pause, as
        // one forked from a process with other threads may.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork: {}", io::Error::last_os_error());
        if pid == 0 {
            // Ends by itself if the test does not live to end it.
            // SAFETY: alarm takes a number of seconds.
            unsafe { libc::alarm(2 * PATIENCE.as_secs() as libc::c_uint) };
            loop {
                // SAFETY: pause takes nothing, and returns for a signal
                // that does not end the process.
                unsafe { libc::pause() };
            }
        }
        Self(pid)
    }
}

impl Drop for Fork {
    fn drop(&mut self) {
        // SAFETY: the process is this one's child, unreaped, so the ID is
        // its own.
        unsafe { libc::kill(self.0, libc::SIGKILL) };
        // SAFETY: waitpid is given no status to write.
        unsafe { libc::waitpid(self.0, ptr::null_mut(), 0) };
    }
}

#[test]
fn an_exit_is_reported_once_with_the_childs_id() {
    if !has_pidfd_open() {
        return skipped("the kernel has no pidfd_open");
    }
    let queue = ProcessQueue::new().unwrap();
    let mut child = child();
    let _watch = queue.watch(child.id()).unwrap();
    assert_eq!(reports(&queue, Duration::ZERO), [], "it runs yet");
    child.kill().unwrap();
    assert_eq!(reports(&queue, PATIENCE), [child.id()]);
    assert_eq!(reports(&queue, Duration::from_millis(20)), [], "once");
    // The report is a hint: the status is still the caller's to take.
    assert_eq!(child.wait().unwrap().signal(), Some(libc::SIGKILL));
}

/// A child that exited before it was watched is reported as one that exits
/// after: what a reaper that watches first and looks second relies on.
#[test]
fn a_child_that_has_exited_is_reported_at_once() {
    if !has_pidfd_open() {
        return skipped("the kernel has no pidfd_open");
    }
    let queue = ProcessQueue::new().unwrap();
    let mut child = child();
    end(&mut child);
    let _watch = queue.watch(child.id()).unwrap();
    assert_eq!(reports(&queue, PATIENCE), [child.id()]);
    child.wait().unwrap();
}

#[test]
fn a_wake_ends_one_wait_and_reports_nothing() {
    let queue = ProcessQueue::new().unwrap();
    queue.wake().unwrap();
    let started = Instant::now();
    assert_eq!(reports(&queue, PATIENCE), []);
    assert!(started.elapsed() < PATIENCE, "the wait ran its time");
    let pause = Duration::from_millis(20);
    let started = Instant::now();
    assert_eq!(reports(&queue, pause), []);
    assert!(started.elapsed() >= pause, "one wake ended two waits");
}

/// A watch that is dropped takes its report with it, even while another
/// process holds a copy of its pidfd, as one forked to run a command does
/// until it execs: closing the pidfd alone would leave the report queued,
/// to name whichever child the process ID is given to next.
#[test]
fn a_dropped_watch_reports_nothing() {
    if !has_pidfd_open() {
        return skipped("the kernel has no pidfd_open");
    }
    let queue = ProcessQueue::new().unwrap();
    let mut child = child();
    let watch = queue.watch(child.id()).unwrap();
    let _copy = Fork::new();
    end(&mut child);
    drop(watch);
    assert_eq!(reports(&queue, Duration::from_millis(20)), []);
    child.wait().unwrap();
}

#[test]
fn a_process_that_is_gone_is_refused() {
    if !has_pidfd_open() {
        return skipped("the kernel has no pidfd_open");
    }
    let queue = ProcessQueue::new().unwrap();
    let mut child = child();
    let pid = child.id();
    child.kill().unwrap();
    child.wait().unwrap();
    let refused = queue.watch(pid).unwrap_err();
    assert_eq!(refused.raw_os_error(), Some(libc::ESRCH));
}
