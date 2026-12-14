//! Helpers shared by the integration tests.

#![allow(dead_code)]

#[cfg(ruio_kqueue)]
pub(crate) mod kqueue;

use std::future::Future;
use std::time::Duration;

/// How long a test waits for anything before it is considered hung.
pub(crate) const PATIENCE: Duration = Duration::from_secs(10);

/// The cross-test runner declares its fixture. Native runs default to full
/// platform expectations, independently of the behavior of the code under test.
pub(crate) fn on_emulator(name: &str) -> bool {
    std::env::var("RUIO_TEST_EMULATOR").as_deref() == Ok(name)
}

/// Says that a test of the epoll build skips what the system cannot run.
///
/// # Panics
///
/// If `RUIO_REQUIRE_EPOLL_CHECKS` is set, as CI sets it, so that a run
/// that passes there ran the test.
pub(crate) fn skipped(reason: &str) {
    assert!(
        std::env::var_os("RUIO_REQUIRE_EPOLL_CHECKS").is_none(),
        "RUIO_REQUIRE_EPOLL_CHECKS is set, but {reason}"
    );
    eprintln!("skipped: {reason}");
}

/// Whether the child with process ID `pid` is still to be reaped.
#[cfg(unix)]
pub(crate) fn unreaped(pid: u32) -> bool {
    let mut info = std::mem::MaybeUninit::<libc::siginfo_t>::zeroed();
    // SAFETY: waitid writes the one `siginfo_t` it is given.
    let waited = unsafe {
        libc::waitid(
            libc::P_PID,
            pid,
            info.as_mut_ptr(),
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if waited == 0 {
        return true;
    }
    let err = std::io::Error::last_os_error();
    assert_eq!(err.raw_os_error(), Some(libc::ECHILD), "{err}");
    false
}

/// Waits for `future`, failing the test if it takes longer than
/// [`PATIENCE`].
pub(crate) async fn within<F: Future>(future: F) -> F::Output {
    ruio::time::timeout(PATIENCE, future)
        .await
        .expect("still waiting after PATIENCE")
}
