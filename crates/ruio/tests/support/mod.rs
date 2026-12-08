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

/// Waits for `future`, failing the test if it takes longer than
/// [`PATIENCE`].
pub(crate) async fn within<F: Future>(future: F) -> F::Output {
    ruio::time::timeout(PATIENCE, future)
        .await
        .expect("still waiting after PATIENCE")
}
