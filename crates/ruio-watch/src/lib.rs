//! Receive work from an Apple Watch app without polling a framework from the
//! executor. The native app owns its sessions and execution grants; the inputs
//! here can be used from callback threads and tested without an Apple SDK.

#[cfg(any(
    all(feature = "companion", any(target_os = "ios", target_os = "watchos")),
    all(feature = "motion", any(test, target_os = "watchos"))
))]
mod callback;
#[cfg(feature = "companion")]
pub mod companion;
#[cfg(feature = "motion")]
pub mod motion;
#[cfg(feature = "refresh")]
pub mod refresh;
