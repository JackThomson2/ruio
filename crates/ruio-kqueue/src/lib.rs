//! A thread-local [kqueue](Kqueue) engine for macOS, iOS and watchOS.
//! Elsewhere this crate is empty.
//!
//! A socket operation tries its nonblocking syscall unless the registration
//! knows that it would block. On `WouldBlock`, record that with
//! [`Registration::clear_ready`], await [`Registration::ready`] and retry the
//! syscall: readiness is a hint, including at EOF, not the result of the
//! operation.
//! No thread blocks on the socket and no user buffer is handed to kqueue.
#![cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]

mod engine;
mod portable;
mod process;
mod readiness;
mod sys;
mod udp;

pub use engine::{Builder, Entered, Handle, Kqueue, Unparker};
pub use portable::{
    Interest, PortableReadiness, ReadinessEvent, clear_foreign_kqueue, set_foreign_kqueue,
};
pub use process::ProcessQueue;
pub use readiness::{Readiness, Registration};
pub use udp::SharedUdp;
