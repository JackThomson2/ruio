//! A thread-local kqueue engine for macOS, iOS and watchOS. Elsewhere this
//! crate is empty.
// A build the gate empties keeps the attributes above it and none below, so
// the documentation that links to the crate's items comes after it.
#![cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
//!
//! A socket operation tries its nonblocking syscall unless the registration
//! knows that it would block. On `WouldBlock`, record that with
//! [`Registration::clear_ready`], await [`Registration::ready`] and retry the
//! syscall: readiness is a hint, including at EOF, not the result of the
//! operation.
//! No thread blocks on the socket and no user buffer is handed to kqueue.

mod engine;
pub mod msgx;
// The waits that follow a task between engines are `ruio-readiness`'s
// source, compiled here over this engine's queue.
#[path = "../../ruio-readiness/src/portable.rs"]
mod portable;
mod process;
mod readiness;
mod sys;
#[cfg(test)]
mod tests;
mod udp;

/// What `portable` asks of this engine, by the names it asks under.
mod queue {
    pub(crate) use crate::engine::Shared as Queue;
    pub(crate) use crate::sys::{Event, eof, error, interest, ticket};
}

pub use engine::{Builder, Entered, Handle, Kqueue, Unparker};
pub use portable::{
    Interest, PortableReadiness, PortableSource, PortableWait, ReadinessEvent,
    clear_foreign as clear_foreign_kqueue, set_foreign as set_foreign_kqueue,
};
pub use process::ProcessQueue;
pub use readiness::{Readiness, Registration};
pub use udp::SharedUdp;
