//! The source that the readiness engines of ruio, on kqueue and on epoll,
//! compile in common.
//!
//! A readiness engine waits in the kernel for descriptors to be ready, and
//! the calls on them are then made again. What it waits with is the
//! kernel's, a kqueue or an epoll instance, and so is each engine's own.
//! What it keeps of the tasks that wait is not, and is here:
//!
//! - `src/portable.rs`: the waits that follow a task to whichever engine
//!   polls it, on any thread, with their tables, their waiters and their
//!   moves from one engine to another, over the few things its head says
//!   it asks of an engine's queue.
//!
//! No crate depends on this one. Each engine's crate names the source as a
//! module of its own, by its path, as `ruio` does what its backends share:
//! the code is then the engine's, compiled once, for its queue alone, where
//! a library generic over the queue would be compiled again by every crate
//! that waits. This crate's library is empty. Its tests compile the source
//! over a queue with no kernel behind it, which a test reports through, so
//! that what the engines share is tested wherever the tests run, whichever
//! kernel that is.

#[cfg(all(test, unix))]
mod portable;
#[cfg(all(test, unix))]
mod queue;
#[cfg(all(test, unix))]
mod tests;

// As an engine's crate exports them.
#[cfg(all(test, unix))]
pub use portable::{
    Interest, PortableReadiness, PortableSource, PortableWait, ReadinessEvent, clear_foreign,
    set_foreign,
};
