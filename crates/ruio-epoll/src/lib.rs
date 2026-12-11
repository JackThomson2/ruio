//! The epoll engine of ruio, for Linux. Elsewhere this crate is empty.
// A build the gate empties keeps the attributes above it and none below, so
// the documentation that links to the crate's items comes after it.
#![cfg(target_os = "linux")]
//!
//! [`Epoll`] keeps the contract of `ruio-engine` on an epoll instance, for
//! the Linux systems that io_uring cannot run on: a kernel older than the
//! io_uring engine's baseline, or a sandbox that refuses a ring.
//!
//! A park waits on the instance until the earlier of its timeout and the
//! engine's timer. The wait is `epoll_pwait2`, whose timeout is in
//! nanoseconds, or, on a kernel older than Linux 5.11, which lacks it,
//! `epoll_wait`, whose timeout is in milliseconds, rounded up; an engine
//! finds out which as it is built. Either ends as late as the kernel puts
//! a timed wait for descriptors off: by the thread's timer slack, or by a
//! thousandth of the wait where that is more. An unpark that finds the
//! engine parked writes to an eventfd in the instance, which reports each
//! write once, so that nothing reads it; one that finds the engine awake
//! leaves it a mark for its next park, and makes no system call.
//!
//! The engine runs no I/O yet: the eventfd is all its instance holds.

mod engine;
mod sys;

pub use engine::{Builder, Entered, Epoll, Unparker};
