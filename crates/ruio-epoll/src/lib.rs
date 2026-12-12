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
//! A [`Registration`] is a descriptor the engine waits on, made through
//! the engine's [`Handle`]. A socket operation tries its nonblocking
//! syscall unless the registration knows that it would block. On
//! `WouldBlock`, record that with [`Registration::clear_ready`], await
//! [`Registration::ready`] and retry the syscall: readiness is a hint,
//! including at the end of a stream, not the result of the operation. No
//! thread blocks on the descriptor and no user buffer is handed to the
//! kernel across a wait.
//!
//! The instance watches a registered descriptor in a direction from the
//! first wait in it on, edge-triggered, so that it reports each time a
//! call in that direction becomes worth making and the registration keeps
//! what it reported. A wait after a call that would block then costs no
//! system call, and a direction one in the descriptor's life.
//! [`Registration::readable`] and [`Registration::writable`] ask the
//! kernel anew instead, with one call.

mod engine;
mod readiness;
mod sys;

pub use engine::{Builder, Entered, Epoll, Handle, Unparker};
pub use readiness::{Interest, Readiness, Registration};
