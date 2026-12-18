//! The epoll engine of ruio, for Linux and Android. Elsewhere this crate
//! is empty.
// A build the gate empties keeps the attributes above it and none below, so
// the documentation that links to the crate's items comes after it.
#![cfg(any(target_os = "linux", target_os = "android"))]
//!
//! [`Epoll`] keeps the contract of `ruio-engine` on an epoll instance, for
//! the Linux systems that io_uring cannot run on: a kernel older than the
//! io_uring engine's baseline, or a sandbox that refuses a ring, as
//! Android's SELinux policy does.
//!
//! A park waits on the instance until the earlier of its timeout and the
//! engine's timer. The wait is `epoll_pwait2`, whose timeout is in
//! nanoseconds, or, on a kernel older than Linux 5.11, which lacks it,
//! and on Android before 15, whose apps may not make the call,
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
//!
//! [`PortableSource`], [`PortableWait`] and [`PortableReadiness`] are the
//! waits that follow a task to whichever engine polls it, on any thread:
//! the source that `ruio-kqueue` compiles too, here over the instance.
//! [`set_foreign_epoll`] names the engine that waits for the threads that
//! have none entered.
//!
//! [`ProcessQueue`] is what a reaper of child processes waits on, apart
//! from any engine: an instance of its own that reports that a child has
//! exited, through a pidfd, which Linux has from 5.3, for as long as the
//! reaper keeps the child's [`ProcessWatch`].

mod engine;
// The waits that follow a task between engines are `ruio-readiness`'s
// source, compiled here over this engine's instance.
#[path = "../../ruio-readiness/src/portable.rs"]
mod portable;
mod process;
mod readiness;
mod sys;

/// What `portable` asks of this engine, by the names it asks under.
mod queue {
    pub(crate) use crate::engine::Shared as Queue;
    pub(crate) use crate::readiness::{Report as Event, eof, error, interest, ticket};
}

pub use engine::{Builder, Entered, Epoll, Handle, Unparker};
pub use portable::{
    Interest, PortableReadiness, PortableSource, PortableWait, ReadinessEvent,
    clear_foreign as clear_foreign_epoll, set_foreign as set_foreign_epoll,
};
pub use process::{ProcessQueue, ProcessWatch};
pub use readiness::{Readiness, Registration};
