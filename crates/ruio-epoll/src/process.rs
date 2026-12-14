//! What a reaper of child processes waits on: an instance of its own, which
//! reports through a pidfd that a child has exited.

use std::fs::File;
use std::io::{self, Write as _};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::time::Duration;

use crate::Interest;
use crate::sys::{self, Resolution};

/// The key the queue's eventfd is watched with, which is no child's: a
/// process ID has 32 bits.
const WAKE: u64 = u64::MAX;

/// An epoll instance dedicated to watching owned children. Notifications
/// are hints: obtain the actual status with a nonblocking child wait.
#[derive(Debug)]
pub struct ProcessQueue {
    instance: OwnedFd,
    /// What a wake writes to. The instance reports it edge-triggered: each
    /// write once, whatever count the writes before it have left, so
    /// nothing reads it.
    eventfd: File,
}

impl ProcessQueue {
    /// Opens a close-on-exec instance with an eventfd for interrupting
    /// waits.
    pub fn new() -> io::Result<Self> {
        let instance = sys::instance()?;
        let eventfd = sys::eventfd()?;
        sys::watch_readable(&instance, eventfd.as_fd(), WAKE)?;
        Ok(Self { instance, eventfd })
    }

    /// Has the queue report once, with its ID, that the child `pid` has
    /// exited, for as long as the watch returned is kept. The caller must
    /// keep the child unreaped across the call, so that the ID names it,
    /// and check its status afterwards.
    ///
    /// # Errors
    ///
    /// On a kernel older than Linux 5.3, which has no `pidfd_open`, or in
    /// a sandbox that refuses the call, and with `ESRCH` for a process
    /// that is gone.
    pub fn watch(&self, pid: u32) -> io::Result<ProcessWatch<'_>> {
        let pidfd = sys::pidfd(pid)?;
        // A pidfd is readable from its process's exit on, so one that has
        // exited already is reported at once.
        sys::watch_once(
            &self.instance,
            pidfd.as_fd(),
            u64::from(pid),
            Interest::Readable,
        )?;
        Ok(ProcessWatch { queue: self, pidfd })
    }

    /// Wakes a worker so it can add newly tracked children.
    pub fn wake(&self) -> io::Result<()> {
        (&self.eventfd).write_all(&1u64.to_ne_bytes())
    }

    /// Delivers up to one batch of exit notifications, ignoring wakes,
    /// after waiting at most `timeout` for one, to the millisecond above.
    pub fn wait(&self, timeout: Duration, mut exited: impl FnMut(u32)) -> io::Result<()> {
        let mut events = [MaybeUninit::uninit(); 32];
        let events = sys::wait(
            &self.instance,
            &mut events,
            Some(timeout),
            Resolution::Millis,
        )?;
        for event in events {
            let key = event.u64;
            if key != WAKE {
                exited(key as u32);
            }
        }
        Ok(())
    }

    /// Discards the notifications of children that are watched no longer.
    /// An instance keeps none: a [`ProcessWatch`] takes its own with it.
    #[inline]
    pub fn drain(&self) {}
}

/// A child under a [`ProcessQueue`]'s watch, which ends as this is dropped,
/// with any notification of the child that the queue has yet to deliver.
#[derive(Debug)]
#[must_use = "a watch ends as it is dropped"]
pub struct ProcessWatch<'a> {
    queue: &'a ProcessQueue,
    pidfd: OwnedFd,
}

impl Drop for ProcessWatch<'_> {
    fn drop(&mut self) {
        // Closing the pidfd would not end the watch while a copy of it is
        // open, as a process forked meanwhile has until it execs: an
        // instance watches the open file, not the descriptor.
        sys::unwatch(&self.queue.instance, self.pidfd.as_raw_fd());
    }
}
