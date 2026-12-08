use std::io;
use std::mem::MaybeUninit;
use std::os::fd::OwnedFd;
use std::time::Duration;

use crate::sys;

/// A kqueue dedicated to watching owned children. Notifications are
/// hints: obtain the actual status with a nonblocking child wait.
#[derive(Debug)]
pub struct ProcessQueue(OwnedFd);

impl ProcessQueue {
    /// Opens a close-on-exec queue with a user event for interrupting waits.
    pub fn new() -> io::Result<Self> {
        sys::open().map(Self)
    }

    /// Arms a one-shot NOTE_EXIT. The caller must keep the child unreaped
    /// across registration and check its status afterwards.
    pub fn watch(&self, pid: u32) -> io::Result<()> {
        sys::change(
            &self.0,
            sys::Event {
                ident: pid.into(),
                filter: libc::EVFILT_PROC,
                flags: libc::EV_ADD | libc::EV_ONESHOT,
                fflags: libc::NOTE_EXIT,
                ..sys::EMPTY
            },
        )
    }

    /// Wakes a worker so it can add newly tracked children.
    pub fn wake(&self) -> io::Result<()> {
        sys::trigger(&self.0)
    }

    /// Delivers up to one batch of process notifications, ignoring user
    /// wakeups. Returns the total number of events (including wakeups).
    pub fn wait(&self, timeout: Duration, mut exited: impl FnMut(u32)) -> io::Result<usize> {
        let mut events = [MaybeUninit::uninit(); 32];
        let events = sys::wait(&self.0, &mut events, Some(timeout))?;
        for event in events {
            if event.filter == libc::EVFILT_PROC {
                exited(event.ident as u32);
            }
        }
        Ok(events.len())
    }
}
