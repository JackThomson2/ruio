//! Waking a parked driver from other threads.

use std::fs::File;
use std::io::{self, Write as _};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::Arc;

use crate::sync::atomic::{AtomicU8, Ordering};

#[cfg(all(test, ruio_loom))]
mod loom_tests;

const EMPTY: u8 = 0;
const PARKED: u8 = 1;
const NOTIFIED: u8 = 2;

/// The parking state a driver shares with its [`Unparker`]s.
///
/// `state` records whether the driver is parked and whether an unpark is
/// waiting for it. A parked driver has a poll on `eventfd` in flight, which a
/// write completes.
///
/// Parking and unparking each change the state with one read-modify-write,
/// which are totally ordered, so one of the two always sees the other: an
/// unparker that finds the driver parked writes the eventfd, and a driver
/// that finds an unpark waiting does not wait. A park that ends puts the
/// state back with a read-modify-write too: an unpark that coalesced into the
/// one that found the driver parked wrote nothing, so this is where the
/// driver sees what that unpark published before it changed the state, such
/// as the work queued elsewhere, which the driver's loop checks before it
/// parks again. The unparker that found it parked writes the eventfd even if
/// delayed past the reset.
#[derive(Debug)]
pub(crate) struct Notify {
    state: AtomicU8,
    eventfd: WakeFd,
}

#[derive(Debug)]
enum WakeFd {
    File(File),
    #[cfg(all(test, ruio_loom))]
    Model(Arc<loom::sync::Notify>),
}

impl Notify {
    pub(crate) fn new() -> io::Result<Self> {
        // SAFETY: eventfd creates a descriptor and touches no memory.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a new descriptor that nothing else owns.
        let eventfd = File::from(unsafe { OwnedFd::from_raw_fd(fd) });
        Ok(Self {
            state: AtomicU8::new(EMPTY),
            eventfd: WakeFd::File(eventfd),
        })
    }

    #[cfg(all(test, ruio_loom))]
    pub(crate) fn modeled(event: Arc<loom::sync::Notify>) -> Self {
        Self {
            state: AtomicU8::new(EMPTY),
            eventfd: WakeFd::Model(event),
        }
    }

    #[inline]
    pub(crate) fn eventfd(&self) -> RawFd {
        match &self.eventfd {
            WakeFd::File(file) => file.as_raw_fd(),
            #[cfg(all(test, ruio_loom))]
            WakeFd::Model(_) => unreachable!("the model does not submit to the kernel"),
        }
    }

    /// Records that the driver is about to park, and returns `true`; or, if
    /// an unpark is waiting, consumes it and returns `false`.
    #[inline]
    pub(crate) fn begin_park(&self) -> bool {
        if self.state.swap(PARKED, Ordering::SeqCst) == EMPTY {
            return true;
        }
        // An unpark that comes between the swap and the store finds the
        // driver parked and writes the eventfd, which the next park's poll
        // finds readable: a wake for nothing, and no wake lost.
        self.state.store(EMPTY, Ordering::SeqCst);
        false
    }

    /// Whether an unpark is waiting for the next park, which then returns
    /// at once. An unparker writes the eventfd only while the driver is
    /// parked, so between parks the state alone tells.
    #[inline]
    pub(crate) fn is_notified(&self) -> bool {
        self.state.load(Ordering::Acquire) == NOTIFIED
    }

    /// Records that the driver is no longer parked. The unparker that
    /// found it parked is committed to writing the eventfd; one that came
    /// after it left only the state, which this acquires.
    #[inline]
    pub(crate) fn end_park(&self) {
        self.state.swap(EMPTY, Ordering::AcqRel);
    }

    #[inline]
    fn unpark(&self) {
        // Only a parked driver needs the system call. Otherwise the state
        // alone makes its next park return.
        if self.state.swap(NOTIFIED, Ordering::SeqCst) == PARKED {
            // The write completes the driver's poll on the eventfd. It can
            // fail only once the counter is full, when the eventfd stays
            // readable anyway.
            match &self.eventfd {
                WakeFd::File(file) => {
                    let mut file = file;
                    let _ = file.write(&1u64.to_ne_bytes());
                }
                #[cfg(all(test, ruio_loom))]
                WakeFd::Model(event) => event.notify(),
            }
        }
    }
}

/// Wakes a parked [`Driver`](crate::Driver) from any thread.
///
/// [`unpark`](Unparker::unpark) makes the driver's current
/// [`park`](crate::Driver::park) return or, if it is not parked, its next
/// one. Unparks do not add up: several before a park make it return once.
#[derive(Clone, Debug)]
pub struct Unparker {
    notify: Arc<Notify>,
}

impl Unparker {
    pub(crate) fn new(notify: Arc<Notify>) -> Self {
        Self { notify }
    }

    /// Wakes the driver, or makes its next park return at once.
    ///
    /// This costs a system call only while the driver is parked, and works
    /// after the driver is gone, when it does nothing.
    #[inline]
    pub fn unpark(&self) {
        self.notify.unpark();
    }
}
