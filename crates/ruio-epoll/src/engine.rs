//! The engine: an epoll instance, the eventfd that ends its waits, and its
//! timer.

use std::fs::File;
use std::io::{self, Write as _};
use std::marker::PhantomData;
use std::os::fd::{AsFd, OwnedFd};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ruio_engine::{Build, Engine, ParkPermit, Unpark, WakeTimers, Window};

use crate::sys::{self, Resolution};

/// The ID the next engine gets. IDs are never reused.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// The engine of one thread: an epoll instance, which the thread parks on.
///
/// Like any engine, it belongs to the thread that made it.
///
/// ```compile_fail
/// fn assert_send<T: Send>() {}
/// assert_send::<ruio_epoll::Epoll>();
/// ```
#[derive(Debug)]
pub struct Epoll {
    id: u64,
    instance: OwnedFd,
    /// The unit of the timeouts that the running kernel takes.
    resolution: Resolution,
    wake: Arc<Wake>,
    timers: WakeTimers,
    _thread: PhantomData<Rc<()>>,
}

/// What an engine shares with its unparkers.
#[derive(Debug)]
struct Wake {
    /// Whether the engine is parked, and whether an unpark waits for its
    /// next park.
    permit: ParkPermit,
    /// What an unparker that finds the engine parked writes to. The
    /// engine's instance reports it edge-triggered: each write once,
    /// whatever count the writes before it have left, so nothing reads it.
    eventfd: File,
}

/// Whether `window`, the timers', has begun: the wake they ask for may
/// come now, and a thread that is awake for it need not sleep first.
fn begun(window: Window) -> bool {
    window.earliest() <= sys::now()
}

impl Epoll {
    /// When the timers next end a park: at once if their window has begun,
    /// and otherwise at its roundest time, as the kernel takes a time to
    /// wake the thread at, not a window to wake it within.
    fn wake_time(&self) -> Option<Duration> {
        let window = self.timers.window()?;
        Some(if begun(window) {
            window.earliest()
        } else {
            window.roundest()
        })
    }

    /// Waits on the instance until an unparker's write or `until`, a time
    /// on the clock, whichever comes first; with no time, for the write.
    fn wait_until(&self, until: Option<Duration>) -> io::Result<()> {
        // The eventfd is all the instance has to report.
        let mut events = [sys::NO_EVENT];
        loop {
            let left = until.map(|until| until.saturating_sub(sys::now()));
            if left == Some(Duration::ZERO) {
                return Ok(());
            }
            // After a signal's handler has run, the wait goes on.
            if let Err(e) = sys::wait(&self.instance, &mut events, left, self.resolution)
                && e.kind() != io::ErrorKind::Interrupted
            {
                return Err(e);
            }
            // An unparker that found the engine in an earlier park may
            // write only now, after that park has ended: its write ends
            // this wait for nothing, and the wait goes on.
            if self.wake.permit.is_notified() {
                return Ok(());
            }
        }
    }
}

impl Engine for Epoll {
    type Builder = Builder;
    type Unparker = Unparker;
    type Entered = Entered;

    #[inline]
    fn id(&self) -> u64 {
        self.id
    }

    #[inline]
    fn monotonic_now() -> Duration {
        sys::now()
    }

    #[inline]
    fn submit(&self) -> io::Result<()> {
        self.timers.fire_due(sys::now);
        Ok(())
    }

    #[inline]
    fn has_work(&self) -> bool {
        self.wake.permit.is_notified() || self.timers.window().is_some_and(begun)
    }

    fn park(&self, timeout: Option<Duration>) -> io::Result<()> {
        let after = timeout.map(|timeout| sys::now().saturating_add(timeout));
        let until = [after, self.wake_time()].into_iter().flatten().min();
        let permit = &self.wake.permit;
        // An unpark since the last park is this one's to take, and leaves
        // it nothing to wait for.
        let waited = if permit.begin_park() {
            let waited = self.wait_until(until);
            permit.end_park();
            waited
        } else {
            Ok(())
        };
        self.timers.fire_due(sys::now);
        waited
    }

    #[inline]
    fn wake_at(&self, deadline: Duration) -> io::Result<()> {
        self.wake_between(deadline, deadline)
    }

    #[inline]
    fn wake_between(&self, earliest: Duration, latest: Duration) -> io::Result<()> {
        self.timers.request(Window::new(earliest, latest));
        Ok(())
    }

    #[inline]
    fn timer_fired(&self) -> bool {
        self.timers.timer_fired()
    }

    #[inline]
    fn set_wheel_wake(&self, window: Option<Window>) -> io::Result<()> {
        self.timers.set_wheel(window);
        Ok(())
    }

    #[inline]
    fn wheel_fired(&self) -> bool {
        self.timers.wheel_fired()
    }

    fn unparker(&self) -> Unparker {
        Unparker(Arc::clone(&self.wake))
    }

    #[inline]
    fn enter(&self) -> Entered {
        Entered {
            _thread: PhantomData,
        }
    }
}

/// Configures and creates an [`Epoll`], which has nothing to configure yet.
#[derive(Clone, Debug, Default)]
pub struct Builder {
    _private: (),
}

impl Build for Builder {
    type Engine = Epoll;

    /// Changes nothing: the engine hands the kernel no memory that its
    /// drop would have to wait for.
    #[inline]
    fn shutdown_timeout(self, _timeout: Duration) -> Self {
        self
    }

    fn build(&self) -> io::Result<Epoll> {
        let instance = sys::instance()?;
        // Probed while the instance has nothing to report.
        let resolution = Resolution::probe(&instance)?;
        let eventfd = sys::eventfd()?;
        sys::add_readable(&instance, eventfd.as_fd())?;
        Ok(Epoll {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            instance,
            resolution,
            wake: Arc::new(Wake {
                permit: ParkPermit::new(),
                eventfd,
            }),
            timers: WakeTimers::default(),
            _thread: PhantomData,
        })
    }
}

/// Wakes an [`Epoll`] from any thread.
///
/// An unpark costs a system call only when it finds the engine parked, and
/// does nothing once the engine is gone.
#[derive(Clone, Debug)]
pub struct Unparker(Arc<Wake>);

impl Unpark for Unparker {
    #[inline]
    fn unpark(&self) {
        let wake = &*self.0;
        wake.permit.unpark(|| {
            // The write fails only once the count is full, which takes
            // some 2^64 writes.
            let _ = (&wake.eventfd).write(&1u64.to_ne_bytes());
        });
    }
}

/// Keeps an [`Epoll`] the thread's current engine until dropped. Nothing
/// looks for the thread's engine yet, as it has no I/O to start on it, so
/// this does nothing else.
#[derive(Debug)]
#[must_use = "the engine is current only until the guard is dropped"]
pub struct Entered {
    _thread: PhantomData<Rc<()>>,
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    #[test]
    fn a_write_that_comes_after_its_park_has_ended_ends_no_other() {
        let engine = Builder::default().build().unwrap();
        // As from an unparker that found an earlier park, which ended, and
        // took its unpark, before it wrote.
        (&engine.wake.eventfd)
            .write_all(&1u64.to_ne_bytes())
            .unwrap();
        assert!(!engine.has_work());
        let timeout = Duration::from_millis(20);
        let started = Instant::now();
        engine.park(Some(timeout)).unwrap();
        assert!(started.elapsed() >= timeout);
    }

    /// The executor parks at once on an engine that says it has work.
    #[test]
    fn a_park_within_the_timers_window_does_not_wait_for_its_roundest_time() {
        let engine = Builder::default().build().unwrap();
        let earliest = sys::now();
        let latest = earliest + Duration::from_secs(3600);
        engine.wake_between(earliest, latest).unwrap();
        assert!(engine.has_work());
        let timeout = Duration::from_secs(10);
        let started = Instant::now();
        engine.park(Some(timeout)).unwrap();
        assert!(started.elapsed() < timeout);
        assert!(engine.timer_fired());
    }
}
