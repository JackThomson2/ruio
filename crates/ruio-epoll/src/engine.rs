//! The engine: an epoll instance, the eventfd that ends its waits, its
//! timer, and the turns that take what the instance reports of the
//! descriptors registered with it.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::fs::File;
use std::io::{self, Write as _};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, OwnedFd};
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ruio_engine::{Build, Engine, LocalWaker, ParkPermit, Unpark, WakeTimers, Window};

use crate::readiness::{Report, Sources, WAKE};
use crate::sys::{self, Resolution};

/// The ID the next engine gets. IDs are never reused.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// How many events a look takes from the instance at the most.
const EVENT_BATCH: usize = 256;

thread_local! {
    /// The engines entered on this thread, the latest last.
    static ENTERED: RefCell<Vec<Rc<Handle>>> = const { RefCell::new(Vec::new()) };

    /// The ID of the thread's current engine, the latest entered of those
    /// still there, or zero.
    static CURRENT: Cell<u64> = const { Cell::new(0) };
}

/// Makes current the latest engine entered that is still there.
fn refresh_current() {
    let latest = ENTERED.try_with(|entered| {
        let entered = entered.borrow();
        let mut alive = entered.iter().rev().filter_map(|entry| entry.0.upgrade());
        alive.next().map_or(0, |inner| inner.id)
    });
    // A thread that is ending has no current engine to keep.
    let _ = CURRENT.try_with(|current| current.set(latest.unwrap_or(0)));
}

/// Whether `window`, the timers', has begun: the wake they ask for may
/// come now, and a thread that is awake for it need not sleep first.
fn begun(window: Window) -> bool {
    window.earliest() <= sys::now()
}

/// The engine of one thread: an epoll instance, which the thread parks on,
/// and which watches the descriptors registered through the engine's
/// [`Handle`]. Dropping it wakes the waits for those; neither they nor its
/// unparkers keep it alive.
///
/// Like any engine, it belongs to the thread that made it.
///
/// ```compile_fail
/// fn assert_send<T: Send>() {}
/// assert_send::<ruio_epoll::Epoll>();
/// ```
pub struct Epoll {
    inner: Rc<Inner>,
}

pub(crate) struct Inner {
    id: u64,
    instance: OwnedFd,
    /// The unit of the timeouts that the running kernel takes.
    resolution: Resolution,
    wake: Arc<Wake>,
    timers: WakeTimers,
    pub(crate) sources: Sources,
    /// What looks at the instance have taken of its registrations and no
    /// turn has delivered yet, a direction of one at a time. Nested turns
    /// share it.
    ready: RefCell<VecDeque<Report>>,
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

impl Epoll {
    /// A handle for registering descriptors with this engine.
    pub fn handle(&self) -> Handle {
        Handle(Rc::downgrade(&self.inner))
    }
}

impl fmt::Debug for Epoll {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Epoll")
            .field("id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

impl Inner {
    /// The instance the engine waits on, which watches its descriptors.
    pub(crate) fn instance(&self) -> &OwnedFd {
        &self.instance
    }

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

    /// Whether a park has what ends it at hand, without a look at the
    /// instance: reports taken, an unpark, or timers whose window has
    /// begun.
    fn has_work(&self) -> bool {
        !self.ready.borrow().is_empty()
            || self.wake.permit.is_notified()
            || self.timers.window().is_some_and(begun)
    }

    /// Takes what the instance has to report within `timeout`, and returns
    /// whether any of it is a registration's, which is then kept to be
    /// delivered. A look that fails has taken nothing.
    fn look(&self, timeout: Option<Duration>) -> io::Result<bool> {
        let mut events = [MaybeUninit::uninit(); EVENT_BATCH];
        let taken = match sys::wait(&self.instance, &mut events, timeout, self.resolution) {
            Ok(taken) => taken,
            // A signal's handler ran instead: a caller with time left looks
            // again.
            Err(e) if e.kind() == io::ErrorKind::Interrupted => return Ok(false),
            Err(e) => return Err(e),
        };
        let mut ready = self.ready.borrow_mut();
        let kept = ready.len();
        ready.extend(taken.iter().copied().flat_map(Report::of));
        Ok(ready.len() != kept)
    }

    /// Forgets what the looks so far took of the registration of `key`,
    /// for a wait that is to hear only of what the kernel finds from now
    /// on.
    pub(crate) fn forget(&self, key: u64) {
        self.ready.borrow_mut().retain(|report| report.key() != key);
    }

    /// Delivers the reports taken, one at a time: a waker that is not the
    /// executor's is the task's own code, which may turn the engine again,
    /// and that turn then finds the rest.
    fn deliver(&self) {
        // No more than are there now, so that wakers that have more taken
        // cannot hold the turn.
        let taken = self.ready.borrow().len();
        for _ in 0..taken {
            let Some(report) = self.ready.borrow_mut().pop_front() else {
                return;
            };
            if let Some(waker) = self.sources.deliver(report) {
                waker.wake();
            }
        }
    }

    /// Looks at the instance and delivers what it and the looks before it
    /// took. A turn that is a park first waits, until `until` at the most,
    /// for the instance to have something, unless there is something to
    /// deliver already or an unpark to take.
    fn turn(&self, parking: bool, until: Option<Duration>) -> io::Result<()> {
        let permit = &self.wake.permit;
        let waits = parking && self.ready.borrow().is_empty();
        // Whether the park has taken an unpark, which is one for it to take.
        let mut unparked = false;
        let looked = loop {
            let parked = waits && permit.begin_park();
            unparked |= waits && !parked;
            let left = if parked {
                until.map(|until| until.saturating_sub(sys::now()))
            } else {
                Some(Duration::ZERO)
            };
            // A look that does not wait finds nothing in an instance that
            // watches no descriptor.
            let looked = if left != Some(Duration::ZERO) || self.sources.watched() {
                self.look(left)
            } else {
                Ok(false)
            };
            unparked |= parked && permit.end_park();
            // A wait that took nothing with time left ended for a signal,
            // or for the write of an unparker that found an earlier park,
            // which took its unpark as it ended: the wait goes on.
            let over = || until.is_some_and(|until| until <= sys::now());
            if !matches!(looked, Ok(false)) || !parked || unparked || over() {
                break looked;
            }
        };
        if parking && !unparked {
            permit.consume_notified();
        }
        self.timers.fire_due(sys::now);
        looked?;
        self.deliver();
        Ok(())
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        if CURRENT.try_with(Cell::get) == Ok(self.id) {
            refresh_current();
        }
    }
}

impl Engine for Epoll {
    type Builder = Builder;
    type Unparker = Unparker;
    type Entered = Entered;

    #[inline]
    fn id(&self) -> u64 {
        self.inner.id
    }

    #[inline]
    fn monotonic_now() -> Duration {
        sys::now()
    }

    #[inline]
    fn submit(&self) -> io::Result<()> {
        self.inner.turn(false, None)
    }

    fn turn_while_busy(&self) -> io::Result<()> {
        let inner = &*self.inner;
        // With no task waiting for a descriptor, what the instance has to
        // report can wait for one that is, and costs no call meanwhile.
        if inner.sources.waiting() {
            return inner.turn(false, None);
        }
        inner.timers.fire_due(sys::now);
        inner.deliver();
        Ok(())
    }

    fn has_work(&self) -> bool {
        let inner = &*self.inner;
        // A look that fails leaves its error to the turn that follows,
        // which looks again.
        inner.has_work()
            || inner.sources.watched() && inner.look(Some(Duration::ZERO)).unwrap_or(false)
    }

    fn park(&self, timeout: Option<Duration>) -> io::Result<()> {
        let inner = &*self.inner;
        let after = timeout.map(|timeout| sys::now().saturating_add(timeout));
        let until = [after, inner.wake_time()].into_iter().flatten().min();
        inner.turn(true, until)
    }

    #[inline]
    fn wake_at(&self, deadline: Duration) -> io::Result<()> {
        self.wake_between(deadline, deadline)
    }

    #[inline]
    fn wake_between(&self, earliest: Duration, latest: Duration) -> io::Result<()> {
        self.inner.timers.request(Window::new(earliest, latest));
        Ok(())
    }

    #[inline]
    fn timer_fired(&self) -> bool {
        self.inner.timers.timer_fired()
    }

    #[inline]
    fn set_wheel_wake(&self, window: Option<Window>) -> io::Result<()> {
        self.inner.timers.set_wheel(window);
        Ok(())
    }

    #[inline]
    fn wheel_fired(&self) -> bool {
        self.inner.timers.wheel_fired()
    }

    fn unparker(&self) -> Unparker {
        Unparker(Arc::clone(&self.inner.wake))
    }

    fn enter(&self) -> Entered {
        let entry = Rc::new(self.handle());
        ENTERED.with_borrow_mut(|entered| entered.push(Rc::clone(&entry)));
        CURRENT.set(self.inner.id);
        Entered(entry)
    }

    #[inline]
    unsafe fn set_local_waker(&self, local: LocalWaker) {
        self.inner.sources.set_local(local);
    }
}

/// Configures and creates an [`Epoll`], which has nothing to configure yet.
#[derive(Clone, Debug, Default)]
pub struct Builder {
    _private: (),
}

impl Builder {
    /// The default builder.
    pub fn new() -> Self {
        Self::default()
    }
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
        sys::watch_readable(&instance, eventfd.as_fd(), WAKE)?;
        Ok(Epoll {
            inner: Rc::new(Inner {
                id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
                instance,
                resolution,
                wake: Arc::new(Wake {
                    permit: ParkPermit::new(),
                    eventfd,
                }),
                timers: WakeTimers::default(),
                sources: Sources::default(),
                ready: RefCell::default(),
            }),
        })
    }
}

/// Registers descriptors with an [`Epoll`] from its thread, without
/// keeping the engine alive: once the engine is gone, what the handle and
/// its registrations are asked fails with [`io::ErrorKind::BrokenPipe`].
#[derive(Clone, Debug)]
pub struct Handle(Weak<Inner>);

impl Handle {
    /// The handle of the engine most recently entered on this thread that
    /// is still there.
    pub fn current() -> Option<Self> {
        let entered = ENTERED.try_with(|entered| {
            let entered = entered.borrow();
            let mut alive = entered
                .iter()
                .rev()
                .filter(|entry| entry.0.strong_count() != 0);
            alive.next().map(|entry| Self::clone(entry))
        });
        entered.ok().flatten()
    }

    /// Whether an engine that is still there is entered on this thread.
    #[inline]
    pub fn has_current() -> bool {
        CURRENT
            .try_with(Cell::get)
            .is_ok_and(|current| current != 0)
    }

    /// Whether the handle's engine is the thread's current one.
    pub(crate) fn is_current(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|inner| CURRENT.try_with(Cell::get) == Ok(inner.id))
    }

    /// The handle's engine, if it is still there.
    pub(crate) fn engine(&self) -> io::Result<Rc<Inner>> {
        self.0
            .upgrade()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "epoll engine has shut down"))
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

/// Keeps an [`Epoll`] the thread's current engine until dropped: the one
/// [`Handle::current`] gives. Guards nest, and may be dropped in any
/// order.
#[derive(Debug)]
#[must_use = "the engine is current only until the guard is dropped"]
pub struct Entered(Rc<Handle>);

impl Drop for Entered {
    fn drop(&mut self) {
        let _ = ENTERED.try_with(|entered| {
            entered
                .borrow_mut()
                .retain(|entry| !Rc::ptr_eq(entry, &self.0));
        });
        refresh_current();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    #[test]
    fn a_write_that_comes_after_its_park_has_ended_ends_no_other() {
        let engine = Builder::new().build().unwrap();
        // As from an unparker that found an earlier park, which ended, and
        // took its unpark, before it wrote.
        (&engine.inner.wake.eventfd)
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
        let engine = Builder::new().build().unwrap();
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
