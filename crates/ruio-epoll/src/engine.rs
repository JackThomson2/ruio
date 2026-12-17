//! The engine: an epoll instance, the eventfd that ends its waits, its
//! timer, and the turns that take what the instance reports of the
//! descriptors registered with it.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::fs::File;
use std::io::{self, Write as _};
use std::mem::MaybeUninit;
use std::ops::Deref;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ruio_engine::{Build, Engine, LocalWaker, ParkPermit, Unpark, WakeTimers, Window};

use crate::Interest;
use crate::portable::{PORTABLE, PortableWaits};
use crate::readiness::{Report, Sources, WAKE};
use crate::sys::{self, Event, Resolution};

/// The ID the next engine gets. IDs are never reused.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// How many events a look takes from the instance at the most: as many as
/// the executor runs tasks between turns (its `BUDGET`), so that the tasks
/// a look wakes run before the next look wakes more. With 1024 busy
/// connections echoing 1 KiB, 256 cost about 4% more server CPU per echo.
const EVENT_BATCH: usize = 64;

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

/// What `events`, the events of a look, report, in order.
fn reports(events: &[Event]) -> impl Iterator<Item = Report> {
    events.iter().copied().flat_map(Report::of)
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
    pub(crate) shared: Arc<Shared>,
    /// The unit of the timeouts that the running kernel takes.
    resolution: Resolution,
    wake: Arc<Wake>,
    timers: WakeTimers,
    pub(crate) sources: Sources,
    /// What looks at the instance have taken of its descriptors and no
    /// turn has delivered yet, a direction of one at a time: what a look
    /// ahead of a turn took, and what a turn left of its look's batch for
    /// the code it ran to find. Nested turns share it.
    ready: RefCell<VecDeque<Report>>,
    /// Whether the last turn delivered reports of more than one descriptor.
    several: Cell<bool>,
}

/// The half of an engine that threads other than its own may use, for the
/// waits that follow a task to the engine polling it.
#[derive(Debug)]
pub(crate) struct Shared {
    /// The instance the engine waits on, which watches its descriptors.
    instance: OwnedFd,
    pub(crate) portable: PortableWaits,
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
    pub(crate) fn instance(&self) -> &OwnedFd {
        &self.shared.instance
    }

    /// Whether the instance watches a descriptor that a look at it may
    /// find something of: a registration's, or one that a wait which
    /// follows its task is pending on.
    fn watches(&self) -> bool {
        self.sources.watched() || self.shared.portable.has_pending()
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

    /// Takes what the instance has to report within `timeout` into
    /// `events`, and returns what it took. A look that fails has taken
    /// nothing.
    fn look<'a>(
        &self,
        events: &'a mut [MaybeUninit<Event>],
        timeout: Option<Duration>,
    ) -> io::Result<&'a [Event]> {
        match sys::wait(self.instance(), events, timeout, self.resolution) {
            // A signal's handler ran instead: a caller with time left looks
            // again.
            Err(e) if e.kind() == io::ErrorKind::Interrupted => Ok(&[]),
            taken => taken,
        }
    }

    /// Looks at the instance without waiting, ahead of the turn that is to
    /// deliver what it takes, and returns whether any of that is a
    /// registration's.
    fn look_ahead(&self) -> io::Result<bool> {
        let mut events = [MaybeUninit::uninit(); EVENT_BATCH];
        let taken = self.look(&mut events, Some(Duration::ZERO))?;
        Ok(self.queue(reports(taken)) != 0)
    }

    /// Queues `reports` behind those taken before, and returns how many
    /// it queued.
    fn queue(&self, reports: impl Iterator<Item = Report>) -> usize {
        let mut ready = self.ready.borrow_mut();
        let kept = ready.len();
        ready.extend(reports);
        ready.len() - kept
    }

    /// Forgets what the looks so far took of the registration of `key`,
    /// for a wait that is to hear only of what the kernel finds from now
    /// on.
    pub(crate) fn forget(&self, key: u64) {
        self.ready.borrow_mut().retain(|report| report.key() != key);
    }

    /// Delivers the reports queued and then those of `taken`, the events
    /// of the turn's look, one at a time. Notes whether they are of more
    /// than one descriptor.
    ///
    /// The batch is walked where it lies, unless older reports are queued,
    /// which it then goes behind. A waker that is not the executor's, or a
    /// portable wait's, is the task's own code, which may turn the engine
    /// again or forget what was taken of a registration: what is left of
    /// the batch is queued before it runs, where that turn finds it.
    fn deliver(&self, taken: &[Event]) {
        let mut batch = reports(taken);
        // How many queued reports the turn takes at the most: those queued
        // now, so that wakers that have more taken cannot hold it. While
        // any are left to take, so is none of the batch.
        let mut queued = self.ready.borrow().len();
        if queued != 0 {
            queued += self.queue(&mut batch);
        }
        let mut first = None;
        let mut several = false;
        loop {
            let report = if queued == 0 {
                batch.next()
            } else {
                queued -= 1;
                self.ready.borrow_mut().pop_front()
            };
            let Some(report) = report else {
                break;
            };
            several |= *first.get_or_insert(report.key()) != report.key();
            if report.key() & PORTABLE != 0 {
                queued += self.queue(&mut batch);
                self.shared.portable.deliver(report);
            } else if let Some(waker) = self.sources.deliver(report) {
                queued += self.queue(&mut batch);
                waker.wake();
            }
        }
        self.several.set(several);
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
        let mut events = [MaybeUninit::uninit(); EVENT_BATCH];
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
            let looked = if left != Some(Duration::ZERO) || self.watches() {
                self.look(&mut events, left)
            } else {
                Ok(&[][..])
            };
            unparked |= parked && permit.end_park();
            // A wait that took nothing with time left ended for a signal,
            // or for the write of an unparker that found an earlier park,
            // which took its unpark as it ended: the wait goes on.
            let none = looked
                .as_ref()
                .is_ok_and(|taken| reports(taken).next().is_none());
            let over = || until.is_some_and(|until| until <= sys::now());
            if !none || !parked || unparked || over() {
                break looked;
            }
        };
        if parking && !unparked {
            permit.consume_notified();
        }
        self.timers.fire_due(sys::now);
        self.deliver(looked?);
        Ok(())
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.shared.portable.close();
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
        if inner.sources.waiting() || inner.shared.portable.has_pending() {
            return inner.turn(false, None);
        }
        inner.timers.fire_due(sys::now);
        inner.deliver(&[]);
        Ok(())
    }

    fn has_work(&self) -> bool {
        let inner = &*self.inner;
        // A look that fails leaves its error to the turn that follows,
        // which looks again.
        inner.has_work() || inner.watches() && inner.look_ahead().unwrap_or(false)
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
                shared: Arc::new(Shared {
                    instance,
                    portable: PortableWaits::default(),
                }),
                resolution,
                wake: Arc::new(Wake {
                    permit: ParkPermit::new(),
                    eventfd,
                }),
                timers: WakeTimers::default(),
                sources: Sources::default(),
                ready: RefCell::default(),
                several: Cell::new(false),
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

    /// The engine most recently entered on this thread that is still
    /// there.
    #[inline]
    pub(crate) fn current_engine() -> Option<Rc<Inner>> {
        if !Self::has_current() {
            return None;
        }
        let entered = ENTERED.try_with(|entered| {
            let entered = entered.borrow();
            entered.iter().rev().find_map(|entry| entry.0.upgrade())
        });
        entered.ok().flatten()
    }

    /// Whether the handle's engine is the thread's current one.
    pub(crate) fn is_current(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|inner| CURRENT.try_with(Cell::get) == Ok(inner.id))
    }

    /// Whether the last turn of the handle's engine delivered reports of
    /// more than one descriptor: not once the engine has gone.
    #[inline]
    pub(crate) fn reported_several_last_turn(&self) -> bool {
        self.0.upgrade().is_some_and(|inner| inner.several.get())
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

/// The engine entered on a thread, lending the half of it that other
/// threads may use.
pub(crate) struct Current(Rc<Inner>);

impl Deref for Current {
    type Target = Arc<Shared>;

    #[inline]
    fn deref(&self) -> &Arc<Shared> {
        &self.0.shared
    }
}

/// What the waits that follow a task between engines ask of a queue: see
/// `portable`, whose source is `ruio-readiness`'s.
impl Shared {
    /// The instance goes on reporting a direction it watches, a write as
    /// a read.
    pub(crate) const WRITE_ONCE: bool = false;

    #[inline]
    pub(crate) fn current() -> Option<Current> {
        Handle::current_engine().map(Current)
    }

    #[inline]
    pub(crate) fn arm_once(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        ticket: u64,
    ) -> io::Result<()> {
        sys::watch_once(&self.instance, fd, ticket, interest)
    }

    /// Whether it has fired or not: the instance holds a descriptor that
    /// it has reported once, and would refuse the next wait's, which may
    /// well be given the number this one's had.
    #[inline]
    pub(crate) fn disarm_once(
        &self,
        fd: BorrowedFd<'_>,
        _interest: Interest,
        _ticket: u64,
        _fired: bool,
    ) {
        sys::unwatch(&self.instance, fd.as_raw_fd());
    }

    /// One entry of the instance for both directions, which is added for
    /// the first and changed for the second.
    #[inline]
    pub(crate) fn watch(
        &self,
        fd: RawFd,
        interest: Interest,
        ticket: u64,
        other: bool,
    ) -> io::Result<()> {
        let mut directions = [other; 2];
        directions[interest.index()] = true;
        sys::watch(&self.instance, fd, ticket, directions, other)
    }

    /// A write stays watched, so this is given all that is watched of the
    /// descriptor, which leaves the instance.
    #[inline]
    pub(crate) fn unwatch(&self, fd: RawFd, _ticket: u64, read: bool, write: bool) {
        if read || write {
            sys::unwatch(&self.instance, fd);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read as _;
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::AtomicBool;
    use std::task::{Context, Poll, Wake, Waker};
    use std::time::Instant;

    use super::*;
    use crate::portable::{clear_foreign, set_foreign};
    use crate::{PortableReadiness, PortableSource, PortableWait};

    struct Woken(Arc<AtomicBool>);

    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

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

    /// The instance is asked to watch a source once for each direction, by
    /// the first wait in it, and no more until the source is dropped.
    #[test]
    fn a_source_costs_the_instance_one_change_for_each_direction() -> io::Result<()> {
        let engine = Builder::new().build()?;
        let _entered = engine.enter();
        let (mut socket, mut peer) = UnixStream::pair()?;
        socket.set_nonblocking(true)?;
        peer.set_nonblocking(true)?;
        let source = PortableSource::new();
        let mut wait = PortableWait::new();
        let mut cx = Context::from_waker(Waker::noop());
        let mut changes = Vec::new();
        for interest in [Interest::Readable, Interest::Writable] {
            for _ in 0..3 {
                // Until the call in the direction would block.
                let mut buf = [0; 4096];
                match interest {
                    Interest::Readable => while socket.read(&mut buf).is_ok() {},
                    Interest::Writable => while socket.write(&buf).is_ok() {},
                }
                let snapshot = source.snapshot(interest);
                let before = sys::CONTROLS.get();
                let fd = socket.as_fd();
                let polled = wait.poll_after_would_block(&mut cx, &source, fd, interest, snapshot);
                assert!(polled.is_pending());
                changes.push(sys::CONTROLS.get() - before);
                // The peer makes room, or sends.
                match interest {
                    Interest::Readable => peer.write_all(b"x")?,
                    Interest::Writable => while peer.read(&mut buf).is_ok() {},
                }
                engine.park(Some(Duration::from_secs(5)))?;
                assert!(matches!(
                    wait.resume(&mut cx, fd, interest),
                    Poll::Ready(Ok(()))
                ));
            }
        }
        assert_eq!(changes, [1, 0, 0, 1, 0, 0]);
        let before = sys::CONTROLS.get();
        drop(wait);
        drop(source);
        assert_eq!(sys::CONTROLS.get() - before, 1);
        Ok(())
    }

    #[test]
    fn a_wait_off_any_engine_is_on_the_engine_set_for_them_until_it_goes() -> io::Result<()> {
        let engine = Builder::new().build()?;
        let pinned = engine.handle().engine()?.shared.clone();
        {
            let _entered = engine.enter();
            set_foreign()?;
        }
        let (reader, mut writer) = io::pipe()?;
        let woken = Arc::new(AtomicBool::new(false));
        let waker = Waker::from(Arc::new(Woken(woken.clone())));
        let mut cx = Context::from_waker(&waker);
        let mut wait = PortableReadiness::new();
        let fd = reader.as_fd();
        assert!(
            wait.poll_ready(&mut cx, fd, Interest::Readable)
                .is_pending()
        );
        assert!(wait.is_foreign());
        writer.write_all(b"x")?;
        engine.park(Some(Duration::from_secs(5)))?;
        assert!(woken.swap(false, Ordering::Relaxed));
        assert!(matches!(
            wait.poll_ready(&mut cx, fd, Interest::Readable),
            Poll::Ready(Ok(()))
        ));

        // A poll on another thread may still hold the instance as the
        // engine goes: its waits are woken, and it admits no more.
        assert!(
            wait.poll_ready(&mut cx, fd, Interest::Readable)
                .is_pending()
        );
        drop(engine);
        assert!(woken.load(Ordering::Relaxed));
        for wait in [&mut wait, &mut PortableReadiness::new()] {
            let polled = wait.poll_ready(&mut cx, fd, Interest::Readable);
            assert!(
                matches!(polled, Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Unsupported)
            );
        }
        drop(pinned);
        clear_foreign();
        Ok(())
    }
}
