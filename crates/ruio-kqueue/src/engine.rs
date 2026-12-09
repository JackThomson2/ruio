use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::OwnedFd;
use std::rc::{Rc, Weak};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak as SyncWeak};
use std::time::{Duration, Instant};

use ruio_engine::{Build, Engine, Unpark, WakeTimers, Window};

use crate::portable::{PORTABLE, PortableWaits};
use crate::readiness::Waits;
use crate::sys::{self, Event};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);
static EPOCH: OnceLock<Instant> = OnceLock::new();

thread_local! {
    static CURRENT: RefCell<Vec<Rc<Handle>>> = const { RefCell::new(Vec::new()) };
}

/// The driver of one thread's kqueue. Dropping it wakes outstanding waits;
/// neither I/O handles nor unparkers keep it alive.
pub struct Kqueue {
    inner: Rc<Inner>,
}

pub(crate) struct Inner {
    id: u64,
    pub(crate) shared: Arc<Shared>,
    pub(crate) waits: Waits,
    /// Undelivered events from a probe or a turn. Nested turns share this queue.
    ready: RefCell<VecDeque<io::Result<Event>>>,
    timers: WakeTimers,
    deadline_wake: DeadlineWake,
}

#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) queue: OwnedFd,
    pub(crate) portable: PortableWaits,
    // The permit is consumed by park even when it serves buffered I/O.
    // EVFILT_USER only interrupts kevent; it may arrive after consumption.
    permit: AtomicBool,
}

/// How late the kernel lets a wait's timeout fire: by an eighth of the
/// wait, and a millisecond at most, whatever the thread's class.
const TIMEOUT_LEEWAY: Duration = Duration::from_millis(1);

/// How a park wakes for the engine's timer: by the wait's timeout, or by
/// the queue's own timer, which the kernel puts off as the window and the
/// thread's quality-of-service class let it.
struct DeadlineWake {
    /// Whether the thread's class is utility or background, whose timers
    /// the kernel gathers into fewer wake-ups at the cost of firing late:
    /// the queue's timer then waits for every window.
    coalesced: bool,
    /// The window the queue's timer is set for, while it is set.
    set: Cell<Option<Window>>,
}

impl DeadlineWake {
    /// The calling thread's.
    fn of_thread() -> Self {
        use libc::qos_class_t::{QOS_CLASS_BACKGROUND, QOS_CLASS_UNSPECIFIED, QOS_CLASS_UTILITY};

        let mut class = QOS_CLASS_UNSPECIFIED;
        let mut priority = 0;
        // SAFETY: pthread_self has no preconditions.
        let thread = unsafe { libc::pthread_self() };
        // SAFETY: the thread is the caller, live, and both outputs are writable.
        let read = unsafe { libc::pthread_get_qos_class_np(thread, &mut class, &mut priority) };
        Self {
            coalesced: read == 0 && matches!(class, QOS_CLASS_UTILITY | QOS_CLASS_BACKGROUND),
            set: Cell::new(None),
        }
    }

    /// Whether a park waits for `window` by the queue's timer: at a class
    /// whose timers the kernel coalesces, or when the window leaves more
    /// room than the kernel gives a wait's timeout, which is the tighter
    /// wake and takes no change to the queue.
    fn by_timer(&self, window: Window) -> bool {
        self.coalesced || window.room() > TIMEOUT_LEEWAY
    }
}

fn now() -> Duration {
    let epoch = *EPOCH.get_or_init(Instant::now);
    Instant::now().saturating_duration_since(epoch)
}

impl Kqueue {
    /// A handle for registering I/O on this engine.
    pub fn handle(&self) -> Handle {
        Handle(Rc::downgrade(&self.inner))
    }
}

impl fmt::Debug for Kqueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Kqueue")
            .field("id", &self.id())
            .finish_non_exhaustive()
    }
}

impl Inner {
    pub(crate) fn queue(&self) -> &OwnedFd {
        &self.shared.queue
    }

    pub(crate) fn flush_local(&self) {
        self.waits.flush(self.queue(), |error| {
            self.ready.borrow_mut().push_back(Ok(error));
        });
    }

    fn finish_arms(&self) {
        if self.waits.end_burst() {
            self.flush_local();
        }
    }

    fn timer_due(&self) -> bool {
        self.timers
            .window()
            .is_some_and(|window| window.earliest() <= now())
    }

    fn has_ready_work(&self) -> bool {
        // Fired notifications are for the caller to take, not work for the
        // next park. In particular, the executor need never read timer_fired.
        !self.ready.borrow().is_empty()
            || self.shared.permit.load(Ordering::Acquire)
            || self.timer_due()
    }

    fn receive(&self, timeout: Option<Duration>) {
        let mut events = [MaybeUninit::uninit(); 32];
        let mut ready = self.ready.borrow_mut();
        match sys::wait(self.queue(), &mut events, timeout) {
            Ok(events) => {
                for &event in events {
                    if event.filter == libc::EVFILT_TIMER {
                        // The queue's timer fired, which a one-shot leaves unset.
                        // Only the clock can say which current alarms are due.
                        self.deadline_wake.set.set(None);
                    } else if event.udata & PORTABLE == 0 && event.flags & libc::EV_ERROR != 0 {
                        ready.push_back(Err(io::Error::from_raw_os_error(event.data as i32)));
                    } else if event.filter != libc::EVFILT_USER {
                        ready.push_back(Ok(event));
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
            Err(e) => ready.push_back(Err(e)),
        }
    }

    fn turn(&self, parking: bool, until: Option<Duration>) -> io::Result<()> {
        self.finish_arms();
        if self.ready.borrow().is_empty() {
            loop {
                // A turn that does not wait, as the executor's between its
                // tasks, asks for the clock's zero, which has passed without
                // the clock being read.
                let left = if until == Some(Duration::ZERO) || self.has_ready_work() {
                    Some(Duration::ZERO)
                } else {
                    until.map(|d| d.saturating_sub(now()))
                };
                if left != Some(Duration::ZERO) {
                    self.reconcile_timer()?;
                }
                self.receive(left);
                // A probe that did not wait leaves nothing to wait for.
                if left == Some(Duration::ZERO)
                    || self.has_ready_work()
                    || until.is_some_and(|d| d <= now())
                {
                    break;
                }
                // Interrupted, timed out early, or saw only a stale event.
            }
        }
        if parking {
            self.shared.permit.swap(false, Ordering::AcqRel);
        }
        self.dispatch()
    }

    /// Before a blocking wait, replace or remove the native timer if it no
    /// longer matches the window the park needs it for.
    fn reconcile_timer(&self) -> io::Result<()> {
        let wake = &self.deadline_wake;
        let window = self.timers.window().filter(|&window| wake.by_timer(window));
        if window == wake.set.get() {
            return Ok(());
        }
        match window {
            Some(window) => sys::set_timer(
                self.queue(),
                window.earliest().saturating_sub(now()),
                window.room(),
                !wake.coalesced,
            )?,
            None => sys::stop_timer(self.queue())?,
        }
        wake.set.set(window);
        Ok(())
    }

    fn dispatch(&self) -> io::Result<()> {
        self.timers.fire_due(now);
        // Take just one event out before calling user code. A waker can run
        // another turn, which must be able to deliver the rest of the batch.
        // Don't extend this turn indefinitely if wakers also probe new I/O.
        let batch = self.ready.borrow().len();
        for _ in 0..batch {
            let event = self.ready.borrow_mut().pop_front();
            let Some(event) = event else { break };
            let event = event?;
            if event.udata & PORTABLE != 0 {
                self.shared.portable.deliver(event);
            } else {
                self.waits.deliver(event);
            }
        }
        Ok(())
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.shared.portable.close();
    }
}

impl Engine for Kqueue {
    type Builder = Builder;
    type Unparker = Unparker;
    type Entered = Entered;

    // The queue's events stay in the kernel: each look for them is a
    // kevent call.
    const SPINS: bool = false;

    #[inline]
    fn id(&self) -> u64 {
        self.inner.id
    }

    #[inline]
    fn monotonic_now() -> Duration {
        now()
    }

    #[inline]
    fn submit(&self) -> io::Result<()> {
        self.inner.turn(false, Some(Duration::ZERO))
    }

    // Not inline, short as it is: the two checks for pending waits are
    // inlined into it here, and would be calls from the caller's crate.
    fn turn_while_busy(&self) -> io::Result<()> {
        let inner = &self.inner;
        if inner.waits.has_pending() || inner.shared.portable.has_pending() {
            self.submit()
        } else {
            // No descriptor filter needs a probe. An arm racing this check
            // is visible to the next busy turn, or wakes an unconditional
            // park. Keep buffered events and the deadline moving either way.
            inner.dispatch()
        }
    }

    fn has_work(&self) -> bool {
        let inner = &self.inner;
        inner.finish_arms();
        if inner.has_ready_work() {
            return true;
        }
        inner.receive(Some(Duration::ZERO));
        inner.has_ready_work()
    }

    fn park(&self, timeout: Option<Duration>) -> io::Result<()> {
        let inner = &self.inner;
        let after = timeout.map(|d| now().saturating_add(d));
        // The queue's timer wakes the park for a window it waits for.
        let armed = inner
            .timers
            .window()
            .filter(|&window| !inner.deadline_wake.by_timer(window))
            .map(Window::earliest);
        let until = match (after, armed) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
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

    // Not inline: nothing that runs each turn calls it, and `Arc::downgrade`
    // is a loop that each caller would carry a copy of.
    fn unparker(&self) -> Unparker {
        Unparker(Arc::downgrade(&self.inner.shared))
    }

    fn enter(&self) -> Entered {
        let entry = Rc::new(self.handle());
        if let Some(previous) = Handle::current()
            && !Weak::ptr_eq(&previous.0, &entry.0)
        {
            // The suspended engine may not turn while the nested one runs.
            previous.finish_arms();
        }
        self.inner.finish_arms();
        CURRENT.with_borrow_mut(|stack| stack.push(entry.clone()));
        Entered(entry)
    }
}

/// Builds a [`Kqueue`].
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
    type Engine = Kqueue;

    /// Nothing to drain: kqueue never owns a pointer into an I/O buffer.
    #[inline]
    fn shutdown_timeout(self, _timeout: Duration) -> Self {
        self
    }

    fn build(&self) -> io::Result<Kqueue> {
        Ok(Kqueue {
            inner: Rc::new(Inner {
                id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
                shared: Arc::new(Shared {
                    queue: sys::open()?,
                    portable: PortableWaits::default(),
                    permit: AtomicBool::new(false),
                }),
                waits: Waits::default(),
                ready: RefCell::default(),
                timers: WakeTimers::default(),
                deadline_wake: DeadlineWake::of_thread(),
            }),
        })
    }
}

/// A cloneable thread-local I/O handle. Operations on a dead handle fail
/// with [`io::ErrorKind::BrokenPipe`].
#[derive(Clone, Debug)]
pub struct Handle(Weak<Inner>);

impl Handle {
    /// The handle of the live engine most recently entered on this thread.
    pub fn current() -> Option<Self> {
        CURRENT
            .try_with(|c| {
                c.borrow()
                    .iter()
                    .rev()
                    .find(|h| h.0.strong_count() != 0)
                    .map(|h| h.as_ref().clone())
            })
            .ok()
            .flatten()
    }

    pub(crate) fn is_current(&self) -> bool {
        Self::current().is_some_and(|current| Weak::ptr_eq(&self.0, &current.0))
    }

    fn finish_arms(&self) {
        if let Some(engine) = self.0.upgrade() {
            engine.finish_arms();
        }
    }

    pub(crate) fn engine(&self) -> io::Result<Rc<Inner>> {
        self.0
            .upgrade()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "kqueue engine has shut down"))
    }
}

/// Keeps an engine current on this thread until dropped. Guards nest.
#[derive(Debug)]
#[must_use = "the engine is current only until the guard is dropped"]
pub struct Entered(Rc<Handle>);

impl Drop for Entered {
    fn drop(&mut self) {
        // The outer future can finish its poll without another engine turn.
        self.0.finish_arms();
        let _ = CURRENT.try_with(|c| c.borrow_mut().retain(|h| !Rc::ptr_eq(h, &self.0)));
    }
}

/// A sticky wake from any thread. Does nothing after engine shutdown.
#[derive(Clone, Debug)]
pub struct Unparker(SyncWeak<Shared>);

impl Unpark for Unparker {
    fn unpark(&self) {
        if let Some(shared) = self.0.upgrade()
            && !shared.permit.swap(true, Ordering::AcqRel)
        {
            // Hold the owned queue across the syscall, even if the engine
            // concurrently exits. A sleeping park will recheck the permit.
            sys::trigger(&shared.queue).expect("failed to trigger an installed kqueue user event");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsFd;
    use std::sync::mpsc;
    use std::task::{Context, Waker};
    use std::thread;

    use super::*;
    use crate::{Interest, PortableReadiness};

    #[test]
    fn busy_turn_without_filters_services_the_deadline_without_a_receive() -> io::Result<()> {
        let engine = Builder::new().build()?;
        let _entered = engine.enter();
        let (reader, writer) = io::pipe()?;
        let mut cx = Context::from_waker(Waker::noop());
        let mut delivered = PortableReadiness::new();
        assert!(
            delivered
                .poll_ready(&mut cx, writer.as_fd(), Interest::Writable)
                .is_pending()
        );
        engine.park(Some(Duration::from_secs(5)))?;
        // Leave the result in its slot and cancel a fresh sibling. Neither
        // ticket should cause another receive.
        assert!(
            PortableReadiness::new()
                .poll_ready(&mut cx, reader.as_fd(), Interest::Readable)
                .is_pending()
        );

        engine.unparker().unpark();
        engine.wake_at(Duration::ZERO)?;
        engine.set_wheel_wake(Some(Window::new(Duration::ZERO, Duration::ZERO)))?;
        engine.turn_while_busy()?;
        assert!(engine.timer_fired());
        assert!(engine.wheel_fired());

        // A receive, even a zero-timeout probe, would take this EV_CLEAR
        // event. The sticky permit belongs to park independently of it.
        let mut events = [MaybeUninit::uninit()];
        let taken = sys::wait(engine.inner.queue(), &mut events, Some(Duration::ZERO))?;
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].filter, libc::EVFILT_USER);
        assert!(engine.has_work());
        engine.park(Some(Duration::ZERO))?;
        assert!(!engine.has_work());
        Ok(())
    }

    #[test]
    fn the_next_wait_replaces_and_removes_an_obsolete_native_wheel_timer() -> io::Result<()> {
        let engine = Builder::new().build()?;
        let first = now() + Duration::from_secs(60);
        let wide_window = |earliest| Window::new(earliest, earliest + Duration::from_millis(20));
        let wait = Some(Duration::from_millis(20));

        for earliest in [first, first + Duration::from_secs(60)] {
            let window = wide_window(earliest);
            engine.set_wheel_wake(Some(window))?;
            let changes = sys::CHANGE_CALLS.get();
            engine.park(wait)?;
            assert_eq!(sys::CHANGE_CALLS.get() - changes, 1);
            assert_eq!(engine.inner.deadline_wake.set.get(), Some(window));
            assert!(!engine.wheel_fired());
        }

        engine.set_wheel_wake(None)?;
        let changes = sys::CHANGE_CALLS.get();
        engine.park(wait)?;
        assert_eq!(sys::CHANGE_CALLS.get() - changes, 1);
        assert_eq!(engine.inner.deadline_wake.set.get(), None);
        assert!(!engine.wheel_fired());
        Ok(())
    }

    /// Parks an engine built on a thread of `class` until its timer fires
    /// for a window that starts 5 ms away and lets the wake come `leeway`
    /// later, and gives how many changes the queue took for the wait, and
    /// whether the park ended with the timer fired, in the window or within
    /// a second of its end, which a timer set in the wrong unit is not.
    fn park_through_a_window_at(class: libc::qos_class_t, leeway: Duration) -> (usize, bool) {
        let (done, parked) = mpsc::channel();
        let worker = thread::spawn(move || {
            // SAFETY: the call changes the calling thread alone.
            assert_eq!(unsafe { libc::pthread_set_qos_class_self_np(class, 0) }, 0);
            let engine = Builder::new().build().unwrap();
            let earliest = now() + Duration::from_millis(5);
            let latest = earliest + leeway;
            engine.wake_between(earliest, latest).unwrap();
            let changes = sys::CHANGE_CALLS.get();
            engine.park(None).unwrap();
            let ended = now();
            let in_window = (earliest..latest + Duration::from_secs(1)).contains(&ended);
            done.send((
                sys::CHANGE_CALLS.get() - changes,
                in_window && engine.timer_fired(),
            ))
            .unwrap();
        });
        let result = parked
            .recv_timeout(Duration::from_secs(5))
            .expect("the park ended");
        worker.join().unwrap();
        result
    }

    #[test]
    fn the_queue_timer_waits_at_coalescing_classes_and_for_windows_wider_than_a_timeout() {
        use libc::qos_class_t::*;

        for class in [QOS_CLASS_UTILITY, QOS_CLASS_BACKGROUND] {
            let parked = park_through_a_window_at(class, Duration::ZERO);
            assert_eq!(parked, (1, true), "{class:?}");
        }
        for class in [QOS_CLASS_USER_INTERACTIVE, QOS_CLASS_DEFAULT] {
            let parked = park_through_a_window_at(class, TIMEOUT_LEEWAY);
            assert_eq!(parked, (0, true), "{class:?}");
            let parked = park_through_a_window_at(class, Duration::from_millis(20));
            assert_eq!(parked, (1, true), "{class:?}, a wide window");
        }
    }
}
