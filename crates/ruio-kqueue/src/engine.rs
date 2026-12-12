use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::mem::MaybeUninit;
use std::ops::Deref;
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd, RawFd};
#[cfg(target_pointer_width = "64")]
use std::ptr;
use std::rc::{Rc, Weak};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak as SyncWeak};
#[cfg(target_pointer_width = "64")]
use std::thread::LocalKey;
use std::time::{Duration, Instant};

#[cfg(target_pointer_width = "64")]
use ruio_engine::{Backing, FastPtr};
use ruio_engine::{Build, Engine, LocalWaker, ParkPermit, Unpark, WakeTimers, Window};

use crate::Interest;
use crate::portable::{PORTABLE, PortableWaits};
use crate::readiness::{ADD_BATCH, Waits};
use crate::sys::{self, Event};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);
static EPOCH: OnceLock<Instant> = OnceLock::new();

thread_local! {
    static CURRENT: RefCell<Vec<Rc<Handle>>> = const { RefCell::new(Vec::new()) };
    #[cfg(target_pointer_width = "64")]
    static CURRENT_ID_FALLBACK: std::cell::Cell<*const ()> = const { std::cell::Cell::new(ptr::null()) };
    #[cfg(not(target_pointer_width = "64"))]
    static CURRENT_ID: Cell<u64> = const { Cell::new(0) };
}

/// Names [`CURRENT_ID_FALLBACK`] as what backs [`CURRENT_ID_FAST`].
#[cfg(target_pointer_width = "64")]
struct CurrentIdFallback;

#[cfg(target_pointer_width = "64")]
impl Backing for CurrentIdFallback {
    const KEY: &'static LocalKey<Cell<*const ()>> = &CURRENT_ID_FALLBACK;
}

#[cfg(target_pointer_width = "64")]
static CURRENT_ID_FAST: FastPtr<CurrentIdFallback> = FastPtr::new();

#[inline(always)]
fn current_id_get() -> u64 {
    #[cfg(target_pointer_width = "64")]
    {
        CURRENT_ID_FAST.get().addr() as u64
    }
    #[cfg(not(target_pointer_width = "64"))]
    {
        CURRENT_ID.get()
    }
}

#[inline]
fn current_id_set(id: u64) {
    #[cfg(target_pointer_width = "64")]
    {
        CURRENT_ID_FAST.set(ptr::without_provenance(id as usize));
    }
    #[cfg(not(target_pointer_width = "64"))]
    {
        CURRENT_ID.set(id);
    }
}

/// Refreshes `CURRENT_ID` from the top live entry on `CURRENT`.
fn refresh_current_id() {
    let id = CURRENT
        .try_with(|c| {
            c.borrow()
                .iter()
                .rev()
                .find_map(|h| h.0.upgrade().map(|inner| inner.id))
                .unwrap_or(0)
        })
        .unwrap_or(0);
    current_id_set(id);
}

#[inline]
fn is_local_descriptor_filter(filter: i16) -> bool {
    filter == libc::EVFILT_READ || filter == libc::EVFILT_WRITE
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

/// Number of events dequeued per `kevent64` call.
const EVENT_BATCH: usize = 256;

#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) queue: OwnedFd,
    pub(crate) portable: PortableWaits,
    permit: ParkPermit,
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
    #[inline]
    pub(crate) fn is_current(&self) -> bool {
        current_id_get() == self.id
    }

    pub(crate) fn queue(&self) -> &OwnedFd {
        &self.shared.queue
    }

    pub(crate) fn flush_local(&self) {
        self.waits.flush(self.queue(), |error| {
            self.ready.borrow_mut().push_back(Ok(error));
        });
    }

    fn finish_arms(&self) {
        if self.waits.has_staged() {
            self.flush_local();
        }
    }

    fn timer_due(&self) -> bool {
        self.timers
            .window()
            .is_some_and(|window| window.earliest() <= now())
    }

    #[inline]
    fn has_kernel_filters(&self) -> bool {
        self.waits.has_installed_filters()
            || self.shared.portable.has_pending()
            || self.deadline_wake.set.get().is_some()
    }

    fn has_ready_work(&self) -> bool {
        // Fired notifications are for the caller to take, not work for the
        // next park. In particular, the executor need never read timer_fired.
        !self.ready.borrow().is_empty() || self.shared.permit.is_notified() || self.timer_due()
    }

    /// Polls or waits on the kqueue, piggybacking any staged local filter
    /// changes and an optional native timer change onto the same `kevent64`
    /// call.
    fn wait_events<'a>(
        &self,
        timeout: Option<Duration>,
        timer_change: Option<(Event, Option<Window>)>,
        buf: &'a mut [MaybeUninit<Event>; EVENT_BATCH],
    ) -> io::Result<&'a [Event]> {
        if !self.waits.has_staged() && timer_change.is_none() {
            return sys::wait_with_changes(self.queue(), &[], buf, timeout);
        }
        let mut change_buf = [MaybeUninit::<Event>::uninit(); ADD_BATCH + 1];
        let mut count = self.waits.take_staged(&mut change_buf);
        if let Some((event, _)) = timer_change {
            change_buf[count].write(event);
            count += 1;
        }
        // SAFETY: `take_staged` and the optional timer change initialized the
        // first `count` entries of `change_buf`.
        let changes = unsafe { change_buf[..count].assume_init_ref() };
        let events = sys::wait_with_changes(self.queue(), changes, buf, timeout)?;
        if let Some((_, target_window)) = timer_change {
            self.deadline_wake.set.set(target_window);
        }
        Ok(events)
    }

    /// Buffers raw events from `kevent64` into `self.ready`, applying the
    /// engine's timer and error filtering. Returns how many items were queued.
    fn push_events(&self, events: &[Event]) -> usize {
        let mut ready = None;
        let mut pushed = 0;
        let mut push = |item: io::Result<Event>| {
            ready
                .get_or_insert_with(|| self.ready.borrow_mut())
                .push_back(item);
            pushed += 1;
        };
        for &event in events {
            if event.filter == libc::EVFILT_TIMER {
                if event.flags & libc::EV_ERROR != 0 {
                    // Stopping a timer that already fired reports ENOENT.
                    if event.data != i64::from(libc::ENOENT) {
                        self.deadline_wake.set.set(None);
                        push(Err(io::Error::from_raw_os_error(event.data as i32)));
                    }
                } else {
                    // The queue's timer fired, which a one-shot leaves unset.
                    // Only the clock can say which current alarms are due.
                    self.deadline_wake.set.set(None);
                }
            } else if event.filter == libc::EVFILT_USER && event.udata & PORTABLE == 0 {
                if event.flags & libc::EV_ERROR != 0 {
                    push(Err(io::Error::from_raw_os_error(event.data as i32)));
                }
            } else if event.udata & PORTABLE == 0 && event.flags & libc::EV_ERROR != 0 {
                if event.data == 0 {
                    continue;
                }
                if is_local_descriptor_filter(event.filter) {
                    push(Ok(event));
                } else {
                    push(Err(io::Error::from_raw_os_error(event.data as i32)));
                }
            } else {
                push(Ok(event));
            }
        }
        pushed
    }

    /// Probes the kqueue without delivering events, buffering any results in
    /// `self.ready` for a later turn.
    fn receive(&self, timeout: Option<Duration>) {
        let mut events = [MaybeUninit::uninit(); EVENT_BATCH];
        match self.wait_events(timeout, None, &mut events) {
            Ok(events) => {
                let _ = self.push_events(events);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
            Err(e) => self.ready.borrow_mut().push_back(Err(e)),
        }
    }

    /// Delivers a batch of raw `kevent64` events directly from the stack
    /// buffer, avoiding `self.ready` for local task wakes. Before invoking any
    /// foreign or portable waker (or returning an error), remaining events are
    /// buffered into `self.ready` so re-entrant turns cannot miss them.
    /// Returns `Ok(true)` if any deliverable event was handled.
    fn dispatch_slice(&self, events: &[Event], mut consume_notified: bool) -> io::Result<bool> {
        let mut began = false;
        let begin = |this: &Self, began: &mut bool, consume: &mut bool| {
            if !*began {
                *began = true;
                if *consume {
                    *consume = false;
                    this.shared.permit.consume_notified();
                }
                this.timers.fire_due(now);
            }
        };

        for (index, &event) in events.iter().enumerate() {
            if event.filter == libc::EVFILT_TIMER {
                if event.flags & libc::EV_ERROR != 0 {
                    // Stopping a timer that already fired reports ENOENT.
                    if event.data != i64::from(libc::ENOENT) {
                        self.deadline_wake.set.set(None);
                        begin(self, &mut began, &mut consume_notified);
                        let _ = self.push_events(&events[index + 1..]);
                        return Err(io::Error::from_raw_os_error(event.data as i32));
                    }
                } else {
                    self.deadline_wake.set.set(None);
                    if began {
                        self.timers.fire_due(now);
                    }
                }
                continue;
            }
            if event.filter == libc::EVFILT_USER && event.udata & PORTABLE == 0 {
                if event.flags & libc::EV_ERROR != 0 {
                    begin(self, &mut began, &mut consume_notified);
                    let _ = self.push_events(&events[index + 1..]);
                    return Err(io::Error::from_raw_os_error(event.data as i32));
                }
                continue;
            }
            if event.udata & PORTABLE == 0 && event.flags & libc::EV_ERROR != 0 && event.data == 0 {
                continue;
            }
            begin(self, &mut began, &mut consume_notified);
            if event.udata & PORTABLE == 0
                && event.flags & libc::EV_ERROR != 0
                && !is_local_descriptor_filter(event.filter)
            {
                let _ = self.push_events(&events[index + 1..]);
                return Err(io::Error::from_raw_os_error(event.data as i32));
            }
            if event.udata & PORTABLE != 0 {
                let tail = self.push_events(&events[index + 1..]);
                self.shared.portable.deliver(event);
                self.dispatch_n(tail)?;
                return Ok(true);
            }
            if let Some(foreign) = self.waits.deliver_local(event) {
                let tail = self.push_events(&events[index + 1..]);
                foreign.wake();
                self.dispatch_n(tail)?;
                return Ok(true);
            }
        }
        Ok(began)
    }

    fn turn(&self, parking: bool, until: Option<Duration>) -> io::Result<()> {
        let mut consumed = false;
        if self.ready.borrow().is_empty() {
            let mut events = [MaybeUninit::uninit(); EVENT_BATCH];
            loop {
                // A turn that does not wait, as the executor's between its
                // tasks, asks for the clock's zero, which has passed without
                // the clock being read.
                let left = if until == Some(Duration::ZERO) || self.has_ready_work() {
                    Some(Duration::ZERO)
                } else {
                    until.map(|d| d.saturating_sub(now()))
                };
                let mut blocking = left != Some(Duration::ZERO);
                if blocking && parking && !self.shared.permit.begin_park() {
                    consumed = true;
                    blocking = false;
                }
                let wait_timeout = if blocking { left } else { Some(Duration::ZERO) };
                let timer_change = if blocking { self.timer_change() } else { None };
                let waited = if blocking || self.waits.has_staged() || self.has_kernel_filters() {
                    self.wait_events(wait_timeout, timer_change, &mut events)
                } else {
                    Ok(&[][..])
                };
                let woken_by_unpark = if blocking && parking {
                    let notified = self.shared.permit.end_park();
                    if notified {
                        consumed = true;
                    }
                    notified
                } else {
                    false
                };
                match waited {
                    Ok(slice) if !slice.is_empty() => {
                        if self.dispatch_slice(slice, parking && !consumed)? {
                            return Ok(());
                        }
                    }
                    Ok(_) => (),
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
                    Err(e) => {
                        if parking && !consumed {
                            self.shared.permit.consume_notified();
                        }
                        self.timers.fire_due(now);
                        return Err(e);
                    }
                }
                // A probe that did not wait leaves nothing to wait for.
                if !blocking
                    || woken_by_unpark
                    || self.has_ready_work()
                    || until.is_some_and(|d| d <= now())
                {
                    break;
                }
                // Interrupted, timed out early, or saw only a stale event.
            }
        } else {
            self.finish_arms();
        }
        if parking && !consumed {
            self.shared.permit.consume_notified();
        }
        self.dispatch()
    }

    /// Before a blocking wait, builds a native timer change if the installed
    /// timer no longer matches the window the park needs it for.
    fn timer_change(&self) -> Option<(Event, Option<Window>)> {
        let wake = &self.deadline_wake;
        let window = self.timers.window().filter(|&window| wake.by_timer(window));
        if window == wake.set.get() {
            return None;
        }
        let event = match window {
            Some(window) => sys::timer_set_event(
                window.earliest().saturating_sub(now()),
                window.room(),
                !wake.coalesced,
            ),
            None => sys::timer_stop_event(),
        };
        Some((event, window))
    }

    #[inline]
    fn deliver(&self, event: Event) {
        if event.udata & PORTABLE != 0 {
            self.shared.portable.deliver(event);
        } else {
            self.waits.deliver(event);
        }
    }

    fn dispatch(&self) -> io::Result<()> {
        self.timers.fire_due(now);
        let batch = self.ready.borrow().len();
        self.dispatch_n(batch)
    }

    fn dispatch_n(&self, batch: usize) -> io::Result<()> {
        // Take just one event out before calling user code. A waker can run
        // another turn, which must be able to deliver the rest of the batch.
        // Don't extend this turn indefinitely if wakers also probe new I/O.
        for _ in 0..batch {
            let event = self.ready.borrow_mut().pop_front();
            let Some(event) = event else { break };
            self.deliver(event?);
        }
        Ok(())
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.shared.portable.close();
        if current_id_get() == self.id {
            refresh_current_id();
        }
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
        if inner.waits.has_pending()
            || inner.waits.has_staged()
            || inner.shared.portable.has_pending()
        {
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
        if inner.has_ready_work() {
            inner.finish_arms();
            return true;
        }
        if inner.waits.has_staged() || inner.has_kernel_filters() {
            inner.receive(Some(Duration::ZERO));
        }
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
        current_id_set(self.inner.id);
        Entered(entry)
    }

    #[inline]
    unsafe fn set_local_waker(&self, local: LocalWaker) {
        self.inner.waits.set_local(local);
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
                    permit: ParkPermit::new(),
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

    /// Whether a live engine is currently entered on this thread.
    #[inline]
    pub fn has_current() -> bool {
        current_id_get() != 0
    }

    /// The live engine most recently entered on this thread, without cloning
    /// an intermediate weak handle.
    #[inline]
    pub(crate) fn current_engine() -> Option<Rc<Inner>> {
        if current_id_get() == 0 {
            return None;
        }
        CURRENT
            .try_with(|c| c.borrow().iter().rev().find_map(|h| h.0.upgrade()))
            .ok()
            .flatten()
    }

    #[inline]
    pub(crate) fn is_current(&self) -> bool {
        let current = current_id_get();
        if current == 0 {
            return false;
        }
        self.0.upgrade().is_some_and(|inner| inner.id == current)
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
        refresh_current_id();
    }
}

/// A sticky wake from any thread. Does nothing after engine shutdown.
#[derive(Clone, Debug)]
pub struct Unparker(SyncWeak<Shared>);

impl Unpark for Unparker {
    fn unpark(&self) {
        if let Some(shared) = self.0.upgrade() {
            shared.permit.unpark(|| {
                // Keep the queue open across the syscall, even if the engine
                // concurrently exits.
                sys::trigger(&shared.queue)
                    .expect("failed to trigger an installed kqueue user event");
            });
        }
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
    /// A write filter left installed would report every acknowledgement of
    /// a send, so a write's fires once.
    pub(crate) const WRITE_ONCE: bool = true;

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
        let flags = libc::EV_ADD | libc::EV_ONESHOT;
        let add = sys::descriptor(fd.as_raw_fd(), interest, flags, ticket);
        sys::change(&self.queue, add)
    }

    #[inline]
    pub(crate) fn disarm_once(
        &self,
        fd: BorrowedFd<'_>,
        interest: Interest,
        ticket: u64,
        fired: bool,
    ) {
        // A one-shot filter that has fired is in the queue no more.
        if !fired {
            let delete = sys::descriptor(fd.as_raw_fd(), interest, libc::EV_DELETE, ticket);
            let _ = sys::change(&self.queue, delete);
        }
    }

    /// A filter to each direction, whatever the other has: a read's stays,
    /// edge-triggered, and a write's fires once.
    #[inline]
    pub(crate) fn watch(
        &self,
        fd: RawFd,
        interest: Interest,
        ticket: u64,
        _other: bool,
    ) -> io::Result<()> {
        let flags = match interest {
            Interest::Readable => libc::EV_ADD | libc::EV_CLEAR,
            Interest::Writable => libc::EV_ADD | libc::EV_ONESHOT,
        };
        sys::change(&self.queue, sys::descriptor(fd, interest, flags, ticket))
    }

    #[inline]
    pub(crate) fn unwatch(&self, fd: RawFd, ticket: u64, read: bool, write: bool) {
        if read {
            let delete = sys::descriptor(fd, Interest::Readable, libc::EV_DELETE, ticket);
            let _ = sys::change(&self.queue, delete);
        }
        if write {
            let delete = sys::descriptor(fd, Interest::Writable, libc::EV_DELETE, ticket);
            let _ = sys::change(&self.queue, delete);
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

        let before = sys::CHANGE_CALLS.get();
        engine.unparker().unpark();
        // Unparking an awake engine records the sticky permit without a syscall.
        assert_eq!(sys::CHANGE_CALLS.get(), before);
        // Trigger EVFILT_USER directly as a probe spy: a receive, even a
        // zero-timeout probe, would take this EV_CLEAR event.
        sys::trigger(engine.inner.queue())?;
        engine.wake_at(Duration::ZERO)?;
        engine.set_wheel_wake(Some(Window::new(Duration::ZERO, Duration::ZERO)))?;
        engine.turn_while_busy()?;
        assert!(engine.timer_fired());
        assert!(engine.wheel_fired());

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
