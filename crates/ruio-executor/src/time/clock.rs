//! A runtime's clock: the system's, until a test pauses it.
//!
//! A runtime's timers measure its clock, which reads [`Instant`]s. Left
//! alone it reads what `Instant::now()` does, and whatever asks it the time
//! learns as much from one flag ([`PAUSED`]), which no clock of the
//! process has set: a program that never pauses a clock pays a load of the
//! flag where it read the system's clock before, and takes no lock.
//!
//! A paused clock stands still. It moves when it is told to
//! ([`Clock::advance`]) and, where its runtime would otherwise sleep until
//! a timer is due, on to that timer ([`Clock::advance_to`]), unless work
//! under way holds it ([`Hold`]); see [`pause`]. Resumed, it runs again
//! from where it stood, and so stays as far ahead of the system's clock as
//! it was moved, less the time it stood still.
//!
//! The wheel counts its ticks on this clock, whatever the clock has been
//! through, and knows nothing of pauses. Only the engine, which wakes the
//! runtime for the wheel at a time of the system's, is told that time by
//! the clock ([`Clock::on_engine`]).

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, Weak};
use std::time::Duration;

use ruio_engine::Window;

use super::{GRAIN_MAX, Instant, TICK_NANOS, later};
use crate::facade::{Mutex, MutexGuard};
use crate::scheduler::Shared;
use crate::{OUTSIDE, context};

/// Whether any clock of the process has ever been paused. Until one has,
/// every clock is the system's, and what asks the time learns that here,
/// with no lock to take and no runtime to find. It is the standard
/// library's flag whatever the build, as a static's primitives are.
static PAUSED: AtomicBool = AtomicBool::new(false);

#[inline]
fn paused_once() -> bool {
    // Relaxed: the flag says only where to look. What a clock reads is
    // behind its lock.
    PAUSED.load(Ordering::Relaxed)
}

/// A runtime's clock; see the [module](self).
pub(crate) struct Clock {
    /// The clock's first reading, which the wheel's ticks count from.
    origin: Instant,
    state: Mutex<State>,
}

struct State {
    /// What the clock read as it last started, stopped or was moved.
    base: Instant,
    /// What the system's clock read as this one started running from
    /// `base`, which it has run on from since; `None` while it is paused,
    /// and reads `base`.
    since: Option<Instant>,
    /// How many [`Hold`]s keep the clock, while it is paused, from moving
    /// on to a timer.
    held: usize,
}

impl State {
    fn now(&self) -> Instant {
        match self.since {
            Some(since) => later(self.base, since.elapsed()),
            None => self.base,
        }
    }
}

impl Clock {
    /// A clock that first reads `origin`, the system's time then, and runs
    /// on from there unless it starts `paused`.
    pub(crate) fn new(origin: Instant, paused: bool) -> Self {
        if paused {
            PAUSED.store(true, Ordering::Relaxed);
        }
        Self {
            origin,
            state: Mutex::new(State {
                base: origin,
                since: (!paused).then_some(origin),
                held: 0,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The time, from any thread.
    #[inline]
    pub(crate) fn now(&self) -> Instant {
        if !paused_once() {
            return Instant::now();
        }
        self.read()
    }

    /// What the clock reads once a clock has been paused, which may be this
    /// one.
    #[cold]
    fn read(&self) -> Instant {
        self.lock().now()
    }

    /// Whether the clock stands still.
    #[inline]
    pub(crate) fn is_paused(&self) -> bool {
        paused_once() && self.lock().since.is_none()
    }

    /// Stops the clock, on a whole number of the wheel's coarsest grains
    /// after its first tick: the first at or after the time, so that the
    /// clock has not gone back. Timers a whole number of those grains away,
    /// which is to say of milliseconds, then fire on ticks that are their
    /// deadlines, and not the first after them. Returns whether the clock
    /// was running.
    pub(crate) fn pause(&self) -> bool {
        let mut state = self.lock();
        if state.since.is_none() {
            return false;
        }
        PAUSED.store(true, Ordering::Relaxed);
        let run = state.now().saturating_duration_since(self.origin);
        let grain = u128::from(TICK_NANOS * GRAIN_MAX);
        let whole = Duration::from_nanos_u128(run.as_nanos().next_multiple_of(grain));
        state.base = later(self.origin, whole);
        state.since = None;
        true
    }

    /// Has a paused clock run again, from what it reads. Returns whether it
    /// was paused.
    pub(crate) fn resume(&self) -> bool {
        let mut state = self.lock();
        if state.since.is_some() {
            return false;
        }
        state.since = Some(Instant::now());
        true
    }

    /// Moves a paused clock on by `duration`, or by a century if that is
    /// more than an `Instant` can hold. Returns whether it was paused.
    pub(crate) fn advance(&self, duration: Duration) -> bool {
        let mut state = self.lock();
        if state.since.is_some() {
            return false;
        }
        state.base = later(state.base, duration);
        true
    }

    /// Moves a paused clock that nothing holds on to `deadline`, unless it
    /// has passed it. Returns whether the clock was paused, and free to
    /// move.
    pub(crate) fn advance_to(&self, deadline: Instant) -> bool {
        let mut state = self.lock();
        if state.since.is_some() || state.held != 0 {
            return false;
        }
        state.base = state.base.max(deadline);
        true
    }

    /// When the engine is to wake for the wheel: `window` as it would be
    /// were this the system's clock, moved by as much as this clock is off
    /// it; or never, while the clock is paused, and reaches no deadline by
    /// waiting.
    #[inline]
    pub(crate) fn on_engine(&self, window: Option<Window>) -> Option<Window> {
        if !paused_once() {
            return window;
        }
        self.off_system(window)
    }

    /// What [`on_engine`](Self::on_engine) makes of `window` once a clock
    /// has been paused, which may be this one.
    #[cold]
    fn off_system(&self, window: Option<Window>) -> Option<Window> {
        let state = self.lock();
        let since = state.since?;
        // A deadline the clock is past by more than the engine's clock
        // reads is due, as its time zero is.
        let on_system = |at: Duration| match state.base.checked_duration_since(since) {
            Some(ahead) => at.saturating_sub(ahead),
            None => at.saturating_add(since - state.base),
        };
        window.map(|window| Window::new(on_system(window.earliest()), on_system(window.latest())))
    }
}

/// The time on the clock of the thread's runtime, which the runtime's
/// timers measure: the system's, [`Instant::now`], unless the clock has
/// been [paused](pause). Outside a runtime it is the system's.
///
/// [`sleep`](super::sleep), [`timeout`](super::timeout) and
/// [`interval`](super::interval) count from this reading, and a deadline
/// given to [`sleep_until`](super::sleep_until) is an instant of this
/// clock. `Instant::now()` and [`Instant::elapsed`] read the system's clock
/// whatever a runtime's reads, so code that is to run under a paused clock
/// takes its deadlines, and the time it has waited, from here.
///
/// ```
/// use std::time::Duration;
///
/// use ruio_executor::time::{self, sleep};
///
/// # let runtime = ruio_executor::Runtime::builder().start_paused(true).build()?;
/// # runtime.block_on(async {
/// let start = time::now();
/// sleep(Duration::from_secs(3600)).await;
/// assert_eq!(time::now() - start, Duration::from_secs(3600));
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
#[inline]
pub fn now() -> Instant {
    if !paused_once() {
        return Instant::now();
    }
    current()
}

/// What [`now`] reads once a clock has been paused, which may be the
/// thread's runtime's.
#[cold]
fn current() -> Instant {
    context::with_current(|scheduler| scheduler.shared().time.read()).unwrap_or_else(Instant::now)
}

/// The time on the clock of the runtime `owner` names, from any thread, or
/// on the system's if the runtime has gone.
#[inline]
pub(crate) fn now_on(owner: &Weak<Shared>) -> Instant {
    if !paused_once() {
        return Instant::now();
    }
    read_on(owner)
}

/// What [`now_on`] reads once a clock has been paused, which may be the
/// owner's.
#[cold]
fn read_on(owner: &Weak<Shared>) -> Instant {
    owner
        .upgrade()
        .map_or_else(Instant::now, |shared| shared.time.read())
}

/// Keeps the clock of a runtime from moving on to a timer while it is
/// paused; see [`hold`], which makes one.
#[must_use = "the clock is held only until the hold is dropped"]
pub struct Hold {
    shared: Arc<Shared>,
}

impl Hold {
    /// A hold on the clock of the thread's runtime, if the thread is inside
    /// one.
    pub(crate) fn new() -> Option<Self> {
        context::with_current(|scheduler| {
            let shared = Arc::clone(scheduler.shared());
            shared.time.lock().held += 1;
            Self { shared }
        })
    }

    /// A hold for a job that a task gives another thread, as [`Hold::new`]
    /// makes one, once a clock of the process has been paused: jobs are
    /// spawned too often to count for clocks that never are.
    #[cfg(not(ruio_single_threaded))]
    pub(crate) fn for_job() -> Option<Self> {
        if paused_once() { Self::new() } else { None }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let free = {
            let mut state = self.shared.time.lock();
            state.held -= 1;
            state.held == 0 && state.since.is_none()
        };
        // The runtime may be parked with timers in its wheel, which the
        // clock was not free to move on to.
        if free {
            self.shared.notify();
        }
    }
}

impl fmt::Debug for Hold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Hold").finish_non_exhaustive()
    }
}

/// Holds the clock of the thread's runtime while the returned [`Hold`]
/// lives: paused, the clock then moves only as [`advance`] moves it, and
/// not on to a timer as the runtime runs out of work, which sleeps until
/// something else gives it some.
///
/// A test holds the clock across a wait that only real time ends, so that
/// no time passes on the clock meanwhile: a reply from another thread or
/// process, or an operation that the kernel takes its time over, as it
/// does over a file's on io_uring. Without the hold the clock moves on to
/// the next timer while the reply is on its way, and a timeout around the
/// wait runs out. It also serves a test that is to move the clock by hand
/// alone.
///
/// The blocking pool holds the clock so for every job that a task of the
/// runtime gives it, `spawn_blocking`'s and those that ruio's own I/O runs
/// there, until the job is over, once any clock of the process has been
/// paused: a job spawned before that holds none.
///
/// A hold is `Send`, and may be dropped on another thread. While one
/// lives, a task that waits for a timer of the paused clock waits until
/// the clock is advanced, or the hold dropped.
///
/// ```
/// use std::thread;
/// use std::time::Duration;
///
/// use ruio_executor::sync::oneshot;
/// use ruio_executor::time::{self, timeout};
///
/// # let runtime = ruio_executor::Runtime::builder().start_paused(true).build()?;
/// # runtime.block_on(async {
/// let (reply, replied) = oneshot::channel();
/// thread::spawn(move || {
///     thread::sleep(Duration::from_millis(10));
///     let _ = reply.send("pong");
/// });
/// let start = time::now();
/// let held = time::hold();
/// // The reply takes ten milliseconds to come, and none of the clock's.
/// let reply = timeout(Duration::from_millis(1), replied).await;
/// assert_eq!(reply, Ok(Ok("pong")));
/// assert_eq!(time::now(), start);
/// drop(held);
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// # Panics
///
/// If the thread is not inside a runtime.
#[track_caller]
pub fn hold() -> Hold {
    Hold::new().expect(OUTSIDE)
}

/// Pauses the clock of the thread's runtime, for a test whose waits are to
/// take no time: from then on [`now`] reads the instant the clock was paused
/// at, until the clock is moved.
///
/// A paused clock moves in two ways. [`advance`] moves it on by hand. And
/// whenever the runtime has no task to run and its engine no event for one,
/// where it would otherwise sleep until its next timer is due, the clock
/// moves on to that timer's deadline, and the timer fires. So a task that
/// sleeps for an hour is woken at once, an hour later by the clock; timers
/// fire in the order of their deadlines, each with the clock at its own;
/// and no time passes while any task has something to do. With no timer to
/// move on to, the runtime sleeps, as ever, until something else wakes a
/// task.
///
/// The clock moves on the ticks of the runtime's timers. Pausing rounds it
/// up to a whole millisecond of theirs, so that a wait of whole
/// milliseconds ends on the instant it names; any other ends when its timer
/// fires, under a millisecond late, as it does while the clock runs.
///
/// What is paused is this runtime's clock, as its timers and [`now`] read
/// it. The system's clock runs on, and with it what reads that:
/// `Instant::now()`, the kernel's own timeouts, such as the one an
/// operation is given on io_uring, and every other runtime, each of which
/// has a clock of its own. Nor does the clock wait for what only real time
/// brings: a reply from another thread or process is still on its way when
/// the runtime runs out of work, so a timeout around the wait for it runs
/// out first, however soon the reply would have come, unless the test
/// [holds](hold) the clock for it, as the blocking pool does for its jobs.
///
/// [`Builder::start_paused`](crate::Builder::start_paused) builds a runtime
/// whose clock is paused from the start, and [`resume`] has a paused clock
/// run again.
///
/// ```
/// use std::future::pending;
/// use std::time::Duration;
///
/// use ruio_executor::time::{self, timeout};
///
/// # ruio_executor::Runtime::new()?.block_on(async {
/// time::pause();
/// let start = time::now();
/// // No reply comes, and the half minute is over at once.
/// let reply = timeout(Duration::from_secs(30), pending::<()>()).await;
/// assert!(reply.is_err());
/// assert_eq!(time::now() - start, Duration::from_secs(30));
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// # Panics
///
/// If the thread is not inside a runtime, or the runtime's clock is paused
/// already.
#[track_caller]
pub fn pause() {
    assert!(
        set_clock(Clock::pause),
        "the runtime's clock is paused already"
    );
}

/// Has the paused clock of the thread's runtime run again, from the instant
/// it reads: it stays ahead of the system's clock by what it was moved
/// while paused, less the time it stood still.
///
/// # Panics
///
/// If the thread is not inside a runtime, or the runtime's clock is not
/// paused.
#[track_caller]
pub fn resume() {
    assert!(
        set_clock(Clock::resume),
        "the runtime's clock is not paused"
    );
}

/// Moves the paused clock of the thread's runtime on by `duration`, or by a
/// century if that is more than an [`Instant`] can hold, fires the timers
/// due by then, and yields, for the tasks they woke to run.
///
/// The clock moves in one step. Every timer due within `duration` fires at
/// once, with the clock at the end of it already, and a task that sleeps
/// again as it wakes counts from there. To have the timers of a stretch of
/// time fire in order, each at its own instant, [`sleep`](super::sleep) for
/// the stretch instead: the clock then moves from timer to timer; see
/// [`pause`].
///
/// ```
/// use std::time::Duration;
///
/// use ruio_executor::time::{self, sleep};
///
/// # let runtime = ruio_executor::Runtime::builder().start_paused(true).build()?;
/// # runtime.block_on(async {
/// let nap = ruio_executor::spawn(sleep(Duration::from_secs(60)));
/// time::advance(Duration::from_secs(59)).await;
/// assert!(!nap.is_finished());
/// time::advance(Duration::from_secs(1)).await;
/// assert!(nap.is_finished());
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// # Panics
///
/// When first polled, if the thread is not inside a runtime, or the
/// runtime's clock is not paused.
pub async fn advance(duration: Duration) {
    assert!(
        set_clock(|clock| clock.advance(duration)),
        "the runtime's clock is not paused"
    );
    crate::yield_now().await;
}

/// Changes the clock of the thread's runtime as `change` does, and returns
/// what it does: whether the clock was in a state to be changed so.
#[track_caller]
fn set_clock(change: impl FnOnce(&Clock) -> bool) -> bool {
    context::with_current(|scheduler| scheduler.set_clock(change)).expect(OUTSIDE)
}

#[cfg(all(test, not(ruio_loom)))]
mod tests {
    use std::thread;

    use super::*;

    /// The time the engine is told for a deadline, ten hours on its clock.
    fn told(clock: &Clock) -> Option<Duration> {
        let at = Duration::from_secs(36_000);
        clock
            .on_engine(Some(Window::new(at, at)))
            .map(Window::earliest)
    }

    #[test]
    fn the_engine_is_told_a_deadline_by_as_much_as_the_clock_is_off_the_systems() {
        let hour = Duration::from_secs(3600);
        let at = hour * 10;
        let clock = Clock::new(Instant::now(), false);
        assert_eq!(told(&clock), Some(at));

        assert!(clock.pause());
        assert_eq!(
            told(&clock),
            None,
            "no wait reaches a paused clock's deadline"
        );
        // Behind the system's clock, by the time it stands still.
        let stood = clock.now();
        thread::sleep(Duration::from_millis(2));
        let before = Instant::now();
        assert!(clock.resume());
        let after = Instant::now();
        let behind = told(&clock).unwrap();
        assert!(behind >= at + (before - stood), "{behind:?}");
        assert!(behind <= at + (after - stood), "{behind:?}");

        // Ahead of it, by the hour it is moved on, less that time.
        assert!(clock.pause());
        let stood = clock.now();
        assert!(clock.advance(hour));
        let before = Instant::now();
        assert!(clock.resume());
        let after = Instant::now();
        let ahead = told(&clock).unwrap();
        assert!(ahead >= at - (stood + hour - before), "{ahead:?}");
        assert!(ahead <= at - (stood + hour - after), "{ahead:?}");
    }
}
