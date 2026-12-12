//! The contract between ruio's executor and the I/O engine it runs on.
//!
//! An engine is a thread's source of events: io_uring's ring on Linux,
//! kqueue on macOS, iOS and watchOS or an I/O completion port on Windows by
//! default. The executor runs the ready tasks, and when none is, parks on
//! its engine ([`Engine::park`]) until an operation completes, the engine's
//! timer is due, or another thread [unparks](Unpark::unpark) it. The engine
//! wakes the tasks whose operations completed through the wakers they were
//! polled with, so it needs nothing of the executor but those.
//!
//! The executor reaches its engine only through [`Engine`], [`Build`] and
//! [`Unpark`], so another engine plugs in by implementing them. One engine
//! is chosen when a program is built, never at run time: the executor
//! names it by its type and calls it through these traits statically, so
//! that an engine pays nothing for the others being possible, no dynamic
//! dispatch, wrapper or field. What only one engine can do, such as
//! io_uring's registered files, stays that engine's own API, outside the
//! contract.
//!
//! [`LocalWaker`] lets an engine hold the wakers of the executor's tasks
//! by a reference the executor counts itself, rather than by a clone.
//!
//! [`Window`] and [`roundest`] serve an engine that arms its timer for the
//! windows [`Engine::wake_between`] gives, within which a wake may come.
//!
//! [`park`] has the smallest engine that keeps the contract, which runs no
//! I/O, for the systems ruio has no I/O engine for yet; [`conformance`]
//! checks an engine against the contract, for the engine's own tests.

pub mod conformance;
mod fast_tls;
pub mod park;
mod permit;
mod sync;
mod wake;

use std::fmt;
use std::io;
use std::task::RawWakerVTable;
use std::time::Duration;

pub use fast_tls::{Backing, FastPtr};
pub use permit::ParkPermit;
pub use wake::WakeTimers;

/// A thread's I/O engine, as the executor running on the thread drives it.
///
/// An engine belongs to the thread that made it. Its operations, which the
/// engine's own API starts, complete as the engine is turned, by
/// [`submit`](Engine::submit), [`turn_while_busy`](Engine::turn_while_busy)
/// or [`park`](Engine::park), which wake the tasks that polled them.
///
/// An error from a turn means that the engine has lost events, so that the
/// tasks waiting for them may never be woken; the executor gives up on the
/// runtime then.
pub trait Engine: Sized + 'static {
    /// Configures and creates the engine.
    type Builder: Build<Engine = Self>;

    /// Wakes the engine from any thread.
    type Unparker: Unpark;

    /// Keeps the engine the thread's current one until dropped; see
    /// [`Engine::enter`].
    type Entered;

    /// Whether a thread may poll [`has_work`](Engine::has_work) in a loop
    /// before it parks, as an executor that spins does: true for an engine
    /// whose look costs less than the wake it saves, as one that finds its
    /// work in memory the system writes, false for one on which spinning
    /// was measured a loss, as kqueue, each of whose looks is a system
    /// call. epoll's is one too, and spinning on it pays.
    const SPINS: bool = true;

    /// A number that identifies the engine among every one of its kind the
    /// process has had.
    fn id(&self) -> u64;

    /// The time on the clock that [`wake_at`](Engine::wake_at) takes
    /// deadlines on: a monotonic clock, as the time since a point of its
    /// own.
    fn monotonic_now() -> Duration;

    /// Starts the operations queued, and delivers the events that are ready,
    /// without waiting for more.
    ///
    /// # Errors
    ///
    /// If the engine cannot start what is queued or has lost events.
    fn submit(&self) -> io::Result<()>;

    /// A nonblocking turn between batches of runnable tasks. This starts
    /// queued operations and services deadlines as [`submit`](Self::submit)
    /// does. An engine may space out probes for new completions over a
    /// bounded number of these turns; I/O must progress even if the
    /// executor never parks. Use `submit` for an immediate probe.
    ///
    /// # Errors
    ///
    /// As for [`submit`](Self::submit).
    #[inline]
    fn turn_while_busy(&self) -> io::Result<()> {
        self.submit()
    }

    /// Whether a [`park`](Engine::park) would return at once: events are
    /// ready, or an [`Unpark`] has been used since the last park. A thread
    /// that would rather not sleep polls this before it parks.
    fn has_work(&self) -> bool;

    /// Starts the operations queued, waits until an event is ready, an
    /// [`Unpark`] is used, the timer [`wake_at`](Engine::wake_at) armed is
    /// due, or `timeout` passes, and delivers the events.
    ///
    /// An unpark since the last park makes this return without waiting;
    /// several make it return once.
    ///
    /// # Errors
    ///
    /// As for [`Engine::submit`]. Timing out is not an error.
    fn park(&self, timeout: Option<Duration>) -> io::Result<()>;

    /// Makes sure the engine wakes by `deadline`, a time on the clock of
    /// [`monotonic_now`](Engine::monotonic_now): a park returns by then
    /// however long it would have waited, and
    /// [`timer_fired`](Engine::timer_fired) then says so.
    ///
    /// The engine has one such timer. A deadline earlier than the one it is
    /// armed for moves it; a later one may change nothing, as waking early
    /// does no harm. The executor arms it for its earliest timer, which
    /// spares each park a timeout of its own.
    ///
    /// # Errors
    ///
    /// As for [`Engine::submit`], if arming the timer needs a submission
    /// that fails.
    fn wake_at(&self, deadline: Duration) -> io::Result<()>;

    /// Makes sure the engine wakes between `earliest` and `latest`, times on
    /// the clock of [`monotonic_now`](Engine::monotonic_now), as
    /// [`wake_at`](Engine::wake_at) does by `earliest`, but free to put the
    /// wake off until `latest`: so that the system can wake the thread for
    /// it together with other work due by then, the program's own or other
    /// programs', and wake it less often. A park returns within the window
    /// however long it would have waited, and
    /// [`timer_fired`](Engine::timer_fired) then says so.
    ///
    /// An engine may put the wake off past `latest` only by as long as the
    /// system puts off the thread's own timers, as it would the timeout of
    /// a wait of the thread's: by a Linux thread's timer slack, say, or as
    /// far as macOS gathers the timers of a thread of the utility class.
    ///
    /// The window arms the timer `wake_at` arms, which takes the earliest
    /// start and the earliest end of those it has been given since it last
    /// fired; `wake_at` gives a window with no room. A `latest` before
    /// `earliest` counts as `earliest`. An engine whose system cannot choose
    /// when to wake within the window wakes at its [`roundest`] time, as
    /// this does unless the engine overrides it: the engines of a process,
    /// on their own threads and one clock, then wake together for windows
    /// that share that time, and each for every timer due by then.
    ///
    /// # Errors
    ///
    /// As for [`Engine::wake_at`].
    #[inline]
    fn wake_between(&self, earliest: Duration, latest: Duration) -> io::Result<()> {
        self.wake_at(roundest(earliest, latest))
    }

    /// Whether the timer [`wake_at`](Engine::wake_at) armed has fired since
    /// this was last asked. Asking clears it.
    fn timer_fired(&self) -> bool;

    /// Publishes the executor's current wheel window. Unlike a
    /// [`wake_between`](Self::wake_between) request, this is a snapshot:
    /// a later window supersedes an earlier one, and `None` withdraws it.
    /// It must not postpone or withdraw a public wake request. The
    /// executor republishes after [`wheel_fired`](Self::wheel_fired).
    ///
    /// Engines may conservatively wake for a superseded snapshot. The
    /// default uses the public alarm for both purposes; override both
    /// methods to let an idle thread sleep through obsolete deadlines.
    ///
    /// # Errors
    ///
    /// As for [`wake_between`](Self::wake_between).
    #[inline]
    fn set_wheel_wake(&self, window: Option<Window>) -> io::Result<()> {
        match window {
            Some(window) => self.wake_between(window.earliest(), window.latest()),
            None => Ok(()),
        }
    }

    /// Takes the notification that the wheel may have timers due. An
    /// engine with a separate wheel alarm leaves [`timer_fired`](Self::timer_fired)
    /// for the caller that armed the public timer.
    #[inline]
    fn wheel_fired(&self) -> bool {
        self.timer_fired()
    }

    /// A handle that wakes this engine from any thread.
    fn unparker(&self) -> Self::Unparker;

    /// Makes this the thread's current engine until the guard is dropped,
    /// for what is made or first polled on the thread without being handed
    /// an engine to find this one. A runtime enters its engine while it runs.
    /// Guards nest: dropping one makes current again the engine that was
    /// before it.
    fn enter(&self) -> Self::Entered;

    /// Holds the wakers `local` describes, those of the executor on this
    /// thread, by a reference the executor counts rather than by a clone;
    /// see [`LocalWaker`]. An engine that holds no wakers, or clones those
    /// it holds, leaves this as it is, which ignores `local`.
    ///
    /// # Safety
    ///
    /// Every waker with `local.vtable` that reaches this engine must name a
    /// live task. `local.retain` must return `true` only if `local.release`,
    /// `local.wake` and `local.wake_release` may then use the task from this
    /// thread, and must then keep it alive until the matching
    /// `local.release` or `local.wake_release`; `local.wake` must wake it as
    /// `Waker::wake_by_ref` would, and `local.wake_release` as `local.wake`
    /// and then `local.release` would, without using this engine.
    #[inline]
    unsafe fn set_local_waker(&self, local: LocalWaker) {
        let _ = local;
    }
}

/// Configures and creates an [`Engine`].
pub trait Build: Clone + fmt::Debug + Default {
    /// The engine this builds.
    type Engine: Engine<Builder = Self>;

    /// Sets how long dropping the engine waits for the operations still in
    /// flight, which the drop cancels, to finish, before it leaks the
    /// memory the system may still use.
    #[must_use]
    fn shutdown_timeout(self, timeout: Duration) -> Self;

    /// Creates the engine, on the calling thread.
    ///
    /// # Errors
    ///
    /// If the system cannot give the engine what it needs, or has no such
    /// engine.
    fn build(&self) -> io::Result<Self::Engine>;
}

/// Wakes a parked [`Engine`] from any thread.
///
/// [`unpark`](Unpark::unpark) makes the engine's current
/// [`park`](Engine::park) return or, if it is not parked, its next one.
/// Unparks do not add up: several before a park make it return once.
pub trait Unpark: Clone + fmt::Debug + Send + Sync + 'static {
    /// Wakes the engine, or makes its next park return at once. Does
    /// nothing once the engine is gone.
    fn unpark(&self);
}

/// How an engine holds the wakers of one executor's tasks, which run on
/// the engine's thread: by a reference the executor counts itself, without
/// atomic operations, where any other waker is cloned.
///
/// An executor gives its engine one with
/// [`Engine::set_local_waker`]. The engine recognises the executor's wakers
/// by their `vtable`, and asks `retain` whether it may hold each by
/// reference: the executor counts a reference to a task it may count on
/// this thread, and says so, and the engine then holds the waker's `data`
/// until a `release`, waking it with `wake` meanwhile, as
/// `Waker::wake_by_ref` would. A waker of the same vtable that names a task
/// of another thread, which a waker sent there can, the executor refuses,
/// and the engine clones it. The executor so counts the engine's references
/// to a task along with its own, instead of the waker's clone and drop each
/// taking an atomic operation.
#[derive(Clone, Copy, Debug)]
pub struct LocalWaker {
    /// The vtable of the wakers to hold this way, compared by address.
    pub vtable: &'static RawWakerVTable,
    /// Counts a reference to the task a waker's `data` names, if the
    /// executor may count it on this thread, and returns whether it did.
    pub retain: unsafe fn(*const ()) -> bool,
    /// Lets go of a reference `retain` counted.
    pub release: unsafe fn(*const ()),
    /// Wakes the task a waker's `data` names, which `retain` holds.
    pub wake: unsafe fn(*const ()),
    /// Wakes the task a waker's `data` names as `wake` does, and lets go of
    /// the reference `retain` counted as `release` does, at once: as an
    /// operation completes, after which the engine holds its task no more,
    /// so that the executor can queue the task by that reference.
    pub wake_release: unsafe fn(*const ()),
}

/// The roundest time from `earliest` to `latest`, both included: the one
/// that is a multiple of the largest power of two nanoseconds. `earliest`
/// if `latest` is not after it.
///
/// Of the times in a window, the roundest is the one most likely to be in
/// other windows too, and to be the roundest of theirs: threads that each
/// wake at the roundest time of their windows, on one clock, wake together
/// wherever their windows overlap, rather than each at a time of its own.
#[must_use]
pub fn roundest(earliest: Duration, latest: Duration) -> Duration {
    let nanos = |time: Duration| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX);
    let (start, end) = (nanos(earliest), nanos(latest));
    // Zero is a multiple of every power of two.
    if end <= start || start == 0 {
        return earliest;
    }
    // The times after `start - 1` up to `end` all have the bits above the
    // highest in which those two differ, which `end` has set. Of them, only
    // `end` with the bits below it cleared is a multiple of that bit.
    let bit = 1 << (u64::BITS - 1 - ((start - 1) ^ end).leading_zeros());
    Duration::from_nanos(end & !(bit - 1))
}

/// When a wake may come: not before the window's earliest time, and by its
/// latest, which is not before it; see [`Engine::wake_between`]. An engine
/// that arms its timer for windows keeps one of these.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    earliest: Duration,
    latest: Duration,
}

impl Window {
    /// The window from `earliest` to `latest`, times on an engine's clock,
    /// which has no room if `latest` is before `earliest`.
    #[must_use]
    pub fn new(earliest: Duration, latest: Duration) -> Self {
        Self {
            earliest,
            latest: latest.max(earliest),
        }
    }

    /// The time the wake may come at first.
    #[must_use]
    pub fn earliest(self) -> Duration {
        self.earliest
    }

    /// The time the wake is to have come by.
    #[must_use]
    pub fn latest(self) -> Duration {
        self.latest
    }

    /// How long after its start the window lets the wake come.
    #[must_use]
    pub fn room(self) -> Duration {
        self.latest - self.earliest
    }

    /// The window's [`roundest`] time.
    #[must_use]
    pub fn roundest(self) -> Duration {
        roundest(self.earliest, self.latest)
    }

    /// The window of a timer armed for this window and then for `other`, as
    /// [`Engine::wake_between`] arms one: from the earlier start to the
    /// earlier end.
    #[must_use]
    pub fn and(self, other: Self) -> Self {
        Self {
            earliest: self.earliest.min(other.earliest),
            latest: self.latest.min(other.latest),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::roundest;

    #[test]
    fn the_roundest_time_is_the_multiple_of_the_largest_power_of_two_within() {
        let nanos = Duration::from_nanos;
        for start in 1..300 {
            for end in start..start + 300 {
                let rounder = |a: &u64, b: &u64| a.trailing_zeros().cmp(&b.trailing_zeros());
                let expected = (start..=end).max_by(rounder).unwrap();
                assert_eq!(roundest(nanos(start), nanos(end)), nanos(expected));
            }
        }
        assert_eq!(roundest(Duration::ZERO, nanos(7)), Duration::ZERO);
        assert_eq!(roundest(nanos(9), nanos(3)), nanos(9));
        let far = Duration::MAX;
        assert_eq!(roundest(far, far), far);
        assert_eq!(roundest(nanos(3), far), nanos(1 << 63));
    }
}
