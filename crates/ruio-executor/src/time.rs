//! Timers: waiting for a deadline, and bounding how long a future may take.
//!
//! Timers live in each runtime's timing wheel, in user space. A timer
//! fires on a tick of a sixteenth of a millisecond, or on a coarser grain
//! the further away it was armed for, up to the millisecond of a timer 8 ms
//! or more away, so that timers due close together share the runtime's
//! wake. The engine sees a single timer: how long the runtime may park
//! before the wheel's next deadline, and how much longer the tolerances of
//! the timers due then let it ([`Sleep::set_tolerance`]). Within that
//! window the engine of macOS and iOS lets the system choose when to wake
//! the thread, together with other work, and the other engines wake at its
//! roundest time, which the windows of a process's other runtimes share
//! where they overlap.
//!
//! A [`Sleep`] is `Send` and `Sync`, although its timer is in the wheel of
//! one runtime, so that it can be part of a future that must be: one given
//! to [`spawn_on`](crate::spawn_on), say, or one that a library such as
//! hyper asks of a timer. To wait *outside* a ruio runtime, use
//! [`Handle::sleep_until`](crate::Handle::sleep_until). Its [`RemoteSleep`]
//! stays on the designated runtime's wheel wherever it is polled.
//!
//! An [`Interval`] ticks at a period, for work that recurs.
//!
//! Timers measure the clock of their runtime, which [`now`] reads: the
//! system's, unless a test has [paused](pause) it, to have its waits take
//! no time and end at instants it can name.

use std::cell::{Cell, RefCell};
use std::error::Error;
use std::fmt;
use std::future::{Future, IntoFuture};
use std::io;
use std::pin::Pin;
use std::ptr::{self, NonNull};
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};
use std::time::Duration;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod instant;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use instant::Instant;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub use std::time::Instant;

use crate::context;
use crate::engine::{Engine, Native};
use crate::scheduler::{Scheduler, Shared};
use crate::task::HeldWaker;
use crate::wheel::{Alarm, Key, Wheel};

mod clock;
mod interval;
mod remote;

pub(crate) use clock::Clock;
pub use clock::{Hold, advance, hold, now, pause, resume};
pub use interval::{Interval, MissedTickBehavior, interval, interval_at};
pub(crate) use remote::RemoteClock;
pub use remote::RemoteSleep;

/// The wheel's tick, in nanoseconds: a sixteenth of a millisecond. The
/// wheel's six levels reach 2^36 ticks, 49 days, past which a timer fires
/// at that edge and is armed again.
const TICK_NANOS: u64 = 62_500;

/// The coarsest grain a timer fires on, in ticks: a millisecond.
const GRAIN_MAX: u64 = 16;

/// A runtime's timers: its wheel, whose ticks count from `start` on the
/// runtime's clock.
pub(crate) struct Timers {
    start: Instant,
    wheel: RefCell<Wheel>,
    /// Wakers of the timers that fired together, kept to reuse the
    /// allocation.
    fired: RefCell<Vec<Alarm>>,
    next: Cell<Option<Next>>,
    /// `start`, as near as can be, on the engine's clock, which its timer
    /// takes deadlines on: read after `start`, so that a deadline it gives
    /// the engine is not early.
    start_monotonic: Duration,
}

/// The engine only needs one window after a batch of wheel edits. Keep the
/// resolved value on its clock, including the common empty-wheel case.
#[derive(Clone, Copy)]
enum Next {
    Dirty,
    /// From the deadline to wake the engine at to the latest the wake may
    /// be put off to.
    At(Duration, Duration),
}

/// A foreign waker can run arbitrary code, including from Drop. Do not
/// let it unwind past other notifications already taken from a batch.
fn foreign_callback(f: impl FnOnce()) {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    if let Err(payload) = catch_unwind(AssertUnwindSafe(f))
        && let Err(nested) = catch_unwind(AssertUnwindSafe(|| drop(payload)))
    {
        std::mem::forget(nested);
    }
}

impl Timers {
    pub(crate) fn new() -> Self {
        let start = Instant::now();
        Self {
            start,
            wheel: RefCell::new(Wheel::new()),
            fired: RefCell::new(Vec::new()),
            next: Cell::new(None),
            start_monotonic: <Native as Engine>::monotonic_now(),
        }
    }

    /// The instant the wheel's ticks count from, which is the first that
    /// the runtime's clock reads.
    pub(crate) fn start(&self) -> Instant {
        self.start
    }

    /// When the wheel next has work, on the engine's clock: the deadline to
    /// wake the engine at, and the latest the timers due then let the wake
    /// be put off to. These are the engine's times for a runtime whose
    /// clock is the system's, which the clock moves for one that is not
    /// ([`Clock::on_engine`]).
    #[inline]
    pub(crate) fn next_wake(&self) -> Option<(Duration, Duration)> {
        match self.next.get()? {
            Next::At(earliest, latest) => Some((earliest, latest)),
            Next::Dirty => self.resolve_wake(),
        }
    }

    // Keep the bitmap walk and time conversion off the no-timer path in
    // the scheduler loop. A dirty batch pays for this call only once.
    #[inline(never)]
    fn resolve_wake(&self) -> Option<(Duration, Duration)> {
        let on_clock = |tick: u64| {
            self.start_monotonic
                .saturating_add(Duration::from_nanos(tick.saturating_mul(TICK_NANOS)))
        };
        let next = self.wheel.borrow().next_expiration();
        let next = next.map(|next| (on_clock(next.earliest), on_clock(next.latest)));
        self.next
            .set(next.map(|(earliest, latest)| Next::At(earliest, latest)));
        next
    }

    /// The instant on the runtime's clock at which the wheel next has work,
    /// which a paused clock moves on to.
    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        let (earliest, _) = self.next_wake()?;
        self.start
            .checked_add(earliest.saturating_sub(self.start_monotonic))
    }

    /// The first tick that begins at or after `deadline`, so a timer never
    /// fires early.
    #[inline]
    fn tick_after(&self, deadline: Instant) -> u64 {
        let nanos = deadline.saturating_duration_since(self.start).as_nanos();
        u64::try_from(nanos.div_ceil(TICK_NANOS.into())).unwrap_or(u64::MAX)
    }

    /// The tick `at` falls in.
    #[inline]
    fn tick_at(&self, at: Instant) -> u64 {
        let nanos = at.saturating_duration_since(self.start).as_nanos();
        u64::try_from(nanos / u128::from(TICK_NANOS)).unwrap_or(u64::MAX)
    }

    /// The tick a timer armed at `now` for `deadline` fires at: the first at
    /// or after the deadline on a grain of an eighth of the distance to it,
    /// rounded down to a power of two, from one tick to [`GRAIN_MAX`]. The
    /// timer is late by less than a tick and an eighth of its distance, and
    /// by less than a millisecond, and timers due within a grain of each
    /// other share a tick, and so one wake of the engine.
    #[inline]
    fn tick_for(&self, deadline: Instant, now: Instant) -> u64 {
        let tick = self.tick_after(deadline);
        let distance = tick.saturating_sub(self.tick_at(now));
        let grain = 1 << (distance / 8).clamp(1, GRAIN_MAX).ilog2();
        tick.checked_next_multiple_of(grain).unwrap_or(tick)
    }

    #[inline]
    fn insert(&self, deadline: Instant, slack: u32, now: Instant, waker: &Waker) -> Key {
        // A foreign waker's clone can run user code.
        self.insert_alarm(deadline, slack, now, Alarm::Task(HeldWaker::of(waker)))
    }

    /// Arms a timer for `deadline`, which may fire `slack` ticks after the
    /// tick it is armed for.
    #[inline]
    fn insert_alarm(&self, deadline: Instant, slack: u32, now: Instant, alarm: Alarm) -> Key {
        let mut wheel = self.wheel.borrow_mut();
        let tick = self.tick_for(deadline, now).max(wheel.elapsed() + 1);
        self.next.set(Some(Next::Dirty));
        wheel.insert(tick, slack, alarm)
    }

    /// Keeps the timer and its waker if it is still pending.
    #[inline]
    fn retime(&self, key: Key, deadline: Instant, now: Instant) -> bool {
        let tick = self.tick_for(deadline, now);
        match self.wheel.borrow_mut().retime(key, tick) {
            Some(changed) => {
                if changed {
                    self.next.set(Some(Next::Dirty));
                }
                true
            }
            None => false,
        }
    }

    /// Removes a timer, fired or not. Returns its waker, if it still had one,
    /// for the caller to drop after releasing the wheel.
    #[inline]
    pub(crate) fn remove(&self, key: Key) -> Option<Alarm> {
        let mut wheel = self.wheel.borrow_mut();
        let removed = wheel.remove(key);
        self.next.set((!wheel.is_empty()).then_some(Next::Dirty));
        removed
    }

    pub(crate) fn remove_from_queue(&self, key: Key) {
        let removed = self.remove(key);
        foreign_callback(|| drop(removed));
    }

    /// Fires the timers due by `now`.
    ///
    /// Before the wheel next has work this does nothing, not even move the
    /// wheel's time on: a timer queued meanwhile goes on a higher level, and
    /// moves down as time comes to it.
    pub(crate) fn fire(&self, now: Instant, mut remote: impl FnMut(usize)) {
        let elapsed = now.saturating_duration_since(self.start);
        if self
            .next_wake()
            .is_none_or(|(next, _)| elapsed < next.saturating_sub(self.start_monotonic))
        {
            return;
        }
        let mut fired = self.fired.take();
        {
            let mut wheel = self.wheel.borrow_mut();
            let tick = self.tick_at(now);
            wheel.advance(tick, &mut fired);
            self.next.set((!wheel.is_empty()).then_some(Next::Dirty));
        }
        // Woken after the wheel is released: waking can run code that uses it.
        for alarm in fired.drain(..) {
            match alarm {
                Alarm::Task(HeldWaker::Foreign(waker)) => foreign_callback(|| waker.wake()),
                Alarm::Task(waker) => waker.wake(),
                Alarm::Remote(id) => remote(id),
            }
        }
        *self.fired.borrow_mut() = fired;
    }
}

/// Waits until a deadline. Returned by [`sleep`] and [`sleep_until`].
///
/// A `Sleep` is `Send` and `Sync`. Its timer is in the wheel of the runtime
/// that polls it, and moves to another runtime's wheel if that one polls it
/// next. Dropping the sleep removes its timer: at once on its runtime's
/// thread, inside the runtime, and otherwise at the runtime's next turn.
#[must_use = "futures do nothing unless polled"]
pub struct Sleep {
    deadline: Instant,
    /// How many ticks late the sleep may end; see [`Sleep::set_tolerance`].
    slack: u32,
    timer: Option<Armed>,
}

/// The timer of a [`Sleep`]: `key` in the wheel of the runtime whose shared
/// part is at `owner` and has `id`. The runtime is named rather than held,
/// so that arming takes no atomic operation: a removal from where the wheel
/// cannot be reached finds the runtime by its id among those alive, and a
/// runtime that has gone has no wheel to remove the timer from.
struct Armed {
    owner: NonNull<Shared>,
    id: u64,
    key: Key,
}

// SAFETY: the pointer names the runtime, by address, and is never
// dereferenced: the runtime is reached through the thread's own pointer to
// it, or through the registry of live runtimes.
unsafe impl Send for Armed {}
// SAFETY: as above.
unsafe impl Sync for Armed {}

/// Waits for `duration`.
pub fn sleep(duration: Duration) -> Sleep {
    sleep_until(deadline_after(duration))
}

/// Waits until `deadline`.
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep {
        deadline,
        slack: 0,
        timer: None,
    }
}

impl Sleep {
    /// The instant the sleep ends.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Whether the deadline has passed.
    #[inline]
    pub fn is_elapsed(&self) -> bool {
        now() >= self.deadline
    }

    /// Moves the deadline, without making a new `Sleep`.
    ///
    /// Inside the runtime that last polled this sleep, moving a pending
    /// timer to a future deadline keeps its current waker registered.
    #[inline]
    pub fn reset(&mut self, deadline: Instant) {
        self.deadline = deadline;
        if let Some(Armed { owner, id, key }) = self.timer
            && context::with_owner(owner.as_ptr(), |scheduler| {
                if scheduler.shared().id() != id {
                    return false;
                }
                let now = scheduler.now();
                deadline > now && scheduler.timers().retime(key, deadline, now)
            }) == Some(true)
        {
            return;
        }
        self.disarm();
    }

    /// Lets the sleep end as much as `tolerance` later than it otherwise
    /// would, so that the runtime, and the system under it, can wake for it
    /// together with other work due by then, and so wake less often. Apple
    /// suggests a tenth of the time slept or more for a timer whose moment
    /// matters little, such as a refresh's or a keep-alive's.
    ///
    /// The engine of macOS and iOS lets the system choose when to wake
    /// within the tolerances of the timers due; the other engines wake at
    /// the roundest time within them, the multiple of the largest power of
    /// two nanoseconds, so that the runtimes of a process whose timers are
    /// due then wake together. A tolerance under a sixteenth of a
    /// millisecond, the wheel's tick, is none, which a sleep has unless set.
    pub fn set_tolerance(&mut self, tolerance: Duration) {
        let slack = ticks(tolerance);
        if slack != self.slack {
            self.slack = slack;
            self.disarm();
        }
    }

    #[inline]
    fn disarm(&mut self) {
        let Some(Armed { owner, id, key }) = self.timer.take() else {
            return;
        };
        // On the owner's thread, inside it, the wheel is at hand; anywhere
        // else the owner, if it is still alive, removes the timer at its
        // next turn. The id tells the owner from a later runtime at the same
        // address.
        let removed = context::with_owner(owner.as_ptr(), |scheduler| {
            (scheduler.shared().id() == id).then(|| scheduler.timers().remove(key))
        });
        match removed {
            // Dropped once the wheel is released, as dropping a waker can
            // run code that uses it.
            Some(Some(waker)) => drop(waker),
            Some(None) => {}
            None => {
                if let Some(owner) = Shared::find(id) {
                    owner.remove_timer(key);
                }
            }
        }
    }

    /// Arms the timer in `scheduler`'s wheel, to wake `waker` at the
    /// deadline; or, if it is armed there and has not fired, has it wake
    /// `waker` instead.
    #[inline]
    fn arm(&mut self, scheduler: &Scheduler, waker: &Waker) {
        let timers = scheduler.timers();
        let shared = scheduler.shared();
        if let Some(armed) = &self.timer
            && ptr::eq(armed.owner.as_ptr(), Arc::as_ptr(shared))
            && armed.id == shared.id()
        {
            let same = timers
                .wheel
                .borrow_mut()
                .task_waker(armed.key)
                .map(|saved| saved.will_wake(waker));
            if let Some(same) = same {
                if same {
                    return;
                }
                // Both cloning and dropping a foreign waker can re-enter
                // the wheel. Revalidate the key after cloning.
                let mut replacement = HeldWaker::of(waker);
                if let Some(saved) = timers.wheel.borrow_mut().task_waker(armed.key) {
                    std::mem::swap(saved, &mut replacement);
                    return;
                }
            }
        }
        // Not armed yet, armed by another runtime, or fired at the edge of
        // the wheel's reach, before the deadline: arm here.
        self.disarm();
        let key = timers.insert(self.deadline, self.slack, scheduler.now(), waker);
        self.timer = Some(Armed {
            owner: NonNull::from(shared.as_ref()),
            id: shared.id(),
            key,
        });
    }
}

impl Future for Sleep {
    type Output = ();

    /// # Panics
    ///
    /// If the sleep has not ended and the thread is not inside a runtime.
    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        // The runtime by the thread's plain pointer to it, which the thread's
        // `block_on` keeps alive, rather than a clone of its `Rc`; and the
        // time as the pass read it, which a deadline that has passed is
        // behind, or else is armed against.
        let polled = context::with_current(|scheduler| {
            if scheduler.now() >= this.deadline {
                this.disarm();
                Poll::Ready(())
            } else {
                this.arm(scheduler, cx.waker());
                Poll::Pending
            }
        });
        match polled {
            Some(poll) => poll,
            None if this.is_elapsed() => {
                this.disarm();
                Poll::Ready(())
            }
            None => panic!("a `Sleep` must be polled inside a ruio runtime"),
        }
    }
}

impl Drop for Sleep {
    #[inline]
    fn drop(&mut self) {
        self.disarm();
    }
}

impl fmt::Debug for Sleep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sleep")
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

/// Runs `future` until it completes or `duration` passes, whichever comes
/// first. The time starts now, not when the returned future is first polled.
///
/// If the time runs out, the future is dropped, which cancels what it was
/// doing, and the result is [`Elapsed`].
pub fn timeout<F: IntoFuture>(
    duration: Duration,
    future: F,
) -> impl Future<Output = Result<F::Output, Elapsed>> {
    timeout_at(deadline_after(duration), future)
}

/// Runs `future` until it completes or `deadline` passes, whichever comes
/// first; see [`timeout`].
pub fn timeout_at<F: IntoFuture>(
    deadline: Instant,
    future: F,
) -> impl Future<Output = Result<F::Output, Elapsed>> {
    Timeout::Running {
        sleep: sleep_until(deadline),
        future: future.into_future(),
    }
}

/// One slot for the future, from construction through its last poll. The
/// sleep is armed only if the future yields, and drops before the future.
enum Timeout<F> {
    Running { sleep: Sleep, future: F },
    Done,
}

impl<F: Future> Future for Timeout<F> {
    type Output = Result<F::Output, Elapsed>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: neither field moves through this reference. The only
        // change of variant uses Pin::set, which drops both in place.
        let this = unsafe { self.as_mut().get_unchecked_mut() };
        let Self::Running { sleep, future } = this else {
            panic!("polled a completed timeout");
        };
        // SAFETY: the future is pinned with the enclosing timeout.
        let future = unsafe { Pin::new_unchecked(future) };
        // Ready work wins even when the deadline has already passed.
        let result = match future.poll(cx) {
            Poll::Ready(output) => Ok(output),
            Poll::Pending => {
                ready!(Pin::new(sleep).poll(cx));
                Err(Elapsed(()))
            }
        };
        self.set(Self::Done);
        Poll::Ready(result)
    }
}

/// The error of a [`timeout`] whose time ran out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Elapsed(());

impl fmt::Display for Elapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("deadline has elapsed")
    }
}

impl Error for Elapsed {}

impl From<Elapsed> for io::Error {
    fn from(elapsed: Elapsed) -> Self {
        io::Error::new(io::ErrorKind::TimedOut, elapsed)
    }
}

/// The instant `duration` from now, or a century from now if that is later
/// than an `Instant` can hold.
fn deadline_after(duration: Duration) -> Instant {
    later(now(), duration)
}

/// The instant `duration` after `instant`, or a century after it if that
/// is later than an `Instant` can hold.
#[inline]
fn later(instant: Instant, duration: Duration) -> Instant {
    instant
        .checked_add(duration)
        .or_else(|| instant.checked_add(Duration::from_secs(100 * 365 * 24 * 60 * 60)))
        .unwrap_or(instant)
}

/// `duration` in whole ticks, or as many as a slack can hold.
fn ticks(duration: Duration) -> u32 {
    u32::try_from(duration.as_nanos() / u128::from(TICK_NANOS)).unwrap_or(u32::MAX)
}

#[cfg(all(test, not(ruio_loom)))]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::Wake;

    use super::*;

    #[test]
    fn a_pending_local_sleep_keeps_its_key_across_resets() {
        #[derive(Default)]
        struct Flag(AtomicBool);

        impl Wake for Flag {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let runtime = crate::Runtime::new().unwrap();
        runtime.block_on(async {
            context::with_current(|scheduler| {
                let timers = scheduler.timers();
                let ms = scheduler.now().duration_since(timers.start).as_millis() as u64;
                // Align to a level-2 slot (4096 ticks, or 256 ms) so
                // the first reset stays within its slot.
                let start = timers.start + Duration::from_millis(ms / 256 * 256);
                let original = start + Duration::from_secs(10);
                let later = original + Duration::from_millis(1);
                let earlier = start + Duration::from_secs(1);
                let mut sleep = sleep_until(original);
                let old = Arc::new(Flag::default());
                let old_waker = Waker::from(old.clone());
                let latest = Arc::new(Flag::default());
                let latest_waker = Waker::from(latest.clone());
                let poll = |sleep: &mut Sleep, waker| {
                    let polled = Pin::new(sleep).poll(&mut Context::from_waker(waker));
                    assert!(polled.is_pending());
                };

                poll(&mut sleep, &old_waker);
                let key = sleep.timer.as_ref().unwrap().key;
                let window = |deadline| {
                    let at = timers.start_monotonic + (deadline - timers.start);
                    Some((at, at))
                };
                assert_eq!(timers.next_wake(), window(original));
                sleep.reset(later);
                poll(&mut sleep, &old_waker);
                assert_eq!(sleep.timer.as_ref().unwrap().key, key);
                assert_eq!(timers.next_wake(), window(later));
                timers.fire(original, |_| unreachable!());
                assert!(!old.0.load(Ordering::Relaxed));

                sleep.reset(earlier);
                poll(&mut sleep, &latest_waker);
                assert_eq!(sleep.timer.as_ref().unwrap().key, key);
                timers.fire(earlier - Duration::from_nanos(1), |_| unreachable!());
                assert!(!latest.0.load(Ordering::Relaxed));
                timers.fire(earlier, |_| unreachable!());
                assert!(latest.0.load(Ordering::Relaxed));
                assert!(!old.0.load(Ordering::Relaxed));

                sleep.reset(later);
                poll(&mut sleep, &latest_waker);
                assert_ne!(sleep.timer.as_ref().unwrap().key, key);
            })
            .unwrap();
        });
    }

    #[test]
    fn an_earlier_arm_and_its_removal_change_the_next_engine_deadline() {
        let timers = Timers::new();
        let next = || timers.next_wake().map(|(earliest, _)| earliest);
        let later = Duration::from_millis(20);
        let start = timers.start;
        let keep = timers.insert(start + later, 0, start, Waker::noop());
        assert_eq!(next(), Some(timers.start_monotonic + later));
        let early = timers.insert(start + Duration::from_micros(2001), 0, start, Waker::noop());
        // The 33rd tick, on a grain of four: the 36th.
        assert_eq!(
            next(),
            Some(timers.start_monotonic + Duration::from_nanos(2_250_000))
        );
        drop(timers.remove(early));
        // The engine may still notify at the cancelled deadline.
        timers.fire(timers.start + Duration::from_millis(3), |_| unreachable!());
        assert!(!timers.wheel.borrow().fired(keep));
        assert_eq!(next(), Some(timers.start_monotonic + later));
        timers.fire(timers.start + later, |_| unreachable!());
        assert!(timers.wheel.borrow().fired(keep));
        assert_eq!(next(), None);
    }

    #[test]
    fn a_tolerance_lets_the_engine_put_off_its_wake_by_whole_ticks() {
        let timers = Timers::new();
        let start = timers.start;
        let deadline = Duration::from_millis(20);
        let slack = ticks(Duration::from_micros(5_030));
        timers.insert(start + deadline, slack, start, Waker::noop());
        // 80 ticks of 62.5 µs, and not the rest of one.
        let earliest = timers.start_monotonic + deadline;
        let latest = earliest + Duration::from_millis(5);
        assert_eq!(timers.next_wake(), Some((earliest, latest)));
    }

    #[test]
    fn a_timer_fires_on_a_grain_that_grows_with_its_distance() {
        let timers = Timers::new();
        let start = timers.start;
        let tick = |now: Instant, micros| timers.tick_for(now + Duration::from_micros(micros), now);
        // Under a millisecond away, the next tick.
        assert_eq!(tick(start, 510), 9);
        // The 17th tick, on a grain of two, and the 49th, on one of four.
        assert_eq!(tick(start, 1_010), 18);
        assert_eq!(tick(start, 3_010), 52);
        // From 8 ms away, the next millisecond, shared.
        assert_eq!(tick(start, 9_010), 160);
        assert_eq!(tick(start, 9_990), 160);
        // The distance counts from when the timer is armed.
        let hour = start + Duration::from_secs(3600);
        assert_eq!(tick(hour, 1_010), 57_600_018);
    }
}
