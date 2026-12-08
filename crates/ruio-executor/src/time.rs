//! Timers: waiting for a deadline, and bounding how long a future may take.
//!
//! Timers live in each runtime's timing wheel, in user space, with a
//! resolution of a millisecond. The engine sees a single timer: how long the
//! runtime may park before the wheel's next deadline.
//!
//! A [`Sleep`] is `Send` and `Sync`, although its timer is in the wheel of
//! one runtime, so that it can be part of a future that must be: one given
//! to [`spawn_on`](crate::spawn_on), say, or one that a library such as
//! hyper asks of a timer. To wait *outside* a ruio runtime, use
//! [`Handle::sleep_until`](crate::Handle::sleep_until). Its [`RemoteSleep`]
//! stays on the designated runtime's wheel wherever it is polled.
//!
//! An [`Interval`] ticks at a period, for work that recurs.

use std::cell::{Cell, RefCell};
use std::error::Error;
use std::fmt;
use std::future::{Future, IntoFuture, poll_fn};
use std::io;
use std::pin::{Pin, pin};
use std::ptr;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

pub use std::time::Instant;

use crate::context;
use crate::engine::{Engine, Native};
use crate::scheduler::{Scheduler, Shared};
use crate::task::HeldWaker;
use crate::wheel::{Alarm, Key, Wheel};

mod interval;
mod remote;

pub use interval::{Interval, MissedTickBehavior, interval, interval_at};
pub(crate) use remote::RemoteClock;
pub use remote::RemoteSleep;

/// A runtime's timers: its wheel, whose ticks are milliseconds since `start`.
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

/// The engine only needs one deadline after a batch of wheel edits. Keep
/// the resolved value on its clock, including the common empty-wheel case.
#[derive(Clone, Copy)]
enum Next {
    Dirty,
    At(Duration),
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

    /// When the wheel next has work, on the engine's clock: the deadline to
    /// wake the engine at.
    #[inline]
    pub(crate) fn next_deadline(&self) -> Option<Duration> {
        match self.next.get()? {
            Next::At(deadline) => Some(deadline),
            Next::Dirty => self.resolve_deadline(),
        }
    }

    // Keep the bitmap walk and time conversion off the no-timer path in
    // the scheduler loop. A dirty batch pays for this call only once.
    #[inline(never)]
    fn resolve_deadline(&self) -> Option<Duration> {
        let next = self.wheel.borrow().next_expiration().map(|tick| {
            self.start_monotonic
                .saturating_add(Duration::from_millis(tick))
        });
        self.next.set(next.map(Next::At));
        next
    }

    /// The first tick that begins at or after `deadline`, so a timer never
    /// fires early.
    #[inline]
    fn tick_after(&self, deadline: Instant) -> u64 {
        let nanos = deadline.saturating_duration_since(self.start).as_nanos();
        u64::try_from(nanos.div_ceil(1_000_000)).unwrap_or(u64::MAX)
    }

    #[inline]
    fn insert(&self, deadline: Instant, waker: &Waker) -> Key {
        // A foreign waker's clone can run user code.
        self.insert_alarm(deadline, Alarm::Task(HeldWaker::of(waker)))
    }

    #[inline]
    fn insert_alarm(&self, deadline: Instant, alarm: Alarm) -> Key {
        let mut wheel = self.wheel.borrow_mut();
        let tick = self.tick_after(deadline).max(wheel.elapsed() + 1);
        self.next.set(Some(Next::Dirty));
        wheel.insert(tick, alarm)
    }

    /// Removes a timer, fired or not. Returns its waker, if it still had one,
    /// for the caller to drop after releasing the wheel.
    #[inline]
    pub(crate) fn remove(&self, key: Key) -> Option<Alarm> {
        self.next.set(Some(Next::Dirty));
        self.wheel.borrow_mut().remove(key)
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
            .next_deadline()
            .is_none_or(|next| elapsed < next.saturating_sub(self.start_monotonic))
        {
            return;
        }
        let mut fired = self.fired.take();
        {
            let mut wheel = self.wheel.borrow_mut();
            let tick = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
            wheel.advance(tick, &mut fired);
            self.next.set(Some(Next::Dirty));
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
    timer: Option<Armed>,
}

/// The timer of a [`Sleep`]: `key` in the wheel of the runtime whose shared
/// part is at `owner` and has `id`. The runtime is named rather than held,
/// so that arming takes no atomic operation: a removal from where the wheel
/// cannot be reached finds the runtime by its id among those alive, and a
/// runtime that has gone has no wheel to remove the timer from.
struct Armed {
    owner: *const Shared,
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
        Instant::now() >= self.deadline
    }

    /// Moves the deadline, without making a new `Sleep`.
    pub fn reset(&mut self, deadline: Instant) {
        self.deadline = deadline;
        self.disarm();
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
        let removed = context::with_owner(owner, |scheduler| {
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
            && ptr::eq(armed.owner, Arc::as_ptr(shared))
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
        let key = timers.insert(self.deadline, waker);
        self.timer = Some(Armed {
            owner: Arc::as_ptr(shared),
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
    let future = future.into_future();
    async move {
        let mut future = pin!(future);
        let mut sleep = sleep_until(deadline);
        // The future goes first, so one that is ready wins over a deadline
        // that has just passed.
        poll_fn(|cx| {
            if let Poll::Ready(output) = future.as_mut().poll(cx) {
                return Poll::Ready(Ok(output));
            }
            Pin::new(&mut sleep).poll(cx).map(|()| Err(Elapsed(())))
        })
        .await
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
    let now = Instant::now();
    now.checked_add(duration)
        .or_else(|| now.checked_add(Duration::from_secs(100 * 365 * 24 * 60 * 60)))
        .unwrap_or(now)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_earlier_arm_and_its_removal_change_the_next_engine_deadline() {
        let timers = Timers::new();
        let later = Duration::from_millis(20);
        let keep = timers.insert(timers.start + later, Waker::noop());
        assert_eq!(timers.next_deadline(), Some(timers.start_monotonic + later));
        let early = timers.insert(timers.start + Duration::from_micros(2001), Waker::noop());
        assert_eq!(
            timers.next_deadline(),
            Some(timers.start_monotonic + Duration::from_millis(3))
        );
        drop(timers.remove(early));
        // The engine may still notify at the cancelled deadline.
        timers.fire(timers.start + Duration::from_millis(3), |_| unreachable!());
        assert!(!timers.wheel.borrow().fired(keep));
        assert_eq!(timers.next_deadline(), Some(timers.start_monotonic + later));
        timers.fire(timers.start + later, |_| unreachable!());
        assert!(timers.wheel.borrow().fired(keep));
        assert_eq!(timers.next_deadline(), None);
    }
}
