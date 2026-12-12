//! Sleeps driven by an explicitly chosen runtime instead of the poller.

use std::fmt;
use std::future::Future;
use std::io;
use std::mem;
use std::pin::Pin;
use std::sync::{Arc, PoisonError, Weak};
use std::task::{Context, Poll, Waker, ready};
use std::time::Duration;

use super::{Instant, Timers, clock, foreign_callback, later};
use crate::facade::{Mutex, MutexGuard};
use crate::scheduler::Shared;
use crate::wheel::{Alarm, Key};
use crate::{Handle, coop};

impl Handle {
    /// Waits for `duration`, measured from this call, on this runtime's
    /// clock. See [`sleep_until`](Self::sleep_until).
    pub fn sleep(&self, duration: Duration) -> RemoteSleep {
        self.sleep_until(later(self.shared.time.now(), duration))
    }

    /// Waits for an absolute deadline on this runtime. The returned future
    /// can be polled on a plain thread, in a blocking job or by another
    /// executor; the owner must keep driving [`Runtime::block_on`](crate::Runtime::block_on).
    ///
    /// If the deadline has already elapsed at the first poll (or the first
    /// poll after a reset), no runtime is needed. Otherwise the owner puts
    /// the deadline on its ordinary timing wheel. It creates no timer task,
    /// thread, independent kernel timer or process-wide timer setting.
    ///
    /// # Errors
    ///
    /// The wait returns [`io::ErrorKind::BrokenPipe`] if its runtime shuts
    /// down before delivering an armed timer, even if polled again after
    /// the deadline. An idle runtime is not closed: its timers make progress
    /// the next time it runs.
    pub fn sleep_until(&self, deadline: Instant) -> RemoteSleep {
        RemoteSleep {
            owner: Arc::downgrade(&self.shared),
            deadline,
            binding: None,
            after_reset: false,
        }
    }
}

/// A resettable deadline on the wheel named by [`Handle::sleep_until`].
/// Moving or repolling it changes who is woken, not which wheel drives it.
/// It is `Send + Sync + Unpin` and does not keep the runtime alive.
///
/// Dropping it cancels a pending arm. The owner retires it on its next
/// turn; a wake already in flight may still reach the previous task.
#[must_use = "a remote sleep does nothing until polled"]
pub struct RemoteSleep {
    owner: Weak<Shared>,
    deadline: Instant,
    binding: Option<Binding>,
    // The first poll after reset may complete without an owner turn.
    after_reset: bool,
}

struct Binding {
    clock: Arc<RemoteClock>,
    id: usize,
    // Reset owes a wake even after delivery takes the registered waker.
    waiter: Waker,
}

impl Drop for Binding {
    fn drop(&mut self) {
        self.clock.change(Some(self.id), Intent::Released);
    }
}

/// One inbox and one reusable slab per participating runtime. An index
/// cannot be reused while a caller, an unapplied change or a wheel entry
/// can still name it. Only the wheel's owner installs or retires keys.
pub(crate) struct RemoteClock {
    owner: Weak<Shared>,
    state: Mutex<State>,
}

enum State {
    Open(Inbox),
    // Preserve delivered results without retaining the slab or its wakers
    // beyond shutdown. No new index can be issued here.
    Closed(Vec<usize>),
}

/// Release the inbox gate between groups of owner-side wheel edits.
const UPDATE_BATCH: usize = 64;

#[derive(Default)]
struct Inbox {
    slots: Vec<Slot>,
    free: Vec<usize>,
    changed: Vec<usize>,
    posted: bool,
}

#[derive(Default)]
struct Slot {
    intent: Intent,
    key: Option<Key>,
    // Position in the pending list, or in the snapshot the owner took.
    change: Option<usize>,
}

impl Slot {
    fn disarm(&mut self, timers: &Timers) {
        if let Some(key) = self.key.take() {
            // A remote key holds only our slot index, never a user waker.
            drop(timers.remove(key));
        }
    }
}

#[derive(Default)]
enum Intent {
    #[default]
    Idle,
    Waiting(Instant, Waker),
    Delivered,
    Released,
}

impl Intent {
    fn into_waker(self) -> Option<Waker> {
        match self {
            Self::Waiting(_, waker) => Some(waker),
            _ => None,
        }
    }
}

impl Inbox {
    fn allocate(&mut self) -> usize {
        self.free.pop().unwrap_or_else(|| {
            self.slots.push(Slot::default());
            self.slots.len() - 1
        })
    }

    /// Returns true if the owner needs a kick. A never-installed timer
    /// can be reclaimed on drop, even while its owner is stopped, unless
    /// the owner has already claimed the change in its detached snapshot.
    fn schedule(&mut self, id: usize) -> bool {
        let slot = &self.slots[id];
        if matches!(slot.intent, Intent::Released) && slot.key.is_none() {
            if let Some(at) = slot.change {
                if self.changed.get(at) != Some(&id) {
                    return false;
                }
                self.changed.swap_remove(at);
                if let Some(&moved) = self.changed.get(at) {
                    self.slots[moved].change = Some(at);
                }
                self.slots[id].change = None;
            }
            self.free.push(id);
            return false;
        }
        if slot.change.is_some()
            || (slot.key.is_none() && !matches!(slot.intent, Intent::Waiting(..)))
        {
            return false;
        }
        self.slots[id].change = Some(self.changed.len());
        self.changed.push(id);
        !mem::replace(&mut self.posted, true)
    }

    /// The queued message names a slot, not an arm. Read the latest
    /// intent under the same gate that the caller uses to replace it.
    fn reconcile(
        &mut self,
        id: usize,
        timers: &Timers,
        now: impl FnOnce() -> Instant,
    ) -> Option<Waker> {
        let slot = &mut self.slots[id];
        if slot.change.is_some() {
            // The wheel selected a superseded entry. The queued change
            // still owns this index and will act on the replacement.
            slot.disarm(timers);
            return None;
        }
        match slot.intent {
            Intent::Waiting(deadline, _) => {
                let now = now();
                if now >= deadline {
                    slot.disarm(timers);
                    return mem::replace(&mut slot.intent, Intent::Delivered).into_waker();
                }
                if let Some(key) = slot.key {
                    if timers.retime(key, deadline, now) {
                        return None;
                    }
                    // It fired at the wheel's horizon; install a fresh key.
                    slot.disarm(timers);
                }
                slot.key = Some(timers.insert_alarm(deadline, 0, now, Alarm::Remote(id)));
            }
            Intent::Released => {
                slot.disarm(timers);
                self.free.push(id);
            }
            Intent::Idle | Intent::Delivered => slot.disarm(timers),
        }
        None
    }
}

impl RemoteClock {
    pub(crate) fn new(owner: Weak<Shared>, closed: bool) -> Self {
        Self {
            owner,
            state: Mutex::new(if closed {
                State::Closed(Vec::new())
            } else {
                State::Open(Inbox::default())
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn change(&self, id: Option<usize>, intent: Intent) -> Option<usize> {
        let mut state = self.lock();
        let State::Open(inbox) = &mut *state else {
            return None;
        };
        let id = id.unwrap_or_else(|| inbox.allocate());
        let old = mem::replace(&mut inbox.slots[id].intent, intent);
        if inbox.schedule(id)
            && let Some(owner) = self.owner.upgrade()
        {
            // Publish before another producer can observe this batch.
            // No path takes the clock gate while holding the scheduler gate.
            owner.clock_changed();
        }
        drop(state);
        drop(old);
        Some(id)
    }

    /// Take one snapshot per turn. Bound the work done while excluding
    /// producers; a changed slot not yet processed still absorbs resets.
    pub(crate) fn apply(&self, timers: &Timers) {
        self.apply_with(timers, || clock::now_on(&self.owner));
    }

    fn apply_with(&self, timers: &Timers, clock: impl Fn() -> Instant) {
        let mut changed = {
            let mut state = self.lock();
            let State::Open(inbox) = &mut *state else {
                return;
            };
            inbox.posted = false;
            if inbox.changed.is_empty() {
                return;
            }
            mem::take(&mut inbox.changed)
        };
        // Release-only snapshots need no time. All deadlines in the
        // snapshot share the first reading, even across drain chunks.
        let mut now = None;
        let mut snapshot_time = || *now.get_or_insert_with(&clock);
        let mut wakes = Vec::new();
        for group in changed.chunks(UPDATE_BATCH) {
            let mut state = self.lock();
            let State::Open(inbox) = &mut *state else {
                return;
            };
            for &id in group {
                inbox.slots[id].change = None;
                wakes.extend(inbox.reconcile(id, timers, &mut snapshot_time));
            }
            drop(state);
            for waker in wakes.drain(..) {
                foreign_callback(|| waker.wake());
            }
        }
        changed.clear();
        if let State::Open(inbox) = &mut *self.lock()
            && inbox.changed.is_empty()
        {
            mem::swap(&mut inbox.changed, &mut changed);
        }
    }

    pub(crate) fn fire(&self, id: usize, timers: &Timers, now: Instant) {
        let notify = match &mut *self.lock() {
            State::Open(inbox) => inbox.reconcile(id, timers, || now),
            State::Closed(_) => None,
        };
        if let Some(waker) = notify {
            foreign_callback(|| waker.wake());
        }
    }

    pub(crate) fn close(&self) {
        let mut state = self.lock();
        let State::Open(inbox) = &*state else { return };
        let delivered = inbox
            .slots
            .iter()
            .enumerate()
            .filter_map(|(id, slot)| matches!(slot.intent, Intent::Delivered).then_some(id))
            .collect();
        let old = mem::replace(&mut *state, State::Closed(delivered));
        drop(state);
        if let State::Open(inbox) = old {
            for slot in inbox.slots {
                if let Some(waker) = slot.intent.into_waker() {
                    foreign_callback(|| waker.wake());
                }
            }
        }
    }

    fn poll(&self, id: usize, replacement: Option<Waker>) -> Poll<io::Result<()>> {
        let mut state = self.lock();
        match &mut *state {
            State::Closed(delivered) if delivered.binary_search(&id).is_err() => {
                Poll::Ready(Err(closed()))
            }
            State::Closed(_) => Poll::Ready(Ok(())),
            State::Open(inbox) => {
                let slot = &mut inbox.slots[id];
                if matches!(slot.intent, Intent::Delivered) {
                    return Poll::Ready(Ok(()));
                }
                if let (Intent::Waiting(_, saved), Some(waker)) = (&mut slot.intent, replacement) {
                    let old = mem::replace(saved, waker);
                    drop(state);
                    drop(old);
                }
                Poll::Pending
            }
        }
    }
}

impl RemoteSleep {
    /// The instant this sleep waits for.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Whether the runtime's clock has reached the deadline.
    pub fn is_elapsed(&self) -> bool {
        clock::now_on(&self.owner) >= self.deadline
    }

    /// Moves the deadline, including after the sleep completed. If armed,
    /// publishes the replacement and wakes the last poller. Multiple
    /// resets before another poll need just one such notification.
    pub fn reset(&mut self, deadline: Instant) {
        let Some(binding) = &self.binding else {
            self.deadline = deadline;
            return;
        };
        let intent = Intent::Waiting(deadline, binding.waiter.clone());
        let open = binding.clock.change(Some(binding.id), intent).is_some();
        self.deadline = deadline;
        let notify = !mem::replace(&mut self.after_reset, true);
        if open {
            if notify {
                binding.waiter.wake_by_ref();
            }
        } else {
            // Forget any preserved delivery before calling a foreign waker.
            let retired = self.binding.take();
            if notify && let Some(binding) = retired {
                binding.waiter.wake_by_ref();
            }
        }
    }

    fn arm(&mut self, waker: &Waker) -> io::Result<()> {
        let reset = waker.clone();
        let intent = Intent::Waiting(self.deadline, waker.clone());
        let clock = self.owner.upgrade().ok_or_else(closed)?.timer_clock();
        let id = clock.change(None, intent).ok_or_else(closed)?;
        self.binding = Some(Binding {
            clock,
            id,
            waiter: reset,
        });
        Ok(())
    }
}

impl Future for RemoteSleep {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if mem::take(&mut this.after_reset) && this.is_elapsed() {
            this.binding = None;
            return Poll::Ready(Ok(()));
        }
        if let Some(binding) = &mut this.binding {
            let last = &mut binding.waiter;
            let proceed = coop::poll_proceed(cx);
            let (replacement, old) = if last.will_wake(cx.waker()) {
                (None, None)
            } else {
                // Stage both clones before publishing either handoff.
                let delivery = cx.waker().clone();
                let reset = cx.waker().clone();
                (Some(delivery), Some(mem::replace(last, reset)))
            };
            let outcome = binding.clock.poll(binding.id, replacement);
            drop(old);
            let result = ready!(outcome);
            ready!(proceed).made_progress();
            this.binding = None;
            return Poll::Ready(result);
        }
        if this.is_elapsed() {
            return Poll::Ready(Ok(()));
        }
        let proceed = ready!(coop::poll_proceed(cx));
        this.arm(cx.waker())
            .inspect_err(|_| proceed.made_progress())?;
        Poll::Pending
    }
}

fn closed() -> io::Error {
    io::Error::new(
        io::ErrorKind::BrokenPipe,
        "the timer's runtime has shut down",
    )
}

impl fmt::Debug for RemoteSleep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteSleep")
            .field("deadline", &self.deadline)
            .field("armed", &self.binding.is_some())
            .finish_non_exhaustive()
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;

#[cfg(all(test, not(ruio_loom)))]
mod tests {
    use super::*;
    use crate::Runtime;
    use std::task::Wake;

    fn callback(f: impl Fn() + Send + Sync + 'static) -> Waker {
        struct Call<F>(F);
        impl<F: Fn() + Send + Sync> Wake for Call<F> {
            fn wake(self: Arc<Self>) {
                (self.0)();
            }
        }
        Waker::from(Arc::new(Call(f)))
    }

    #[test]
    fn one_clock_read_for_an_arm_snapshot_and_none_for_its_retirement() {
        use std::cell::Cell;

        let timers = Timers::new();
        let clock = RemoteClock::new(Weak::new(), false);
        let deadline = timers.start + Duration::from_secs(1);
        let ids: Vec<_> = (0..=UPDATE_BATCH)
            .map(|_| {
                clock
                    .change(None, Intent::Waiting(deadline, Waker::noop().clone()))
                    .unwrap()
            })
            .collect();

        let reads = Cell::new(0);
        let now = || {
            reads.set(reads.get() + 1);
            timers.start
        };
        clock.apply_with(&timers, now);
        assert_eq!(reads.get(), 1, "both chunks share the same reading");
        assert!(timers.next_wake().is_some());

        for id in ids {
            clock.change(Some(id), Intent::Released);
        }
        clock.apply_with(&timers, now);
        assert_eq!(reads.get(), 1, "removing installed keys needs no clock");
        assert!(timers.next_wake().is_none());
    }

    #[test]
    fn a_reset_burst_uses_one_change_and_a_released_slot_can_be_reused() {
        let owner = Runtime::new().unwrap();
        let clock = owner.handle().shared.timer_clock();
        let timers = owner.scheduler.timers();
        let due = Instant::now() + Duration::from_secs(3600);
        let mut sleep = owner.handle().sleep_until(due);
        let mut cx = Context::from_waker(Waker::noop());
        for i in 0..1024 {
            sleep.reset(due + Duration::from_millis(i));
            assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
        }
        {
            let state = clock.lock();
            let State::Open(inbox) = &*state else {
                unreachable!()
            };
            assert_eq!(inbox.changed, [0]);
            assert!(
                inbox.free.is_empty(),
                "the unclaimed change still names the slot"
            );
        }
        drop(sleep);
        // A stream of fresh, immediately cancelled arms must not grow
        // either the queue or the slab while the owner does not turn.
        for _ in 0..1024 {
            let mut one = owner.handle().sleep_until(due);
            assert!(Pin::new(&mut one).poll(&mut cx).is_pending());
        }
        {
            let state = clock.lock();
            let State::Open(inbox) = &*state else {
                unreachable!()
            };
            assert!(inbox.changed.is_empty());
            assert_eq!(inbox.slots.len(), 1);
        }
        clock.apply(timers);
        assert_eq!(timers.next_wake(), None);
        assert_eq!(
            clock.change(None, Intent::Waiting(due, Waker::noop().clone())),
            Some(0)
        );
    }

    #[test]
    fn a_selected_expiry_cannot_deliver_to_a_replacement_or_recycled_slot() {
        for cancel in [false, true] {
            let owner = Runtime::new().unwrap();
            let handle = owner.handle();
            let clock = handle.shared.timer_clock();
            let timers = owner.scheduler.timers();
            let due = timers.start + Duration::from_secs(60);
            let later = due + Duration::from_secs(60);
            let mut cx = Context::from_waker(Waker::noop());
            let mut sleep = handle.sleep_until(due);
            assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
            clock.apply(timers);

            // The owner already selected a wheel payload, but has not
            // dispatched it. The caller is free to reset or drop meanwhile.
            let mut batch = Vec::new();
            timers
                .wheel
                .borrow_mut()
                .advance(timers.tick_after(due), &mut batch);
            let [Alarm::Remote(id)] = batch[..] else {
                panic!("missing expiry")
            };
            sleep.reset(later);
            assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
            let mut sleep = Some(sleep);
            if cancel {
                drop(sleep.take());
            }
            let mut sibling = handle.sleep_until(later);
            assert!(Pin::new(&mut sibling).poll(&mut cx).is_pending());
            assert_ne!(sibling.binding.as_ref().unwrap().id, id);
            clock.fire(id, timers, due);
            clock.apply(timers);
            if let Some(s) = &mut sleep {
                assert!(Pin::new(s).poll(&mut cx).is_pending());
            }
            assert!(Pin::new(&mut sibling).poll(&mut cx).is_pending());
            timers.fire(later, |id| clock.fire(id, timers, later));
            if let Some(s) = &mut sleep {
                assert!(matches!(Pin::new(s).poll(&mut cx), Poll::Ready(Ok(()))));
            }
            assert!(matches!(
                Pin::new(&mut sibling).poll(&mut cx),
                Poll::Ready(Ok(()))
            ));
            assert_eq!(timers.next_wake(), None);
            let state = clock.lock();
            let State::Open(inbox) = &*state else {
                unreachable!()
            };
            assert_eq!(
                inbox.free.len(),
                inbox.slots.len(),
                "consumed results left slots in use"
            );
        }
    }

    #[test]
    fn an_installed_reset_moves_one_key_without_waiting_for_a_repoll() {
        let owner = Runtime::new().unwrap();
        let handle = owner.handle();
        let clock = handle.shared.timer_clock();
        let timers = owner.scheduler.timers();
        let due = timers.start + Duration::from_secs(60);
        let later = due + Duration::from_secs(60);
        let mut sleep = handle.sleep_until(due);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
        clock.apply(timers);
        let key = || match &*clock.lock() {
            State::Open(inbox) => inbox.slots[0].key.unwrap(),
            State::Closed(_) => unreachable!(),
        };
        let first = key();
        sleep.reset(later);
        clock.apply(timers);
        assert_eq!(key(), first);
        timers.fire(due, |id| clock.fire(id, timers, due));
        assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
        timers.fire(later, |id| clock.fire(id, timers, later));
        drop(owner);
        // Even if shutdown preserved this delivery, resetting supersedes it.
        sleep.reset(later + Duration::from_secs(60));
        assert!(matches!(Pin::new(&mut sleep).poll(&mut cx),
            Poll::Ready(Err(err)) if err.kind() == io::ErrorKind::BrokenPipe));
    }

    #[test]
    fn a_callback_cannot_recycle_an_index_in_the_next_drain_chunk() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let owner = Runtime::new().unwrap();
        let clock = owner.handle().shared.timer_clock();
        let timers = owner.scheduler.timers();
        let due = Instant::now() + Duration::from_secs(60);
        let new_id = Arc::new(AtomicUsize::new(usize::MAX));
        let release = callback({
            let clock = clock.clone();
            let new_id = new_id.clone();
            move || {
                clock.change(Some(UPDATE_BATCH), Intent::Released);
                let id = clock
                    .change(None, Intent::Waiting(due, Waker::noop().clone()))
                    .unwrap();
                new_id.store(id, Ordering::Relaxed);
            }
        });
        clock.change(None, Intent::Waiting(Instant::now(), release));
        for id in 1..=UPDATE_BATCH {
            assert_eq!(
                clock.change(None, Intent::Waiting(due, Waker::noop().clone())),
                Some(id)
            );
        }
        clock.apply(timers);
        assert_eq!(new_id.load(Ordering::Relaxed), UPDATE_BATCH + 1);
        let state = clock.lock();
        let State::Open(inbox) = &*state else {
            unreachable!()
        };
        assert_eq!(inbox.free, [UPDATE_BATCH]);
        assert_eq!(inbox.changed, [UPDATE_BATCH + 1]);
    }

    #[cfg(not(ruio_single_threaded))]
    #[test]
    fn work_posted_during_delivery_survives_a_consumed_unpark() {
        use crate::{context, engine::Engine, sync::oneshot};
        use std::{sync::mpsc, thread};
        let owner = Runtime::new().unwrap();
        let clock = owner.handle().shared.timer_clock();
        let (tx, rx) = mpsc::channel();
        let delivered = callback(move || {
            let _ = tx.send(());
        });
        let rearm = callback({
            let clock = clock.clone();
            move || {
                clock.change(
                    None,
                    Intent::Waiting(
                        Instant::now() + Duration::from_millis(10),
                        delivered.clone(),
                    ),
                );
                // A foreign callback can turn the engine before the
                // scheduler reaches its own idle check.
                context::with_current(|s| Engine::park(s.engine(), Some(Duration::ZERO)).unwrap());
            }
        });
        clock.change(None, Intent::Waiting(Instant::now(), rearm));
        let (stop, stopped) = oneshot::channel();
        thread::scope(|scope| {
            scope.spawn(move || {
                let _ = stop.send(rx.recv_timeout(Duration::from_secs(5)).is_ok());
            });
            assert!(
                owner.block_on(stopped).unwrap(),
                "owner parked with a timer update pending"
            );
        });
    }

    #[cfg(panic = "unwind")]
    #[test]
    fn a_panicking_callback_cannot_abandon_a_timer_batch() {
        use std::sync::atomic::{AtomicBool, Ordering};
        for close in [false, true] {
            let clock = RemoteClock::new(Weak::new(), false);
            let due = Instant::now();
            clock.change(
                None,
                Intent::Waiting(due, callback(|| panic!("foreign wake"))),
            );
            let seen = Arc::new(AtomicBool::new(false));
            let good = seen.clone();
            let id = clock
                .change(
                    None,
                    Intent::Waiting(due, callback(move || good.store(true, Ordering::Relaxed))),
                )
                .unwrap();
            if close {
                clock.close();
            } else {
                clock.apply(&Timers::new());
            }
            assert!(seen.load(Ordering::Relaxed));
            assert!(clock.poll(id, None).is_ready());
        }
    }

    #[test]
    fn a_horizon_notification_rearms_and_delivered_success_survives_shutdown() {
        let owner = Runtime::new().unwrap();
        let handle = owner.handle();
        let clock = handle.shared.timer_clock();
        let timers = owner.scheduler.timers();
        let due = timers.start + Duration::from_secs(3 * 365 * 24 * 3600);
        let horizon = timers.start + Duration::from_secs(800 * 24 * 3600);
        let mut sleep = handle.sleep_until(due);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
        clock.apply(timers);
        timers.fire(horizon, |id| clock.fire(id, timers, horizon));
        assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
        timers.fire(due, |id| clock.fire(id, timers, due));
        let mut outstanding = handle.sleep_until(due);
        assert!(Pin::new(&mut outstanding).poll(&mut cx).is_pending());
        drop((owner, handle));
        // Deferring a ready result must consume neither the delivered
        // success nor the shutdown error of the unprocessed arm.
        coop::budgeted(|| {
            while let Poll::Ready(step) = coop::poll_proceed(&mut cx) {
                step.made_progress();
            }
            assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
            assert!(Pin::new(&mut outstanding).poll(&mut cx).is_pending());
        });
        assert!(matches!(
            Pin::new(&mut sleep).poll(&mut cx),
            Poll::Ready(Ok(()))
        ));
        assert!(
            matches!(Pin::new(&mut outstanding).poll(&mut cx), Poll::Ready(Err(err)) if err.kind() == io::ErrorKind::BrokenPipe)
        );
    }
}
