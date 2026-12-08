//! Waits for handles to be signaled, which any thread may hold and poll.
//!
//! A [`HandleWait`] runs on the current engine's port or, off-runtime,
//! on the port selected by [`set_foreign_handle_port`]. An NT wait packet
//! posts to that port when the handle is signaled. Where those packets
//! are unavailable, a one-shot Windows thread-pool wait posts instead.
//! The engine's turn wakes the task that polled last.
//!
//! The engine keeps the waits it has, in [`Waits`], so that it can cancel
//! them as it is dropped: their tasks are woken, and their next polls
//! select a live port again. A wait dropped or
//! cancelled on any thread takes its packet back from the system, unless
//! the engine has taken the packet from the port already, in which case
//! the engine lets go of the wait as it delivers it. Native packets
//! reference the object; a pool wait owns a duplicate through rundown.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::os::windows::io::BorrowedHandle;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker};

use crate::engine::{Iocp, Shared};
use crate::sys;

mod native;
mod pool;
use native::Native;
use pool::Pool;

/// A routing choice, not an owner of a runtime or port.
static FOREIGN: Mutex<Weak<Shared>> = Mutex::new(Weak::new());

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn notify(waker: Waker) {
    // The waker may belong to an unrelated executor. Do not unwind past
    // packets already removed from the port, or interrupt its shutdown.
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake())) {
        // Even dropping a user-supplied panic payload can unwind. On a
        // failed relay this boundary can be inside a Win32 callback.
        std::mem::forget(payload);
    }
}

/// Makes the current engine's completion port the process-wide fallback
/// for handle waits started on threads without a ruio engine. Call this
/// inside the runtime that will keep driving the port. The setting neither
/// keeps it alive nor starts a thread. A local engine always takes priority.
///
/// This covers process handles and the completion events of portable file
/// and pipe I/O, not socket readiness. Replacing or clearing the setting
/// does not move or cancel waits already armed. If their engine shuts
/// down, pending waits are woken to rearm on the next poll.
///
/// # Errors
///
/// `Unsupported` if no engine is current; the setting is unchanged.
pub fn set_foreign_handle_port() -> io::Result<()> {
    let engine = Iocp::current().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::Unsupported,
            "select the foreign handle port inside its ruio runtime",
        )
    })?;
    *lock(&FOREIGN) = Arc::downgrade(engine.shared());
    Ok(())
}

/// Stops routing new off-runtime handle waits to the selected port.
pub fn clear_foreign_handle_port() {
    *lock(&FOREIGN) = Weak::new();
}

/// A wait for a handle to be signaled, which any thread may hold and poll:
/// it runs on the current port, or the process's foreign handle port.
/// The engine receiving the signal wakes the task that polled it last.
/// Dropped or cancelled on any thread, it takes its packet back; an engine
/// dropped first cancels the waits it has and wakes their tasks, whose next
/// polls start them again where they are.
///
/// [`poll_wait`](HandleWait::poll_wait) starts it, and is ready once the
/// handle has been signaled since; the wait is then idle, for the next poll
/// to start again. Native wait packets are preferred and can be reused.
/// Without those packets, Windows' thread pool can relay signals for
/// events, processes and threads, without a dedicated ruio waiter thread.
#[derive(Default)]
pub struct HandleWait {
    slot: Option<Arc<Slot>>,
}

/// A wait's packet, and where it stands, which the wait shares with the
/// engine that has it.
pub(crate) struct Slot {
    packet: Packet,
    state: Mutex<State>,
}

enum Packet {
    // Taken on drop only when the packet is safe to recycle.
    Native(Option<Native>),
    Pool(Pool),
}

enum Retraction {
    Idle,
    Queued,
    Failed(io::Error),
}

impl Packet {
    fn associate(
        &self,
        port: &Arc<Shared>,
        target: BorrowedHandle<'_>,
        key: usize,
    ) -> io::Result<bool> {
        match self {
            Self::Native(packet) => packet.as_ref().unwrap().associate(port, target, key),
            Self::Pool(pool) => pool.associate(port, target, key),
        }
    }

    fn retract(&self, remove_signaled: bool) -> Retraction {
        match self {
            Self::Native(packet) => {
                if packet.as_ref().unwrap().retract(remove_signaled) {
                    Retraction::Idle
                } else {
                    Retraction::Queued
                }
            }
            Self::Pool(pool) => pool.retract(remove_signaled),
        }
    }
}

enum State {
    /// The packet is idle.
    Idle,
    /// The packet waits for the handle, to post to the port of `engine`,
    /// whose turn then wakes `waker`.
    Waiting { engine: Arc<Shared>, waker: Waker },
    /// The handle signaled, or the one-shot pool relay could not post.
    Ready(io::Result<()>),
    /// The wait is gone but retirement of its packet is unconfirmed.
    /// Do not rearm or pool it unless delivery confirms retirement.
    Retired,
}

impl HandleWait {
    /// A wait that has not started.
    pub const fn new() -> Self {
        Self { slot: None }
    }

    /// Whether the wait has started, and the handle has not been signaled
    /// since.
    pub fn is_waiting(&self) -> bool {
        self.slot
            .as_ref()
            .is_some_and(|slot| matches!(*slot.lock(), State::Waiting { .. }))
    }

    /// Waits for `handle` to be signaled: starts the wait on the current
    /// port, or the foreign handle port if there is no current one, keeps `cx`'s
    /// waker to wake once the handle is, and is ready then. A handle
    /// signaled already makes it ready at once. The wait is idle once it
    /// has been ready, and the next poll starts it again.
    ///
    /// Polled again while it waits, the wait goes on where it started,
    /// whichever thread polls it, and wakes the task of the latest poll; if
    /// the engine it started on was dropped meanwhile, which woke its task,
    /// it starts again where it is polled.
    ///
    /// # Errors
    ///
    /// `Unsupported` if no live port is selected or the fallback cannot
    /// wait on this kind of object. Other errors from duplicating,
    /// registering or delivering a handle wait are passed through.
    pub fn poll_wait(
        &mut self,
        cx: &mut Context<'_>,
        handle: BorrowedHandle<'_>,
    ) -> Poll<io::Result<()>> {
        let mut next = cx.waker().clone();
        if let Some(slot) = &self.slot {
            let mut state = slot.lock();
            match &mut *state {
                State::Waiting { waker, .. } => {
                    // Drop the replaced waker after releasing the lock.
                    std::mem::swap(waker, &mut next);
                    return Poll::Pending;
                }
                State::Ready(_) => {
                    let State::Ready(result) = std::mem::replace(&mut *state, State::Idle) else {
                        unreachable!()
                    };
                    return Poll::Ready(result);
                }
                State::Idle => {}
                State::Retired => {
                    drop(state);
                    self.slot = None;
                }
            }
        }
        let current = Iocp::current();
        let foreign;
        let (port, registry) = if let Some(engine) = &current {
            let port = engine.shared();
            (port, port.waits.lock())
        } else {
            let selected = lock(&FOREIGN);
            foreign = selected.upgrade().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::Unsupported,
                    "no ruio port is set for the handle wait",
                )
            })?;
            // Acquire admission before releasing the selection. A switch
            // to a new port cannot race shutdown of the selected port
            // between lookup and registration.
            let gate = foreign.waits.lock();
            drop(selected);
            (&foreign, gate)
        };
        let slot = match &self.slot {
            Some(slot) => slot,
            None => self.slot.insert(Arc::new(Slot::new()?)),
        };
        if slot.start(port, handle, next, registry)? {
            return Poll::Ready(Ok(()));
        }
        Poll::Pending
    }

    /// Ends the wait, if it has started, and forgets a signal it was to
    /// return: the next poll starts it again.
    pub fn cancel(&mut self) {
        let Some(slot) = &self.slot else {
            return;
        };
        if !slot.withdraw() {
            // The engine has taken the packet, and lets go of the slot as it
            // delivers it: the next wait makes a slot of its own.
            self.slot = None;
        }
    }
}

impl Drop for HandleWait {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl fmt::Debug for HandleWait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HandleWait")
            .field("waiting", &self.is_waiting())
            .finish()
    }
}

impl Slot {
    /// A slot with an idle packet: one a dropped wait left, or a new one.
    fn new() -> io::Result<Self> {
        let packet = match sys::WaitPacketApi::get() {
            Some(api) => Packet::Native(Some(Native::new(api)?)),
            None => Packet::Pool(Pool::default()),
        };
        Ok(Self {
            packet,
            state: Mutex::new(State::Idle),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    /// The key the slot's packet carries to the port: its address.
    fn key(self: &Arc<Self>) -> usize {
        Arc::as_ptr(self).addr()
    }

    /// Associates the packet and publishes its slot under the same gate
    /// that shutdown closes and delivery uses to look up the key.
    fn start(
        self: &Arc<Self>,
        engine: &Arc<Shared>,
        handle: BorrowedHandle<'_>,
        waker: Waker,
        mut registry: MutexGuard<'_, Registry>,
    ) -> io::Result<bool> {
        let key = self.key();
        if registry.closed {
            drop(registry);
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the wait's completion port has shut down",
            ));
        }
        // Count the possible packet before the system can post it: the
        // engine checks this count without taking the registry lock.
        registry.armed.insert(key, Arc::clone(self));
        engine
            .waits
            .count
            .store(registry.armed.len(), Ordering::SeqCst);
        let result = self.packet.associate(engine, handle, key);
        if matches!(result, Ok(false)) {
            *self.lock() = State::Waiting {
                engine: Arc::clone(engine),
                waker,
            };
        } else {
            engine.waits.remove(&mut registry, key);
        }
        drop(registry);
        result
    }

    /// Takes the packet back from the system, if it waits or lies in the
    /// port, and says whether no packet follows: true, unless the engine
    /// has taken the packet from the port already, and delivers it.
    fn withdraw(self: &Arc<Self>) -> bool {
        let engine = {
            let mut state = self.lock();
            match &*state {
                State::Waiting { engine, .. } => Arc::clone(engine),
                State::Ready(_) => {
                    *state = State::Idle;
                    return true;
                }
                State::Idle => return true,
                State::Retired => return false,
            }
        };
        let mut registry = engine.waits.lock();
        // Delivery may have removed the key while we acquired the gate.
        // In that case it owns the final state transition: don't reuse
        // the slot for another wait.
        if !registry.armed.contains_key(&self.key()) {
            return false;
        }
        let retracted = !matches!(self.packet.retract(true), Retraction::Queued);
        let state = if retracted {
            engine.waits.remove(&mut registry, self.key());
            State::Idle
        } else {
            State::Retired
        };
        let saved = self.finish(state);
        drop(registry);
        drop(saved);
        retracted
    }

    /// Publish the outcome and return the waker so neither waking nor
    /// dropping it runs under an internal lock.
    fn finish(&self, next: State) -> Option<Waker> {
        let old = std::mem::replace(&mut *self.lock(), next);
        match old {
            State::Waiting { waker, .. } => Some(waker),
            _ => None,
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        if matches!(
            self.state.get_mut().unwrap_or_else(PoisonError::into_inner),
            State::Idle | State::Ready(_)
        ) && let Packet::Native(packet) = &mut self.packet
            && let Some(packet) = packet.take()
        {
            packet.recycle();
        }
    }
}

/// The waits an engine has: those whose packets wait to post to its port,
/// or lie in it, by their keys.
#[derive(Default)]
pub(crate) struct Waits {
    registry: Mutex<Registry>,
    /// How many there are, which the engine's turn reads without the lock.
    count: AtomicUsize,
}

#[derive(Default)]
struct Registry {
    closed: bool,
    armed: HashMap<usize, Arc<Slot>>,
}

impl Waits {
    fn lock(&self) -> MutexGuard<'_, Registry> {
        lock(&self.registry)
    }

    /// How many waits the engine has.
    pub(crate) fn count(&self) -> usize {
        self.count.load(Ordering::SeqCst)
    }

    fn remove(&self, registry: &mut Registry, key: usize) -> Option<Arc<Slot>> {
        let slot = registry.armed.remove(&key)?;
        self.count.store(registry.armed.len(), Ordering::SeqCst);
        Some(slot)
    }

    /// Delivers the packet of the wait `key`, which a turn took from the
    /// port: its task is woken, and the engine lets go of it.
    pub(crate) fn signaled(&self, key: usize) {
        self.complete(key, Ok(()), None);
    }

    fn failed(&self, key: usize, generation: usize, error: io::Error) {
        self.complete(key, Err(error), Some(generation));
    }

    fn complete(&self, key: usize, outcome: io::Result<()>, generation: Option<usize>) {
        let mut registry = self.lock();
        if let Some(generation) = generation
            && !registry.armed.get(&key).is_some_and(|slot| {
                matches!(
                    &slot.packet, Packet::Pool(pool) if pool.is_generation(generation)
                )
            })
        {
            // A failed post has no kernel packet pinning its slot key.
            // Cancel or shutdown already collected this arm's error.
            return;
        }
        let Some(slot) = self.remove(&mut registry, key) else {
            return;
        };
        if let Packet::Pool(pool) = &slot.packet {
            pool.released();
        }
        let waker = slot.finish(State::Ready(outcome));
        drop(registry);
        if let Some(waker) = waker {
            notify(waker);
        }
    }

    /// Cancels the waits whose packets the system has not posted yet, and
    /// wakes their tasks, as the engine is dropped; those whose packets lie
    /// in the port are delivered as the engine takes what is left there.
    pub(crate) fn cancel_all(&self) {
        let mut woken = Vec::new();
        let mut pool = Vec::new();
        {
            let mut registry = self.lock();
            registry.closed = true;
            registry.armed.retain(|&key, slot| match &slot.packet {
                Packet::Pool(_) => {
                    pool.push((key, Arc::clone(slot)));
                    true
                }
                Packet::Native(packet) if packet.as_ref().unwrap().retract(false) => {
                    woken.extend(slot.finish(State::Idle));
                    false
                }
                Packet::Native(_) => true,
            });
            self.count.store(registry.armed.len(), Ordering::SeqCst);
        }
        // Admission is now closed. Join pool callbacks without holding the
        // registry gate; unrelated foreign waiters must not be blocked by
        // a queued callback. Preserve posted signals for the final drain.
        for (key, slot) in pool {
            let next = match slot.packet.retract(false) {
                Retraction::Queued => continue,
                Retraction::Idle => State::Idle,
                Retraction::Failed(err) => State::Ready(Err(err)),
            };
            let mut registry = self.lock();
            if self.remove(&mut registry, key).is_some() {
                woken.extend(slot.finish(next));
            }
        }
        for waker in woken {
            notify(waker);
        }
    }

    /// A failed or timed-out final drain has nobody left to deliver these
    /// packets. The closed registry can no longer reuse their keys, which
    /// the kernel merely copies; the packets themselves must not be pooled.
    pub(crate) fn retire_remaining(&self) {
        let remaining = {
            let mut registry = self.lock();
            debug_assert!(registry.closed);
            let remaining = std::mem::take(&mut registry.armed);
            self.count.store(0, Ordering::SeqCst);
            remaining
        };
        for slot in remaining.into_values() {
            if let Some(waker) = slot.finish(State::Retired) {
                notify(waker);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future, poll_fn};
    use std::os::windows::io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle};
    use std::pin::pin;
    use std::ptr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::task::{Context, Poll, Wake, Waker};
    use std::thread;
    use std::time::{Duration, Instant};

    use ruio_engine::{Build, Engine};

    use super::{HandleWait, Slot};
    use crate::engine::{Builder, Iocp};
    use crate::sys;

    /// Exercise the relay on native CI without changing process-wide
    /// capability discovery or the independent fine timer.
    fn pool_wait() -> HandleWait {
        HandleWait {
            slot: Some(Arc::new(Slot {
                packet: super::Packet::Pool(super::Pool::default()),
                state: std::sync::Mutex::new(super::State::Idle),
            })),
        }
    }

    /// A waker that counts its wakes.
    struct Woken(AtomicUsize);

    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn task() -> (Arc<Woken>, Waker) {
        let woken = Arc::new(Woken(AtomicUsize::new(0)));
        (Arc::clone(&woken), Waker::from(woken))
    }

    /// A thread that exits once told to, whose handle is signaled then.
    fn thread_to_end() -> (thread::JoinHandle<()>, mpsc::Sender<()>) {
        let (end, ending) = mpsc::channel::<()>();
        let thread = thread::spawn(move || {
            let _ = ending.recv();
        });
        (thread, end)
    }

    /// Turns `engine` until `woken` has been woken, for up to five seconds.
    fn turn_until_woken(engine: &Iocp, woken: &Woken) {
        let started = Instant::now();
        while woken.0.load(Ordering::SeqCst) == 0 {
            assert!(started.elapsed() < Duration::from_secs(5), "never woken");
            engine.park(Some(Duration::from_millis(50))).unwrap();
        }
    }

    #[test]
    fn a_wait_ends_once_its_handle_is_signaled() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (thread, end) = thread_to_end();
        let (woken, waker) = task();
        let mut cx = Context::from_waker(&waker);
        let mut wait = HandleWait::new();
        assert!(wait.poll_wait(&mut cx, thread.as_handle()).is_pending());
        assert!(wait.is_waiting());
        end.send(()).unwrap();
        turn_until_woken(&engine, &woken);
        assert!(matches!(
            wait.poll_wait(&mut cx, thread.as_handle()),
            Poll::Ready(Ok(()))
        ));
        assert!(!wait.is_waiting());
        assert_eq!(engine.shared().waits.count(), 0);
        thread.join().unwrap();
    }

    #[test]
    fn a_handle_signaled_already_ends_the_wait_at_once() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (thread, end) = thread_to_end();
        end.send(()).unwrap();
        while !thread.is_finished() {
            thread::sleep(Duration::from_millis(1));
        }
        let (_, waker) = task();
        let mut cx = Context::from_waker(&waker);
        let mut wait = HandleWait::new();
        for _ in 0..3 {
            assert!(matches!(
                wait.poll_wait(&mut cx, thread.as_handle()),
                Poll::Ready(Ok(()))
            ));
        }
        // No packet was left in the port for a turn to take.
        assert_eq!(engine.shared().waits.count(), 0);
        assert!(!engine.has_work());
        thread.join().unwrap();
    }

    #[test]
    fn a_wait_starts_again_once_it_has_ended() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (woken, waker) = task();
        let mut cx = Context::from_waker(&waker);
        let mut wait = HandleWait::new();
        for _ in 0..3 {
            woken.0.store(0, Ordering::SeqCst);
            let (thread, end) = thread_to_end();
            assert!(wait.poll_wait(&mut cx, thread.as_handle()).is_pending());
            end.send(()).unwrap();
            turn_until_woken(&engine, &woken);
            assert_eq!(woken.0.load(Ordering::SeqCst), 1);
            assert!(wait.poll_wait(&mut cx, thread.as_handle()).is_ready());
            thread.join().unwrap();
        }
    }

    #[test]
    fn a_wait_dropped_on_another_thread_leaves_the_engine_nothing() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (thread, end) = thread_to_end();
        let (woken, waker) = task();
        let mut wait = HandleWait::new();
        assert!(
            wait.poll_wait(&mut Context::from_waker(&waker), thread.as_handle())
                .is_pending()
        );
        assert_eq!(engine.shared().waits.count(), 1);
        thread::spawn(move || drop(wait)).join().unwrap();
        assert_eq!(engine.shared().waits.count(), 0);
        end.send(()).unwrap();
        thread.join().unwrap();
        // Nothing comes to the port, so the park waits out its timeout.
        let started = Instant::now();
        engine.park(Some(Duration::from_millis(30))).unwrap();
        assert!(started.elapsed() >= Duration::from_millis(30));
        assert_eq!(woken.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_wait_polled_on_another_thread_wakes_its_task_there() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (thread, end) = thread_to_end();
        let (_, waker) = task();
        let mut wait = HandleWait::new();
        assert!(
            wait.poll_wait(&mut Context::from_waker(&waker), thread.as_handle())
                .is_pending()
        );
        // A thread with no engine of its own polls the wait that goes on on
        // this engine's port, and waits to be woken.
        let handle = thread.as_handle().try_clone_to_owned().unwrap();
        let waiter = thread::spawn(move || {
            let (woken, waker) = task();
            let mut cx = Context::from_waker(&waker);
            assert!(wait.poll_wait(&mut cx, handle.as_handle()).is_pending());
            let started = Instant::now();
            while woken.0.load(Ordering::SeqCst) == 0 {
                assert!(started.elapsed() < Duration::from_secs(5), "never woken");
                thread::sleep(Duration::from_millis(1));
            }
            assert!(wait.poll_wait(&mut cx, handle.as_handle()).is_ready());
        });
        thread::sleep(Duration::from_millis(20));
        end.send(()).unwrap();
        while !waiter.is_finished() {
            engine.park(Some(Duration::from_millis(10))).unwrap();
        }
        waiter.join().unwrap();
        thread.join().unwrap();
    }

    #[test]
    fn a_dropped_engine_cancels_its_waits_which_start_again_elsewhere() {
        let (thread, end) = thread_to_end();
        let (woken, waker) = task();
        let mut cx = Context::from_waker(&waker);
        let mut wait = HandleWait::new();
        {
            let first = Builder::new().build().unwrap();
            let _entered = first.enter();
            assert!(wait.poll_wait(&mut cx, thread.as_handle()).is_pending());
        }
        // The first engine is gone, and woke the task as it went.
        assert_eq!(woken.0.load(Ordering::SeqCst), 1);
        assert!(!wait.is_waiting());
        let second = Builder::new().build().unwrap();
        let _entered = second.enter();
        assert!(wait.poll_wait(&mut cx, thread.as_handle()).is_pending());
        end.send(()).unwrap();
        while woken.0.load(Ordering::SeqCst) < 2 {
            second.park(Some(Duration::from_millis(50))).unwrap();
        }
        assert!(wait.poll_wait(&mut cx, thread.as_handle()).is_ready());
        thread.join().unwrap();
    }

    #[test]
    fn retaining_the_port_does_not_admit_waits_after_engine_shutdown() {
        let engine = Builder::new().build().unwrap();
        let port = Arc::clone(engine.shared());
        drop(engine);
        let (thread, end) = thread_to_end();
        let slot = Arc::new(Slot::new().unwrap());
        let error = slot
            .start(
                &port,
                thread.as_handle(),
                Waker::noop().clone(),
                port.waits.lock(),
            )
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
        assert_eq!(port.waits.count(), 0);
        end.send(()).unwrap();
        thread.join().unwrap();
    }

    #[test]
    fn a_dequeued_packet_cannot_complete_a_replacement_wait() {
        check_stale_packet(HandleWait::new());
    }

    #[test]
    fn a_dequeued_pool_post_cannot_complete_a_replacement_wait() {
        check_stale_packet(pool_wait());
    }

    fn check_stale_packet(mut wait: HandleWait) {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let (first, signal_first) = thread_to_end();
        let (second, signal_second) = thread_to_end();
        let (old, old_waker) = task();
        let (new, new_waker) = task();
        assert!(
            wait.poll_wait(&mut Context::from_waker(&old_waker), first.as_handle())
                .is_pending()
        );
        signal_first.send(()).unwrap();
        let limit = Instant::now() + Duration::from_secs(5);
        while !engine.has_work() {
            assert!(Instant::now() < limit, "packet never arrived");
            thread::yield_now();
        }
        wait.cancel();
        let mut cx = Context::from_waker(&new_waker);
        assert!(wait.poll_wait(&mut cx, second.as_handle()).is_pending());
        engine.submit().unwrap();
        assert_eq!(old.0.load(Ordering::SeqCst), 0);
        assert_eq!(new.0.load(Ordering::SeqCst), 0);
        signal_second.send(()).unwrap();
        turn_until_woken(&engine, &new);
        assert!(matches!(
            wait.poll_wait(&mut cx, second.as_handle()),
            Poll::Ready(Ok(()))
        ));
        first.join().unwrap();
        second.join().unwrap();
    }

    #[test]
    fn pool_wait_preserves_an_auto_reset_signal_after_the_borrow_ends() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        let mut wait = pool_wait();
        let (woken, waker) = task();
        let mut cx = Context::from_waker(&waker);
        // SAFETY: unnamed auto-reset event with default security, initially set.
        let raw = unsafe { sys::CreateEventW(ptr::null(), 0, 1, ptr::null()) };
        assert!(!raw.is_null());
        // SAFETY: CreateEventW transferred this handle.
        let event = unsafe { OwnedHandle::from_raw_handle(raw) };
        assert!(matches!(
            wait.poll_wait(&mut cx, event.as_handle()),
            Poll::Ready(Ok(()))
        ));
        assert!(!engine.has_work());
        let producer = event.try_clone().unwrap();
        assert!(wait.poll_wait(&mut cx, event.as_handle()).is_pending());
        drop(event);
        // SAFETY: the producer still owns a handle to the same event.
        assert_ne!(unsafe { sys::SetEvent(producer.as_raw_handle()) }, 0);
        turn_until_woken(&engine, &woken);
        assert!(matches!(
            wait.poll_wait(&mut cx, producer.as_handle()),
            Poll::Ready(Ok(()))
        ));
        assert!(
            wait.poll_wait(&mut cx, producer.as_handle()).is_pending(),
            "the signal is consumed once"
        );
        wait.cancel();
        assert_eq!(engine.shared().waits.count(), 0);
    }

    #[test]
    fn pool_wait_rejects_a_mutex_without_acquiring_it() {
        let engine = Builder::new().build().unwrap();
        let _entered = engine.enter();
        // SAFETY: unnamed unowned mutex with default security.
        let raw = unsafe { sys::CreateMutexW(ptr::null(), 0, ptr::null()) };
        assert!(!raw.is_null());
        // SAFETY: CreateMutexW transferred this handle.
        let mutex = unsafe { OwnedHandle::from_raw_handle(raw) };
        let mut wait = pool_wait();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(wait.poll_wait(&mut cx, mutex.as_handle()),
            Poll::Ready(Err(err)) if err.kind() == std::io::ErrorKind::Unsupported));
        assert_eq!(engine.shared().waits.count(), 0);
        let (thread, end) = thread_to_end();
        assert!(wait.poll_wait(&mut cx, thread.as_handle()).is_pending());
        wait.cancel();
        drop(end);
        thread.join().unwrap();
    }

    #[cfg(panic = "unwind")]
    #[test]
    fn a_panicking_waker_cannot_strand_other_waits_at_shutdown() {
        struct Panics;
        impl Wake for Panics {
            fn wake(self: Arc<Self>) {
                panic!("foreign waker panicked");
            }
        }
        let (thread, end) = thread_to_end();
        let (woken, waker) = task();
        let (mut one, mut two) = (HandleWait::new(), HandleWait::new());
        {
            let engine = Builder::new().build().unwrap();
            let _entered = engine.enter();
            let bad = Waker::from(Arc::new(Panics));
            assert!(
                one.poll_wait(&mut Context::from_waker(&bad), thread.as_handle())
                    .is_pending()
            );
            assert!(
                two.poll_wait(&mut Context::from_waker(&waker), thread.as_handle())
                    .is_pending()
            );
        }
        assert_eq!(woken.0.load(Ordering::SeqCst), 1);
        end.send(()).unwrap();
        thread.join().unwrap();
    }

    #[test]
    fn a_wait_with_no_engine_current_is_unsupported() {
        let (thread, end) = thread_to_end();
        let mut wait = HandleWait::new();
        let polled = pin!(poll_fn(|cx| wait.poll_wait(cx, thread.as_handle())));
        let (_, waker) = task();
        match polled.poll(&mut Context::from_waker(&waker)) {
            Poll::Ready(Err(err)) => assert_eq!(err.kind(), std::io::ErrorKind::Unsupported),
            other => panic!("the wait gave {other:?}"),
        }
        end.send(()).unwrap();
        thread.join().unwrap();
    }
}
