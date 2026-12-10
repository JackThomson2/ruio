//! WASI Preview 1 (`poll_oneoff`) readiness engine.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(ruio_wasm_threads)]
use std::sync::{Condvar, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use ruio_engine::{Build, Engine, LocalWaker, Unpark, WakeTimers, Window};

use crate::sys::{self, EVENTTYPE_CLOCK, Event, Subscription};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Sentinel `userdata` used for the internal clock subscription in `poll_oneoff`.
const CLOCK_USERDATA: u64 = u64::MAX;

/// Starting poll quantum when `wasm32-wasip1-threads` has active fd waits
/// (WASI p1 has no cross-thread wakeable fd, so bounded quanta ensure remote
/// unparks still make prompt progress).
#[cfg(ruio_wasm_threads)]
const INITIAL_THREAD_QUANTUM: Duration = Duration::from_micros(250);
#[cfg(ruio_wasm_threads)]
const MAX_THREAD_QUANTUM: Duration = Duration::from_millis(2);

thread_local! {
    static CURRENT: RefCell<Vec<Rc<Inner>>> = const { RefCell::new(Vec::new()) };
}

/// Readiness direction for a WASI Preview 1 descriptor wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interest {
    /// Wait for the descriptor to become readable (`EVENTTYPE_FD_READ`).
    Readable,
    /// Wait for the descriptor to become writable (`EVENTTYPE_FD_WRITE`).
    Writable,
}

/// One stored waker, using the executor's non-atomic [`LocalWaker`] fast path
/// when available.
enum StoredWaker {
    Local { data: *const (), local: LocalWaker },
    Foreign(Waker),
}

impl StoredWaker {
    fn from_waker(waker: &Waker, local: Option<LocalWaker>) -> Self {
        if let Some(local) = local
            && std::ptr::eq(waker.vtable(), local.vtable)
        {
            let data = waker.data();
            // SAFETY: `local` came from `Engine::set_local_waker` and `waker`
            // carries `local.vtable`.
            if unsafe { (local.retain)(data) } {
                return Self::Local { data, local };
            }
        }
        Self::Foreign(waker.clone())
    }

    fn will_wake(&self, other: &Waker) -> bool {
        match self {
            Self::Local { data, local } => {
                std::ptr::eq(other.vtable(), local.vtable) && std::ptr::eq(other.data(), *data)
            }
            Self::Foreign(waker) => waker.will_wake(other),
        }
    }

    fn wake(self) {
        let this = std::mem::ManuallyDrop::new(self);
        match &*this {
            Self::Local { data, local } => {
                // SAFETY: `retain` succeeded when constructed and `ManuallyDrop`
                // prevents `Drop` from releasing a second time.
                unsafe { (local.wake_release)(*data) };
            }
            Self::Foreign(waker) => {
                // SAFETY: `ManuallyDrop` transfers ownership of `waker` out once.
                let waker = unsafe { std::ptr::read(waker) };
                waker.wake();
            }
        }
    }
}

impl Drop for StoredWaker {
    fn drop(&mut self) {
        if let Self::Local { data, local } = *self {
            // SAFETY: `retain` succeeded when constructed and `wake` did not run.
            unsafe { (local.release)(data) };
        }
    }
}

/// State of one registered descriptor readiness wait in the slab.
struct WaitEntry {
    generation: u32,
    state: EntryState,
}

enum EntryState {
    Vacant(Option<usize>),
    Pending {
        fd: u32,
        interest: Interest,
        waker: StoredWaker,
    },
    Ready(io::Result<()>),
}

#[derive(Default)]
struct WaitTable {
    entries: Vec<WaitEntry>,
    free: Option<usize>,
    pending_count: usize,
}

impl WaitTable {
    fn pack_key(index: usize, generation: u32) -> u64 {
        ((generation as u64) << 32) | (index as u64)
    }

    fn unpack_key(key: u64) -> (usize, u32) {
        ((key & 0xffff_ffff) as usize, (key >> 32) as u32)
    }

    fn insert(&mut self, fd: u32, interest: Interest, waker: StoredWaker) -> u64 {
        let state = EntryState::Pending {
            fd,
            interest,
            waker,
        };
        let (index, generation) = if let Some(index) = self.free {
            let entry = &mut self.entries[index];
            let EntryState::Vacant(next) = std::mem::replace(&mut entry.state, state) else {
                unreachable!("free list entry must be vacant");
            };
            self.free = next;
            (index, entry.generation)
        } else {
            let index = self.entries.len();
            self.entries.push(WaitEntry {
                generation: 1,
                state,
            });
            (index, 1)
        };
        self.pending_count += 1;
        Self::pack_key(index, generation)
    }

    fn replace_waker(
        &mut self,
        key: u64,
        waker: &Waker,
        local: Option<LocalWaker>,
    ) -> Option<io::Result<()>> {
        let (index, generation) = Self::unpack_key(key);
        let entry = self.entries.get_mut(index)?;
        if entry.generation != generation {
            return None;
        }
        match &mut entry.state {
            EntryState::Pending { waker: saved, .. } => {
                if !saved.will_wake(waker) {
                    *saved = StoredWaker::from_waker(waker, local);
                }
                None
            }
            EntryState::Ready(_) => {
                let EntryState::Ready(res) =
                    std::mem::replace(&mut entry.state, EntryState::Vacant(self.free))
                else {
                    unreachable!();
                };
                entry.generation = entry.generation.wrapping_add(1).max(1);
                self.free = Some(index);
                Some(res)
            }
            EntryState::Vacant(_) => None,
        }
    }

    fn remove(&mut self, key: u64) {
        let (index, generation) = Self::unpack_key(key);
        let Some(entry) = self.entries.get_mut(index) else {
            return;
        };
        if entry.generation != generation {
            return;
        }
        let prev = std::mem::replace(&mut entry.state, EntryState::Vacant(self.free));
        if matches!(prev, EntryState::Pending { .. }) {
            self.pending_count -= 1;
        }
        entry.generation = entry.generation.wrapping_add(1).max(1);
        self.free = Some(index);
        drop(prev);
    }

    fn collect_subs(&self, out: &mut Vec<Subscription>) {
        out.clear();
        for (index, entry) in self.entries.iter().enumerate() {
            if let EntryState::Pending { fd, interest, .. } = entry.state {
                let key = Self::pack_key(index, entry.generation);
                out.push(sys::fd_sub(key, fd, interest == Interest::Writable));
            }
        }
    }

    fn complete(&mut self, key: u64, result: io::Result<()>) -> Option<StoredWaker> {
        let (index, generation) = Self::unpack_key(key);
        let entry = self.entries.get_mut(index)?;
        if entry.generation != generation {
            return None;
        }
        if !matches!(entry.state, EntryState::Pending { .. }) {
            return None;
        }
        self.pending_count -= 1;
        let EntryState::Pending { waker, .. } =
            std::mem::replace(&mut entry.state, EntryState::Ready(result))
        else {
            unreachable!();
        };
        Some(waker)
    }

    fn fail_all(&mut self) -> Vec<StoredWaker> {
        let mut wakers = Vec::with_capacity(self.pending_count);
        for entry in &mut self.entries {
            if matches!(entry.state, EntryState::Pending { .. }) {
                let err = io::Error::new(io::ErrorKind::BrokenPipe, "the WASI engine shut down");
                let EntryState::Pending { waker, .. } =
                    std::mem::replace(&mut entry.state, EntryState::Ready(Err(err)))
                else {
                    unreachable!();
                };
                wakers.push(waker);
            }
        }
        self.pending_count = 0;
        wakers
    }
}

/// Cross-thread / re-entrant wake state shared with [`Unparker`].
#[derive(Debug, Default)]
struct Notify {
    notified: AtomicBool,
    #[cfg(ruio_wasm_threads)]
    lock: Mutex<()>,
    #[cfg(ruio_wasm_threads)]
    condvar: Condvar,
}

impl Notify {
    fn unpark(&self) {
        if !self.notified.swap(true, Ordering::SeqCst) {
            #[cfg(ruio_wasm_threads)]
            {
                drop(self.lock.lock().unwrap_or_else(PoisonError::into_inner));
                self.condvar.notify_one();
            }
        }
    }
}

pub(crate) struct Inner {
    id: u64,
    notify: Arc<Notify>,
    timers: WakeTimers,
    local_waker: Cell<Option<LocalWaker>>,
    waiters: RefCell<WaitTable>,
    subs: RefCell<Vec<Subscription>>,
    events: RefCell<Vec<Event>>,
}

impl Inner {
    fn poll_fds(&self, deadline_ns: Option<u64>, immediate: bool) -> io::Result<bool> {
        let mut subs = self.subs.borrow_mut();
        self.waiters.borrow().collect_subs(&mut subs);
        if subs.is_empty() {
            if immediate {
                return Ok(false);
            }
            if let Some(deadline_ns) = deadline_ns {
                subs.push(sys::clock_sub(CLOCK_USERDATA, deadline_ns));
            } else {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "cannot park indefinitely on single-threaded WASI without an armed timer or fd wait",
                ));
            }
        } else if immediate {
            subs.push(sys::immediate_clock_sub(CLOCK_USERDATA));
        } else if let Some(deadline_ns) = deadline_ns {
            subs.push(sys::clock_sub(CLOCK_USERDATA, deadline_ns));
        }

        let mut events = self.events.borrow_mut();
        if events.len() < subs.len() {
            events.resize(subs.len(), Event::default());
        }
        let n = sys::poll(&subs, &mut events)?;
        let mut woke_any = false;
        let mut to_wake = Vec::new();
        {
            let mut waiters = self.waiters.borrow_mut();
            for ev in &events[..n] {
                if ev.userdata == CLOCK_USERDATA || ev.type_ == EVENTTYPE_CLOCK {
                    continue;
                }
                let res = sys::check(ev.error);
                if let Some(waker) = waiters.complete(ev.userdata, res) {
                    to_wake.push(waker);
                    woke_any = true;
                }
            }
        }
        drop(events);
        drop(subs);
        for waker in to_wake {
            waker.wake();
        }
        Ok(woke_any)
    }
}

/// The WASI Preview 1 I/O engine, driving `poll_oneoff` for descriptor
/// readiness and monotonic timers.
///
/// On `wasm32-wasip1-threads`, parks with no pending descriptor waits use
/// `Condvar` (`memory.atomic.wait`) for immediate cross-thread wakeups, while
/// parks with active descriptor waits bound each `poll_oneoff` slice so remote
/// unparks still wake promptly.
pub struct WasiP1 {
    inner: Rc<Inner>,
}

impl WasiP1 {
    fn new() -> Self {
        Self {
            inner: Rc::new(Inner {
                id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
                notify: Arc::default(),
                timers: WakeTimers::default(),
                local_waker: Cell::new(None),
                waiters: RefCell::new(WaitTable::default()),
                subs: RefCell::new(Vec::new()),
                events: RefCell::new(Vec::new()),
            }),
        }
    }

    /// A handle for registering descriptor readiness waits on this engine.
    pub fn handle(&self) -> Handle {
        Handle(Rc::downgrade(&self.inner))
    }
}

impl Drop for WasiP1 {
    fn drop(&mut self) {
        let wakers = self.inner.waiters.borrow_mut().fail_all();
        for waker in wakers {
            waker.wake();
        }
    }
}

impl fmt::Debug for WasiP1 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WasiP1")
            .field("id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

impl Engine for WasiP1 {
    type Builder = Builder;
    type Unparker = Unparker;
    type Entered = Entered;

    const SPINS: bool = false;

    fn id(&self) -> u64 {
        self.inner.id
    }

    fn monotonic_now() -> Duration {
        Duration::from_nanos(sys::monotonic_nanos())
    }

    fn submit(&self) -> io::Result<()> {
        if self.inner.waiters.borrow().pending_count > 0 {
            let _ = self.inner.poll_fds(None, true)?;
        }
        self.inner.timers.fire_due(Self::monotonic_now);
        Ok(())
    }

    fn has_work(&self) -> bool {
        self.inner.notify.notified.load(Ordering::Acquire)
            || self
                .inner
                .timers
                .window()
                .is_some_and(|w| w.earliest() <= Self::monotonic_now())
    }

    fn park(&self, timeout: Option<Duration>) -> io::Result<()> {
        let now = Self::monotonic_now();
        let after = timeout.map(|timeout| now.saturating_add(timeout));
        let until = match (after, self.inner.timers.window().map(Window::roundest)) {
            (Some(after), Some(armed)) => Some(after.min(armed)),
            (after, armed) => after.or(armed),
        };

        if self.inner.notify.notified.swap(false, Ordering::SeqCst) {
            if self.inner.waiters.borrow().pending_count > 0 {
                let _ = self.inner.poll_fds(None, true)?;
            }
            self.inner.timers.fire_due(Self::monotonic_now);
            return Ok(());
        }

        if let Some(deadline) = until
            && deadline <= now
        {
            if self.inner.waiters.borrow().pending_count > 0 {
                let _ = self.inner.poll_fds(None, true)?;
            }
            self.inner.timers.fire_due(Self::monotonic_now);
            return Ok(());
        }

        #[cfg(not(ruio_wasm_threads))]
        {
            let deadline_ns = until.map(|d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
            let _ = self.inner.poll_fds(deadline_ns, false)?;
        }

        #[cfg(ruio_wasm_threads)]
        {
            if self.inner.waiters.borrow().pending_count == 0 {
                let notify = &self.inner.notify;
                let mut guard = notify.lock.lock().unwrap_or_else(PoisonError::into_inner);
                while !notify.notified.swap(false, Ordering::SeqCst) {
                    guard = match until {
                        None => notify
                            .condvar
                            .wait(guard)
                            .unwrap_or_else(PoisonError::into_inner),
                        Some(until) => {
                            let left = until.saturating_sub(Self::monotonic_now());
                            if left.is_zero() {
                                break;
                            }
                            notify
                                .condvar
                                .wait_timeout(guard, left)
                                .unwrap_or_else(PoisonError::into_inner)
                                .0
                        }
                    };
                }
                drop(guard);
            } else {
                let mut quantum = INITIAL_THREAD_QUANTUM;
                while !self.inner.notify.notified.swap(false, Ordering::SeqCst) {
                    let now = Self::monotonic_now();
                    if let Some(deadline) = until
                        && now >= deadline
                    {
                        break;
                    }
                    let slice_end = now.saturating_add(quantum);
                    let target = match until {
                        Some(deadline) => deadline.min(slice_end),
                        None => slice_end,
                    };
                    let deadline_ns = u64::try_from(target.as_nanos()).unwrap_or(u64::MAX);
                    if self.inner.poll_fds(Some(deadline_ns), false)? {
                        break;
                    }
                    quantum = (quantum * 2).min(MAX_THREAD_QUANTUM);
                }
            }
        }

        self.inner.timers.fire_due(Self::monotonic_now);
        Ok(())
    }

    fn wake_at(&self, deadline: Duration) -> io::Result<()> {
        self.inner.timers.request(Window::new(deadline, deadline));
        Ok(())
    }

    fn timer_fired(&self) -> bool {
        self.inner.timers.timer_fired()
    }

    fn set_wheel_wake(&self, window: Option<Window>) -> io::Result<()> {
        self.inner.timers.set_wheel(window);
        Ok(())
    }

    fn wheel_fired(&self) -> bool {
        self.inner.timers.wheel_fired()
    }

    fn unparker(&self) -> Unparker {
        Unparker {
            notify: Arc::clone(&self.inner.notify),
        }
    }

    fn enter(&self) -> Entered {
        CURRENT.with(|stack| stack.borrow_mut().push(Rc::clone(&self.inner)));
        Entered {
            _thread: PhantomData,
        }
    }

    unsafe fn set_local_waker(&self, local: LocalWaker) {
        self.inner.local_waker.set(Some(local));
    }
}

/// Configures and creates a [`WasiP1`] engine.
#[derive(Clone, Debug, Default)]
pub struct Builder {
    _private: (),
}

impl Builder {
    /// A builder with the default configuration.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Build for Builder {
    type Engine = WasiP1;

    fn shutdown_timeout(self, _timeout: Duration) -> Self {
        self
    }

    fn build(&self) -> io::Result<WasiP1> {
        Ok(WasiP1::new())
    }
}

/// Wakes a [`WasiP1`] engine from any thread or re-entrant callback.
#[derive(Clone, Debug)]
pub struct Unparker {
    notify: Arc<Notify>,
}

impl Unpark for Unparker {
    fn unpark(&self) {
        self.notify.unpark();
    }
}

/// Keeps a [`WasiP1`] engine current on its thread until dropped.
#[derive(Debug)]
#[must_use = "the engine is current only until the guard is dropped"]
pub struct Entered {
    _thread: PhantomData<Rc<()>>,
}

impl Drop for Entered {
    fn drop(&mut self) {
        let _ = CURRENT.try_with(|stack| {
            let _ = stack.borrow_mut().pop();
        });
    }
}

/// Thread-local handle to a [`WasiP1`] engine for awaiting descriptor
/// readiness.
#[derive(Clone)]
pub struct Handle(Weak<Inner>);

impl Handle {
    /// Returns the thread's current [`WasiP1`] engine handle, if any.
    pub fn current() -> Option<Self> {
        CURRENT.with(|stack| {
            stack
                .borrow()
                .last()
                .map(|inner| Self(Rc::downgrade(inner)))
        })
    }

    /// Waits for `fd` to report `interest` readiness in `poll_oneoff`.
    pub fn ready(&self, fd: u32, interest: Interest) -> Readiness {
        Readiness {
            engine: self.0.clone(),
            fd,
            interest,
            key: None,
        }
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle").finish_non_exhaustive()
    }
}

/// Future waiting for one WASI Preview 1 descriptor readiness event.
#[must_use = "a readiness wait does nothing until polled"]
pub struct Readiness {
    engine: Weak<Inner>,
    fd: u32,
    interest: Interest,
    key: Option<u64>,
}

impl Future for Readiness {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(inner) = this.engine.upgrade() else {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "the WASI engine has shut down",
            )));
        };
        let local = inner.local_waker.get();
        let mut waiters = inner.waiters.borrow_mut();
        if let Some(key) = this.key {
            if let Some(res) = waiters.replace_waker(key, cx.waker(), local) {
                this.key = None;
                return Poll::Ready(res);
            }
            return Poll::Pending;
        }
        let waker = StoredWaker::from_waker(cx.waker(), local);
        this.key = Some(waiters.insert(this.fd, this.interest, waker));
        Poll::Pending
    }
}

impl Drop for Readiness {
    fn drop(&mut self) {
        if let Some(key) = self.key.take()
            && let Some(inner) = self.engine.upgrade()
        {
            inner.waiters.borrow_mut().remove(key);
        }
    }
}

impl fmt::Debug for Readiness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Readiness")
            .field("fd", &self.fd)
            .field("interest", &self.interest)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wasip1_keeps_the_engine_contract() {
        ruio_engine::conformance::check::<WasiP1>(&Builder::new());
    }
}
