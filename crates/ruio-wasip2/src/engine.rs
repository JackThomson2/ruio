//! WASI Preview 2 (`wasi:io/poll`) readiness engine.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use ruio_engine::{Build, Engine, LocalWaker, Unpark, WakeTimers, Window};
use wasip2::clocks::monotonic_clock;
use wasip2::io::poll::{self, Pollable};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static CURRENT: RefCell<Vec<Rc<Inner>>> = const { RefCell::new(Vec::new()) };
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

struct PollEntry {
    generation: u32,
    state: EntryState,
}

enum EntryState {
    Vacant(Option<usize>),
    Pending {
        pollable: Pollable,
        waker: StoredWaker,
    },
    Ready(io::Result<()>),
}

#[derive(Default)]
struct PollTable {
    entries: Vec<PollEntry>,
    free: Option<usize>,
    pending_count: usize,
}

impl PollTable {
    fn pack_key(index: usize, generation: u32) -> u64 {
        ((generation as u64) << 32) | (index as u64)
    }

    fn unpack_key(key: u64) -> (usize, u32) {
        ((key & 0xffff_ffff) as usize, (key >> 32) as u32)
    }

    fn insert(&mut self, pollable: Pollable, waker: StoredWaker) -> u64 {
        let state = EntryState::Pending { pollable, waker };
        let (index, generation) = if let Some(index) = self.free {
            let entry = &mut self.entries[index];
            let EntryState::Vacant(next) = std::mem::replace(&mut entry.state, state) else {
                unreachable!("free list entry must be vacant");
            };
            self.free = next;
            (index, entry.generation)
        } else {
            let index = self.entries.len();
            self.entries.push(PollEntry {
                generation: 1,
                state,
            });
            (index, 1)
        };
        self.pending_count += 1;
        Self::pack_key(index, generation)
    }

    fn poll_existing(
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
            EntryState::Pending {
                pollable,
                waker: saved,
            } => {
                if pollable.ready() {
                    self.pending_count -= 1;
                    let prev = std::mem::replace(&mut entry.state, EntryState::Vacant(self.free));
                    entry.generation = entry.generation.wrapping_add(1).max(1);
                    self.free = Some(index);
                    drop(prev);
                    return Some(Ok(()));
                }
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
        // Drops `Pollable` immediately so child resources are released before parents.
        drop(prev);
    }

    /// Probes every pending pollable non-blockingly and collects ready wakers.
    fn drain_ready(&mut self, out: &mut Vec<StoredWaker>) {
        out.clear();
        for entry in &mut self.entries {
            let is_ready = match &entry.state {
                EntryState::Pending { pollable, .. } => pollable.ready(),
                _ => false,
            };
            if is_ready {
                self.pending_count -= 1;
                let EntryState::Pending { pollable, waker } =
                    std::mem::replace(&mut entry.state, EntryState::Ready(Ok(())))
                else {
                    unreachable!();
                };
                drop(pollable);
                out.push(waker);
            }
        }
    }

    /// Blocks in `wasi:io/poll::poll` over all pending pollables plus an
    /// optional deadline pollable, completing every ready entry.
    fn block_poll(
        &mut self,
        timer: Option<&Pollable>,
        slot_map: &mut Vec<usize>,
        out: &mut Vec<StoredWaker>,
    ) {
        slot_map.clear();
        out.clear();
        let mut refs: Vec<&Pollable> =
            Vec::with_capacity(self.pending_count + usize::from(timer.is_some()));
        for (index, entry) in self.entries.iter().enumerate() {
            if let EntryState::Pending { pollable, .. } = &entry.state {
                slot_map.push(index);
                refs.push(pollable);
            }
        }
        let io_len = refs.len();
        if let Some(timer) = timer {
            refs.push(timer);
        }
        if refs.is_empty() {
            return;
        }
        let ready_indices = poll::poll(&refs);
        drop(refs);
        for ready_idx in ready_indices {
            let ready_idx = ready_idx as usize;
            if ready_idx >= io_len {
                continue;
            }
            let slot = slot_map[ready_idx];
            let entry = &mut self.entries[slot];
            if matches!(entry.state, EntryState::Pending { .. }) {
                self.pending_count -= 1;
                let EntryState::Pending { pollable, waker } =
                    std::mem::replace(&mut entry.state, EntryState::Ready(Ok(())))
                else {
                    unreachable!();
                };
                drop(pollable);
                out.push(waker);
            }
        }
    }

    fn fail_all(&mut self) -> Vec<StoredWaker> {
        let mut wakers = Vec::with_capacity(self.pending_count);
        for entry in &mut self.entries {
            if matches!(entry.state, EntryState::Pending { .. }) {
                let err = io::Error::new(io::ErrorKind::BrokenPipe, "the WASI engine shut down");
                let EntryState::Pending { pollable, waker } =
                    std::mem::replace(&mut entry.state, EntryState::Ready(Err(err)))
                else {
                    unreachable!();
                };
                drop(pollable);
                wakers.push(waker);
            }
        }
        self.pending_count = 0;
        wakers
    }
}

struct Inner {
    id: u64,
    notified: Arc<AtomicBool>,
    timers: WakeTimers,
    local_waker: Cell<Option<LocalWaker>>,
    table: RefCell<PollTable>,
    slot_scratch: RefCell<Vec<usize>>,
}

/// The WASI Preview 2 I/O engine, driving `wasi:io/poll::poll` for sockets,
/// streams, custom `Pollable`s, and monotonic timers.
pub struct WasiP2 {
    inner: Rc<Inner>,
}

impl WasiP2 {
    fn new() -> Self {
        Self {
            inner: Rc::new(Inner {
                id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
                notified: Arc::new(AtomicBool::new(false)),
                timers: WakeTimers::default(),
                local_waker: Cell::new(None),
                table: RefCell::new(PollTable::default()),
                slot_scratch: RefCell::new(Vec::new()),
            }),
        }
    }

    /// A handle for awaiting [`Pollable`]s on this engine.
    pub fn handle(&self) -> Handle {
        Handle(Rc::downgrade(&self.inner))
    }
}

impl Drop for WasiP2 {
    fn drop(&mut self) {
        let wakers = self.inner.table.borrow_mut().fail_all();
        for waker in wakers {
            waker.wake();
        }
    }
}

impl fmt::Debug for WasiP2 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WasiP2")
            .field("id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

impl Engine for WasiP2 {
    type Builder = Builder;
    type Unparker = Unparker;
    type Entered = Entered;

    const SPINS: bool = false;

    fn id(&self) -> u64 {
        self.inner.id
    }

    fn monotonic_now() -> Duration {
        Duration::from_nanos(monotonic_clock::now())
    }

    fn submit(&self) -> io::Result<()> {
        let mut to_wake = Vec::new();
        {
            let mut table = self.inner.table.borrow_mut();
            if table.pending_count > 0 {
                table.drain_ready(&mut to_wake);
            }
        }
        for waker in to_wake {
            waker.wake();
        }
        self.inner.timers.fire_due(Self::monotonic_now);
        Ok(())
    }

    fn has_work(&self) -> bool {
        self.inner.notified.load(Ordering::Acquire)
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

        if self.inner.notified.swap(false, Ordering::SeqCst)
            || until.is_some_and(|deadline| deadline <= now)
        {
            return self.submit();
        }

        let has_io = self.inner.table.borrow().pending_count > 0;
        if !has_io && until.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "cannot park indefinitely on single-threaded WASI Preview 2 without an armed timer or pollable",
            ));
        }

        let timer_pollable = until.map(|deadline| {
            let ns = u64::try_from(deadline.as_nanos()).unwrap_or(u64::MAX);
            monotonic_clock::subscribe_instant(ns)
        });
        let mut to_wake = Vec::new();
        {
            let mut table = self.inner.table.borrow_mut();
            let mut scratch = self.inner.slot_scratch.borrow_mut();
            table.block_poll(timer_pollable.as_ref(), &mut scratch, &mut to_wake);
        }
        drop(timer_pollable);
        for waker in to_wake {
            waker.wake();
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
            notified: Arc::clone(&self.inner.notified),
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

/// Configures and creates a [`WasiP2`] engine.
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
    type Engine = WasiP2;

    fn shutdown_timeout(self, _timeout: Duration) -> Self {
        self
    }

    fn build(&self) -> io::Result<WasiP2> {
        Ok(WasiP2::new())
    }
}

/// Wakes a [`WasiP2`] engine.
#[derive(Clone, Debug)]
pub struct Unparker {
    notified: Arc<AtomicBool>,
}

impl Unpark for Unparker {
    fn unpark(&self) {
        self.notified.store(true, Ordering::SeqCst);
    }
}

/// Keeps a [`WasiP2`] engine current on its thread until dropped.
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

/// Thread-local handle to a [`WasiP2`] engine for awaiting [`Pollable`]s.
#[derive(Clone)]
pub struct Handle(Weak<Inner>);

impl Handle {
    /// Returns the thread's current [`WasiP2`] engine handle, if any.
    pub fn current() -> Option<Self> {
        CURRENT.with(|stack| {
            stack
                .borrow()
                .last()
                .map(|inner| Self(Rc::downgrade(inner)))
        })
    }

    /// Awaits `pollable` until `wasi:io/poll::poll` reports it ready.
    ///
    /// Dropping the returned [`Ready`] future immediately drops `pollable`,
    /// preserving WASI 0.2's child-before-parent resource drop invariant.
    pub fn ready(&self, pollable: Pollable) -> Ready {
        Ready {
            engine: self.0.clone(),
            state: ReadyState::Init(pollable),
        }
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle").finish_non_exhaustive()
    }
}

enum ReadyState {
    Init(Pollable),
    Registered(u64),
    Done,
}

/// Future waiting for one WASI Preview 2 [`Pollable`] to become ready.
#[must_use = "a pollable wait does nothing until polled"]
pub struct Ready {
    engine: Weak<Inner>,
    state: ReadyState,
}

impl Unpin for Ready {}

impl Future for Ready {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match std::mem::replace(&mut this.state, ReadyState::Done) {
            ReadyState::Init(pollable) => {
                if pollable.ready() {
                    drop(pollable);
                    return Poll::Ready(Ok(()));
                }
                let Some(inner) = this.engine.upgrade() else {
                    drop(pollable);
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "the WASI engine has shut down",
                    )));
                };
                let local = inner.local_waker.get();
                let waker = StoredWaker::from_waker(cx.waker(), local);
                let key = inner.table.borrow_mut().insert(pollable, waker);
                this.state = ReadyState::Registered(key);
                Poll::Pending
            }
            ReadyState::Registered(key) => {
                let Some(inner) = this.engine.upgrade() else {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "the WASI engine has shut down",
                    )));
                };
                let local = inner.local_waker.get();
                if let Some(res) = inner
                    .table
                    .borrow_mut()
                    .poll_existing(key, cx.waker(), local)
                {
                    return Poll::Ready(res);
                }
                this.state = ReadyState::Registered(key);
                Poll::Pending
            }
            ReadyState::Done => panic!("Ready polled after completion"),
        }
    }
}

impl Drop for Ready {
    fn drop(&mut self) {
        if let ReadyState::Registered(key) = std::mem::replace(&mut self.state, ReadyState::Done)
            && let Some(inner) = self.engine.upgrade()
        {
            inner.table.borrow_mut().remove(key);
        }
    }
}

impl fmt::Debug for Ready {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ready").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wasip2_keeps_the_engine_contract() {
        ruio_engine::conformance::check::<WasiP2>(&Builder::new());
    }
}
