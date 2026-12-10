//! The engine: a completion port, the thread's current engine, and turning
//! the port.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io;
use std::mem::{self, MaybeUninit};
use std::ptr;
use std::rc::Rc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use ruio_engine::{Build, Engine, LocalWaker, Unpark, WakeTimers, Window};

use crate::portable::ready::{self, Afd};
use crate::portable::wait::Waits;
use crate::{op, sys};

/// The completion key of the packets unparks post.
const WAKE: usize = 0;

/// The completion key of the handles associated with the port, under which
/// their operations complete.
const IO: usize = 1;

/// The completion key of the packets the engine's fine timer posts.
const TIMER: usize = 2;

/// The completion key of the packets that the waits of [`HandleWait`]s
/// post, which carry the waits' keys.
///
/// [`HandleWait`]: crate::portable::HandleWait
pub(crate) const SIGNALED: usize = 3;

/// The completion key of the engine's handle of the AFD driver, under
/// which the polls of [`ReadyWait`]s complete, each carrying its slot.
///
/// [`ReadyWait`]: crate::portable::ReadyWait
pub(crate) const AFD: usize = 4;

/// How many operations may finish during the calls that start them between
/// two turns of the port: as many as the executor runs tasks between two.
/// Such an operation costs no turn, so a task whose operations all finish
/// so would otherwise never let the port be turned, nor another task run.
pub(crate) const AT_ONCE: u32 = 64;

/// The most completions a turn takes from the port at once.
const BATCH: usize = 64;

/// The engine is awake and no unpark permit is pending.
const EMPTY: u8 = 0;
/// The engine is entering or blocked inside `GetQueuedCompletionStatusEx`.
const PARKED: u8 = 1;
/// An unpark arrived; the permit stays sticky until consumed.
const NOTIFIED: u8 = 2;

/// After an empty probe, check at least every sixteenth busy turn. A slow
/// batch must not buy another fifteen slow batches before I/O is serviced:
/// probe at the first scheduling point past the time limit as well.
const MAX_SKIPS: u8 = 15;
const MAX_PROBE_DELAY: Duration = Duration::from_micros(32);

/// A skip spends a turn; it never extends the time measured from the probe.
#[derive(Clone, Copy)]
struct Quiet {
    until: Duration,
    remaining: u8,
    pending: usize,
}

/// The ID of the next engine.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// The point the engines' clock counts from: its first reading.
static EPOCH: OnceLock<Instant> = OnceLock::new();

thread_local! {
    /// The engine the thread entered last, for what is made on the thread
    /// without being handed one.
    static CURRENT: RefCell<Option<Iocp>> = const { RefCell::new(None) };
}

/// An engine on an I/O completion port; see the [crate] documentation.
///
/// Like any engine, it belongs to the thread that made it, and so do the
/// files, pipes and sockets associated with its port. A clone is the same
/// engine. Dropping the last clone, once those files, pipes and sockets
/// are gone, waits for the operations still in flight to complete.
///
/// ```compile_fail
/// fn assert_send<T: Send>() {}
/// assert_send::<ruio_iocp::Iocp>();
/// ```
#[derive(Clone)]
pub struct Iocp {
    inner: Rc<Inner>,
}

struct Inner {
    id: u64,
    shared: Arc<Shared>,
    /// Completions that a check for work took from the port, which the next
    /// turn delivers.
    stash: RefCell<Vec<sys::OverlappedEntry>>,
    /// Fast flag avoiding `RefCell` borrows on `stash` when empty.
    has_stash: Cell<bool>,
    /// Only an empty nonblocking dequeue while tasks are runnable sets this.
    quiet: Cell<Option<Quiet>>,
    #[cfg(test)]
    dequeues: Cell<usize>,
    timers: WakeTimers,
    /// The timer that wakes the port when a wait's deadline comes, where
    /// the system has one finer than the tick its own waits end at.
    fine: Option<FineTimer>,
    /// How much room a window needs for a park to wait for it by its own
    /// timeout, at a tick of Windows' timer within the window, rather than
    /// by the fine timer; see [`room_for_a_tick`].
    tick_room: Option<Duration>,
    /// Whether a park waits for every window by its own timeout, a narrow
    /// one too; see [`Builder::coalesce_timer`].
    coalesce_timer: bool,
    /// Thread-local operations whose completions have not been delivered.
    /// AFD counts its polls separately: another thread can rearm one.
    in_flight: Cell<usize>,
    /// How many operations have finished during the calls that started
    /// them since the port was last turned.
    at_once: Cell<u32>,
    /// The operations in flight that were left to finish by themselves,
    /// which no future's drop cancels.
    detached: op::DetachedOps,
    /// The operations in flight that are cancelled if they have not
    /// completed by their deadlines.
    deadlines: op::Deadlines,
    /// Thread-local cache of recycled operation slot allocations.
    slots: op::SlotCache,
    /// Fast thread-local waker callbacks supplied by the owning executor.
    local: Cell<Option<LocalWaker>>,
    /// Whether the engine is being dropped, when completions wake nothing.
    closing: Cell<bool>,
    /// How long dropping the engine waits for the operations in flight.
    shutdown_timeout: Duration,
}

/// What an engine shares with its unparkers and with the waits that other
/// threads may hold: the port, which the last of them to go closes, so that
/// an unpark never posts to a handle that has been closed, whose value may
/// name another object by then.
pub(crate) struct Shared {
    port: sys::Handle,
    /// Tracks EMPTY / PARKED / NOTIFIED so unpark only posts a WAKE packet
    /// when the engine thread is parked. A stale WAKE packet arriving after
    /// consumption is ignored.
    state: AtomicU8,
    /// The waits whose packets are to post to the port, or lie in it.
    pub(crate) waits: Waits,
    /// Socket polls submitted to this port, from any thread.
    pub(crate) afd: Afd,
}

// SAFETY: a completion port's handle may be used from any thread, and the
// flag is atomic.
unsafe impl Send for Shared {}

// SAFETY: as for `Send`; several threads posting to one port at once is
// what ports are for.
unsafe impl Sync for Shared {}

impl Shared {
    #[inline]
    fn is_notified(&self) -> bool {
        self.state.load(Ordering::Acquire) == NOTIFIED
    }

    /// Marks the engine as about to block in `GetQueuedCompletionStatusEx`.
    /// Returns `false` if an unpark is already waiting, consuming its permit.
    #[inline]
    fn begin_park(&self) -> bool {
        if self
            .state
            .compare_exchange(EMPTY, PARKED, Ordering::SeqCst, Ordering::Acquire)
            .is_ok()
        {
            return true;
        }
        // An unpark beat us; consume it with SeqCst so subsequent remote work
        // reads observe everything published before the unpark.
        self.state.swap(EMPTY, Ordering::SeqCst);
        false
    }

    /// Leaves the parked state after a blocking dequeue, returning whether an
    /// unpark arrived while parked (and was consumed).
    #[inline]
    fn end_park(&self) -> bool {
        self.state.swap(EMPTY, Ordering::SeqCst) == NOTIFIED
    }

    /// Consumes a pending unpark permit without issuing an atomic RMW when no
    /// unpark arrived.
    #[inline]
    fn consume_notified(&self) -> bool {
        self.is_notified() && self.state.swap(EMPTY, Ordering::SeqCst) == NOTIFIED
    }

    fn unpark(&self) {
        if self.state.swap(NOTIFIED, Ordering::SeqCst) != PARKED {
            return;
        }
        // SAFETY: the port is open while `self` is.
        let _ = unsafe { sys::PostQueuedCompletionStatus(self.port, 0, WAKE, ptr::null_mut()) };
    }

    /// The port.
    pub(crate) fn port(&self) -> sys::Handle {
        self.port
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        // SAFETY: the port is open, and nothing can use it once its last
        // holder is gone.
        unsafe { sys::CloseHandle(self.port) };
    }
}

/// The time on the engines' clock: a monotonic one, counted from its first
/// reading.
pub(crate) fn now() -> Duration {
    let epoch = *EPOCH.get_or_init(Instant::now);
    Instant::now().saturating_duration_since(epoch)
}

/// How many milliseconds there are until `deadline`, a time on the engines'
/// clock, rounded up so that a wait for them does not end early, and short
/// of `INFINITE`.
fn milliseconds_until(deadline: Duration) -> u32 {
    if deadline.is_zero() {
        return 0;
    }
    let left = deadline
        .saturating_sub(now())
        .as_nanos()
        .div_ceil(1_000_000);
    u32::try_from(left).map_or(sys::INFINITE - 1, |ms| ms.min(sys::INFINITE - 1))
}

/// How much room a window needs for a park to wait for it by its own
/// timeout, which ends at the first tick of Windows' timer once its
/// milliseconds have passed, so that the system wakes the thread for it
/// together with every other timer due by that tick: the longest a tick
/// takes, 15.625 ms on most machines, whatever finer ticks a process has
/// asked for, and the millisecond a timeout is rounded up to. `None` if the
/// system will not say how long a tick takes.
fn room_for_a_tick() -> Option<Duration> {
    let (mut adjustment, mut increment, mut disabled) = (0, 0, 0);
    let known = sys::GetSystemTimeAdjustment(&mut adjustment, &mut increment, &mut disabled) != 0;
    let tick = Duration::from_nanos(u64::from(increment) * 100);
    (known && !tick.is_zero()).then(|| tick + Duration::from_millis(1))
}

/// The earlier of two deadlines, times on the engines' clock, where none is
/// never.
fn earlier(a: Option<Duration>, b: Option<Duration>) -> Option<Duration> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// A timer that ends a wait on the port when its deadline comes, rather
/// than at the tick of Windows' timer after it, which may be 15 ms later:
/// a high-resolution waitable timer, and the wait completion packet
/// through which its expiry is posted to the port.
///
/// The packet waits for the timer, not for a deadline, so a timer that is
/// set anew while the packet waits takes one call. Once the timer has
/// expired, the packet lies in the port until a turn takes it, and is then
/// associated again the next time the timer is set.
struct FineTimer {
    api: &'static sys::WaitPacketApi,
    timer: sys::Handle,
    packet: sys::Handle,
    state: Cell<FineState>,
    /// How many times the timer has been set, for tests.
    #[cfg(test)]
    sets: Cell<usize>,
}

#[derive(Clone, Copy)]
enum FineState {
    Unassociated,
    /// The timer was stopped, but the packet may still be waiting or queued.
    Stopped,
    /// The timer was set, and the packet is waiting or queued.
    Armed(Duration),
}

impl FineTimer {
    /// A timer of the finest kind the system has, and a packet for it, or
    /// `None` where the system has not both, as before Windows 10's
    /// version 1803: waits there end at the ticks of Windows' timer.
    fn new() -> Option<Self> {
        let api = sys::WaitPacketApi::get()?;
        // SAFETY: a timer with no name and the default security.
        let timer = unsafe {
            sys::CreateWaitableTimerExW(
                ptr::null(),
                ptr::null(),
                sys::CREATE_WAITABLE_TIMER_HIGH_RESOLUTION,
                sys::TIMER_ALL_ACCESS,
            )
        };
        if timer.is_null() {
            return None;
        }
        let mut packet = ptr::null_mut();
        // SAFETY: the handle is written to `packet` during the call, and
        // the packet gets the default attributes.
        let status = unsafe { (api.create)(&mut packet, sys::GENERIC_ALL, ptr::null()) };
        if status < sys::STATUS_SUCCESS || packet.is_null() {
            // SAFETY: the timer was just made, and nothing else has it.
            unsafe { sys::CloseHandle(timer) };
            return None;
        }
        Some(Self {
            api,
            timer,
            packet,
            state: Cell::new(FineState::Unassociated),
            #[cfg(test)]
            sets: Cell::new(0),
        })
    }

    /// Prepares the fine wake for a blocking dequeue. With no fine deadline,
    /// stop the timer but leave the packet associated. If expiry raced with
    /// stopping or resetting the timer, the dequeue consumes the stale
    /// packet and the next wait can associate it anew.
    fn prepare(&self, port: sys::Handle, deadline: Option<Duration>) {
        let state = self.state.get();
        let Some(deadline) = deadline else {
            if matches!(state, FineState::Armed(_)) {
                // SAFETY: the engine owns the open timer. Stopping it
                // neither removes a queued packet nor ends an association.
                if unsafe { sys::CancelWaitableTimer(self.timer) } != 0 {
                    self.state.set(FineState::Stopped);
                }
            }
            return;
        };
        if matches!(state, FineState::Armed(at) if at == deadline) {
            return;
        }
        let due = sys::relative_due(deadline.saturating_sub(now()));
        // SAFETY: the timer is open, and the time is read during the call;
        // it has no period, no completion routine, and wakes no system.
        let set =
            unsafe { sys::SetWaitableTimer(self.timer, &due, 0, ptr::null(), ptr::null(), 0) };
        if set == 0 {
            return;
        }
        #[cfg(test)]
        self.sets.set(self.sets.get() + 1);
        if !matches!(state, FineState::Unassociated) || self.associate(port) {
            self.state.set(FineState::Armed(deadline));
        }
    }

    fn associate(&self, port: sys::Handle) -> bool {
        // SAFETY: the packet is idle, the port and timer are open, and the
        // key is not a pointer. No already-signaled indication is needed.
        let status = unsafe {
            (self.api.associate)(
                self.packet,
                port,
                self.timer,
                ptr::without_provenance_mut(TIMER),
                ptr::null_mut(),
                sys::STATUS_SUCCESS,
                0,
                ptr::null_mut(),
            )
        };
        // An already signaled timer posts immediately. It is still the
        // dequeue, not the association, that makes the packet reusable.
        status >= sys::STATUS_SUCCESS
    }

    /// Records that a turn took the packet the timer posted, which is the
    /// engine's to associate again.
    fn taken(&self) {
        self.state.set(FineState::Unassociated);
    }
}

impl Drop for FineTimer {
    fn drop(&mut self) {
        // SAFETY: the packet is open. If still associated, retract it
        // before closing either handle.
        unsafe { (self.api.cancel)(self.packet, 1) };
        // SAFETY: both handles are owned exclusively by the engine.
        unsafe { sys::CloseHandle(self.packet) };
        // SAFETY: as for the packet.
        unsafe { sys::CloseHandle(self.timer) };
    }
}

impl Iocp {
    fn new(builder: &Builder) -> io::Result<Self> {
        // SAFETY: given no file and no port, this makes a port, for one
        // thread, or fails and returns null.
        let port = unsafe {
            sys::CreateIoCompletionPort(sys::INVALID_HANDLE_VALUE, ptr::null_mut(), 0, 1)
        };
        if port.is_null() {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            inner: Rc::new(Inner {
                id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
                shared: Arc::new(Shared {
                    port,
                    state: AtomicU8::new(EMPTY),
                    waits: Waits::default(),
                    afd: Afd::default(),
                }),
                stash: RefCell::default(),
                has_stash: Cell::new(false),
                quiet: Cell::new(None),
                #[cfg(test)]
                dequeues: Cell::new(0),
                timers: WakeTimers::default(),
                fine: FineTimer::new(),
                tick_room: room_for_a_tick(),
                coalesce_timer: builder.coalesce_timer,
                in_flight: Cell::new(0),
                at_once: Cell::new(0),
                detached: op::DetachedOps::default(),
                deadlines: op::Deadlines::default(),
                slots: op::SlotCache::default(),
                local: Cell::new(None),
                closing: Cell::new(false),
                shutdown_timeout: builder.shutdown_timeout,
            }),
        })
    }

    /// The engine the thread has entered, as a runtime enters its own while
    /// it runs, or `None` if it has entered none.
    pub fn current() -> Option<Self> {
        Self::with_current(Clone::clone)
    }

    /// Runs `f` with the thread's entered engine without cloning its `Rc`.
    #[inline]
    pub(crate) fn with_current<R>(f: impl FnOnce(&Self) -> R) -> Option<R> {
        CURRENT
            .try_with(|current| current.borrow().as_ref().map(f))
            .ok()
            .flatten()
    }

    /// Associates `handle`, opened for overlapped I/O, with the port, so
    /// that its operations complete there.
    pub(crate) fn associate(&self, handle: sys::Handle) -> io::Result<()> {
        // SAFETY: the handle and the port are open. A handle can be
        // associated with one port at most, and the system refuses another.
        let port = unsafe { sys::CreateIoCompletionPort(handle, self.inner.shared.port, IO, 0) };
        if port.is_null() {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Counts an operation the system took, whose completion is to come.
    pub(crate) fn started(&self) {
        let in_flight = &self.inner.in_flight;
        in_flight.set(in_flight.get() + 1);
    }

    /// Whether an overlapped operation, including a cancelled one, is
    /// still awaiting its packet.
    pub(crate) fn has_pending_io(&self) -> bool {
        self.inner.in_flight.get() != 0
    }

    /// Whether as many operations have finished during the calls that
    /// started them as may between two turns of the port.
    pub(crate) fn at_once_spent(&self) -> bool {
        self.inner.at_once.get() >= AT_ONCE
    }

    /// Counts an operation that finished during the call that started it.
    pub(crate) fn finished_at_once(&self) {
        let at_once = &self.inner.at_once;
        at_once.set(at_once.get() + 1);
    }

    /// The operations in flight that were left to finish by themselves.
    pub(crate) fn detached(&self) -> &op::DetachedOps {
        &self.inner.detached
    }

    /// The operations in flight that are cancelled if they have not
    /// completed by their deadlines.
    pub(crate) fn deadlines(&self) -> &op::Deadlines {
        &self.inner.deadlines
    }

    /// Thread-local recycled slot storage for overlapped operations.
    #[inline]
    pub(crate) fn slots(&self) -> &op::SlotCache {
        &self.inner.slots
    }

    /// The executor's thread-local waker callbacks, if registered.
    #[inline]
    pub(crate) fn local_waker(&self) -> Option<LocalWaker> {
        self.inner.local.get()
    }

    /// What the engine shares with other threads.
    pub(crate) fn shared(&self) -> &Arc<Shared> {
        &self.inner.shared
    }
}

impl Inner {
    /// Takes up to [`BATCH`] completions from the port into `entries`,
    /// waiting up to `milliseconds` for the first, and returns the initialized
    /// prefix.
    fn dequeue<'a>(
        &self,
        entries: &'a mut [MaybeUninit<sys::OverlappedEntry>; BATCH],
        milliseconds: u32,
    ) -> io::Result<&'a [sys::OverlappedEntry]> {
        #[cfg(test)]
        self.dequeues.set(self.dequeues.get() + 1);
        let mut removed: u32 = 0;
        // SAFETY: the port is open, and `entries` has room for the count it
        // is given.
        let ok = unsafe {
            sys::GetQueuedCompletionStatusEx(
                self.shared.port,
                entries.as_mut_ptr().cast(),
                BATCH as u32,
                &mut removed,
                milliseconds,
                0,
            )
        };
        if ok != 0 {
            let taken = (removed as usize).min(BATCH);
            // SAFETY: `GetQueuedCompletionStatusEx` initialized `taken` entries.
            return Ok(unsafe {
                std::slice::from_raw_parts(entries.as_ptr().cast::<sys::OverlappedEntry>(), taken)
            });
        }
        match sys::GetLastError() {
            sys::WAIT_TIMEOUT => Ok(&[]),
            code => Err(io::Error::from_raw_os_error(code as i32)),
        }
    }

    /// Delivers completions taken from the port, and says how many there
    /// were besides the fine timer's and wake packets.
    fn deliver(&self, entries: &[sys::OverlappedEntry]) -> usize {
        let mut delivered = entries.len();
        let local = self.local.get();
        let wake = !self.closing.get();
        for entry in entries {
            match entry.completion_key {
                WAKE => delivered -= 1,
                IO => {
                    self.in_flight.set(self.in_flight.get() - 1);
                    // SAFETY: a completion under the key of the handles is
                    // that of an operation `op` started on one, which the
                    // port hands back once.
                    unsafe {
                        op::complete(
                            entry,
                            &self.detached,
                            &self.deadlines,
                            &self.slots,
                            local,
                            wake,
                        );
                    }
                }
                TIMER => {
                    if let Some(fine) = &self.fine {
                        fine.taken();
                    }
                    delivered -= 1;
                }
                SIGNALED => self.shared.waits.signaled(entry.overlapped.addr()),
                AFD => {
                    // SAFETY: a completion under the key of the engine's
                    // handle of the AFD driver is that of a poll `ready`
                    // made through it, which the port hands back once.
                    unsafe { ready::complete(entry, &self.shared.afd, self.closing.get()) };
                }
                // Nothing posts under another key.
                _ => {}
            }
        }
        delivered
    }

    /// Delivers what a check for work took from the port and what the port
    /// has, waiting for a completion until `deadline`, a time on the
    /// engines' clock, or until the first tick of Windows' timer after
    /// `tick_after`, whichever comes first, or for ever if there is neither,
    /// unless the check took some already; then cancels the operations whose
    /// deadlines have come. The first of those deadlines ends a wait too, as
    /// `deadline` does. A turn that would not wait asks the port for nothing
    /// when the port can hold nothing for it, which it cannot while an
    /// operation has a deadline.
    ///
    /// Returns true only after a zero-time dequeue found the queue empty
    /// without delivering stashed packets. The idle shortcut is not a probe.
    fn turn(&self, deadline: Option<Duration>, tick_after: Option<Duration>) -> io::Result<bool> {
        self.quiet.set(None);
        self.at_once.set(0);
        let mut deadline = earlier(deadline, self.deadlines.first());
        let had_stash = self.has_stash.replace(false);
        if had_stash {
            let stashed = mem::take(&mut *self.stash.borrow_mut());
            self.deliver(&stashed);
            deadline = Some(Duration::ZERO);
        }
        let mut consumed_unpark = self.shared.consume_notified();
        if consumed_unpark {
            deadline = Some(Duration::ZERO);
        }
        let ends = earlier(deadline, tick_after);
        // The clock is not read for a turn that asks for no wait at all,
        // which is what the executor makes between its tasks.
        if self.pending() == 0 && ends.is_some_and(|ends| ends.is_zero() || ends <= now()) {
            self.timers.fire_due(now);
            return Ok(false);
        }
        let mut entries = [MaybeUninit::<sys::OverlappedEntry>::uninit(); BATCH];
        let probed_empty = loop {
            let mut milliseconds = ends.map_or(sys::INFINITE, milliseconds_until);
            let mut parked = false;
            if milliseconds > 0 {
                if self.shared.begin_park() {
                    parked = true;
                } else {
                    consumed_unpark = true;
                    milliseconds = 0;
                    if self.pending() == 0 {
                        break false;
                    }
                }
            }
            // A wait with a deadline ends by the fine timer's packet when
            // the deadline comes; its own timeout, which Windows counts in
            // milliseconds from a tick of its timer, stands behind that, and
            // alone ends a wait for the tick after `tick_after`.
            if milliseconds > 0
                && let Some(fine) = &self.fine
            {
                fine.prepare(self.shared.port, deadline);
            }
            let taken = match self.dequeue(&mut entries, milliseconds) {
                Ok(taken) => taken,
                Err(err) => {
                    if parked {
                        self.shared.end_park();
                    }
                    return Err(err);
                }
            };
            let woken_by_unpark = if parked {
                let notified = self.shared.end_park();
                if notified {
                    consumed_unpark = true;
                }
                notified
            } else {
                false
            };
            let delivered = self.deliver(taken);
            // A wait may end a little before its deadline, at a tick of
            // Windows' timer, by a stale wake packet, or by a packet of the
            // fine timer's from when it was set for another, so one that
            // delivered nothing waits out the rest.
            if delivered > 0 || woken_by_unpark || milliseconds == 0 {
                break taken.is_empty() && !had_stash && !consumed_unpark;
            }
        };
        self.timers.fire_due(now);
        self.deadlines.expire();
        Ok(probed_empty)
    }

    /// IOCP has no user-space indication that a kernel packet has arrived.
    /// An empty probe is a reason to space out further probes, not proof
    /// that the port is still empty. Only the runnable scheduler path
    /// accepts this bounded delay; it must not need a park to make progress.
    fn busy_turn(&self, clock: impl FnOnce() -> Duration) -> io::Result<()> {
        let pending = self.pending();
        if pending == 0 {
            self.quiet.set(None);
            self.at_once.set(0);
            if self.has_stash.get() {
                return self.turn(Some(Duration::ZERO), None).map(drop);
            }
            self.shared.consume_notified();
            self.timers.fire_due(now);
            return Ok(());
        }
        // Measure from before the probe: time in the kernel or servicing
        // deadlines afterwards must not extend the window. A deadline that
        // expires on this turn must not buy a delay after its cancellation.
        let at = clock();
        let deadline = self.first_deadline().unwrap_or(Duration::MAX);
        if let Some(mut quiet) = self.quiet.take()
            && pending == quiet.pending
            && at < quiet.until.min(deadline)
            && !self.has_stash.get()
            && !self.shared.is_notified()
        {
            self.at_once.set(0);
            quiet.remaining -= 1;
            if quiet.remaining != 0 {
                self.quiet.set(Some(quiet));
            }
            return Ok(());
        }
        let probed_empty = self.turn(Some(Duration::ZERO), None)?;
        if probed_empty && at < deadline {
            self.quiet.set(Some(Quiet {
                until: at.saturating_add(MAX_PROBE_DELAY).min(deadline),
                remaining: MAX_SKIPS,
                pending,
            }));
        }
        Ok(())
    }

    fn in_flight(&self) -> usize {
        self.in_flight.get() + self.shared.afd.in_flight()
    }

    fn pending(&self) -> usize {
        self.in_flight() + self.shared.waits.count()
    }

    /// The time a park waits for `window` until the first tick of Windows'
    /// timer after, by its own timeout: if the window has room for a tick,
    /// the last from which that tick still comes within the window, so that
    /// the wake is due for as many of the thread's timers as it can be; and
    /// otherwise its start, if the engine coalesces its timer.
    fn tick_after(&self, window: Window) -> Option<Duration> {
        let last = self
            .tick_room
            .and_then(|room| window.latest().checked_sub(room))
            .filter(|&last| last >= window.earliest());
        last.or(self.coalesce_timer.then_some(window.earliest()))
    }

    fn first_deadline(&self) -> Option<Duration> {
        earlier(
            self.timers.window().map(Window::earliest),
            self.deadlines.first(),
        )
    }

    /// Whether the timer's deadline or an operation's has passed.
    fn due(&self) -> bool {
        self.first_deadline()
            .is_some_and(|deadline| deadline <= now())
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        // The operations still in flight are those whose futures were
        // dropped, which cancelled them, those forgotten, and those left to
        // finish by themselves, which are cancelled here. A completion frees
        // the slot of an operation that no future has, buffer and all; one
        // that has not come by the timeout leaves its slot leaked, as the
        // system may still write to its buffer. What has come by then is
        // delivered however short the timeout: past it, a turn takes what
        // the port holds without waiting, until one delivers no operation.
        // The waits and the polls that other threads may hold are cancelled
        // too: their completions are delivered so, but for the waits whose
        // packets the system takes back.
        self.closing.set(true);
        self.detached.cancel();
        self.shared.waits.cancel_all();
        self.shared.afd.cancel_all();
        let deadline = now().saturating_add(self.shutdown_timeout);
        while self.pending() > 0 {
            let before = self.pending();
            let waits = now() < deadline;
            if self.turn(Some(deadline), None).is_err() {
                break;
            }
            if !waits && self.pending() == before {
                break;
            }
        }
        if self.shared.waits.count() != 0 {
            self.shared.waits.retire_remaining();
        }
        if self.shared.afd.in_flight() != 0 {
            self.shared.afd.retire_remaining();
        }
    }
}

impl Engine for Iocp {
    type Builder = Builder;
    type Unparker = Unparker;
    type Entered = Entered;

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
        self.inner.turn(Some(Duration::ZERO), None).map(drop)
    }

    // Not inline, short as it is: `busy_turn` is generic over the clock, so
    // inlining this would have the caller's crate build `busy_turn`, where
    // the engine's functions that are inlined into it here would be calls.
    fn turn_while_busy(&self) -> io::Result<()> {
        self.inner.busy_turn(now)
    }

    fn has_work(&self) -> bool {
        let inner = &self.inner;
        if inner.shared.is_notified() || inner.has_stash.get() || inner.due() {
            return true;
        }
        // No unpark has posted, so with no operation in flight and no wait's
        // packet to come the port holds no work, and is not asked.
        if inner.pending() == 0 {
            return false;
        }
        let mut entries = [MaybeUninit::<sys::OverlappedEntry>::uninit(); BATCH];
        match inner.dequeue(&mut entries, 0) {
            Ok([]) => false,
            Ok(taken) => {
                let mut stash = inner.stash.borrow_mut();
                for entry in taken {
                    match (&inner.fine, entry.completion_key) {
                        // The timer's packet is no work of its own: the
                        // deadline it was set for is, once it has come.
                        (Some(fine), TIMER) => fine.taken(),
                        // A stale wake packet from a raced unpark is no work.
                        (_, WAKE) => {}
                        _ => stash.push(*entry),
                    }
                }
                let stashed = !stash.is_empty();
                if stashed {
                    inner.has_stash.set(true);
                }
                stashed || inner.due()
            }
            // The next turn meets the error again, and reports it.
            Err(_) => true,
        }
    }

    fn park(&self, timeout: Option<Duration>) -> io::Result<()> {
        let inner = &self.inner;
        let after = timeout.map(|timeout| now().saturating_add(timeout));
        let armed = inner.timers.window();
        let tick_after = armed.and_then(|window| inner.tick_after(window));
        let fine = armed.filter(|_| tick_after.is_none()).map(Window::roundest);
        inner.turn(earlier(after, fine), tick_after).map(drop)
    }

    #[inline]
    fn wake_at(&self, deadline: Duration) -> io::Result<()> {
        self.wake_between(deadline, deadline)
    }

    /// Arms the timer for the window. A park waits for a window that has
    /// room for a tick of Windows' timer by its own timeout, until the
    /// first tick after the last time from which that tick still comes
    /// within the window, when the system ends the waits of other threads
    /// and programs due by then too; and for a narrower window by the fine
    /// timer, at its roundest time.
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

    #[inline]
    fn unparker(&self) -> Unparker {
        Unparker {
            shared: Arc::clone(&self.inner.shared),
        }
    }

    fn enter(&self) -> Entered {
        let previous = CURRENT
            .try_with(|current| current.replace(Some(self.clone())))
            .ok()
            .flatten();
        Entered { previous }
    }

    #[inline]
    unsafe fn set_local_waker(&self, local: LocalWaker) {
        self.inner.local.set(Some(local));
    }
}

impl fmt::Debug for Iocp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Iocp")
            .field("id", &self.inner.id)
            .field("in_flight", &self.inner.in_flight())
            .finish_non_exhaustive()
    }
}

/// Configures and creates an [`Iocp`].
#[derive(Clone, Debug)]
pub struct Builder {
    shutdown_timeout: Duration,
    coalesce_timer: bool,
}

impl Builder {
    /// A builder of the defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Has a park wait for every window the engine's timer is armed for
    /// by its own timeout, which ends at a tick of Windows' timer, rather
    /// than for a window with no room for a tick by the high-resolution
    /// timer: the wake then comes as much as a tick late, some 16 ms, as
    /// the thread's own waits do, and the thread wakes only when Windows
    /// ends the waits of other threads and programs too. For work whose
    /// timers need not be on time, as a thread's at EcoQoS. Off unless set.
    pub fn coalesce_timer(mut self, coalesce: bool) -> Self {
        self.coalesce_timer = coalesce;
        self
    }
}

impl Default for Builder {
    fn default() -> Self {
        Self {
            shutdown_timeout: Duration::from_secs(1),
            coalesce_timer: false,
        }
    }
}

impl Build for Builder {
    type Engine = Iocp;

    /// Sets how long dropping the engine waits for the operations still in
    /// flight, which the drops of their futures cancelled, or the engine as
    /// it is dropped, to complete, before it leaks their buffers. Those
    /// that have completed by then are freed however short the timeout,
    /// none at all included. The default is one second.
    #[inline]
    fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    #[inline]
    fn build(&self) -> io::Result<Iocp> {
        Iocp::new(self)
    }
}

/// Wakes an [`Iocp`] from any thread, by posting a packet to its port.
#[derive(Clone)]
pub struct Unparker {
    shared: Arc<Shared>,
}

impl Unpark for Unparker {
    #[inline]
    fn unpark(&self) {
        self.shared.unpark();
    }
}

impl fmt::Debug for Unparker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Unparker").finish_non_exhaustive()
    }
}

/// Keeps an [`Iocp`] the thread's current engine until dropped, when the
/// engine that was current before it is current again.
#[must_use = "the engine is current only until the guard is dropped"]
pub struct Entered {
    previous: Option<Iocp>,
}

impl Drop for Entered {
    fn drop(&mut self) {
        let previous = self.previous.take();
        let left = CURRENT
            .try_with(|current| current.replace(previous))
            .ok()
            .flatten();
        // Dropped once the thread's cell is let go of, as dropping the last
        // clone of an engine turns it.
        drop(left);
    }
}

impl fmt::Debug for Entered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Entered").finish_non_exhaustive()
    }
}

/// Says that a test skips, as the system does not give the engine what it
/// tests: its fine timer, or handles that skip the port.
///
/// # Panics
///
/// If `RUIO_REQUIRE_PORT_SHORTCUTS` is set, as CI sets it, so that a run
/// that passes there ran the test.
#[cfg(test)]
pub(crate) fn skipped(reason: &str) {
    assert!(
        std::env::var_os("RUIO_REQUIRE_PORT_SHORTCUTS").is_none(),
        "RUIO_REQUIRE_PORT_SHORTCUTS is set, but {reason}"
    );
    eprintln!("skipped: {reason}");
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write};
    use std::mem::MaybeUninit;
    use std::net;
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::task::{Context, Poll, Waker};
    use std::time::{Duration, Instant};

    use ruio_engine::{Build, Engine, Unpark, Window};

    use super::{
        AT_ONCE, BATCH, Builder, FineState, Iocp, MAX_PROBE_DELAY, MAX_SKIPS, PARKED, TIMER,
    };
    use crate::net::TcpStream;
    use crate::sys;

    /// Parks `engine` until a helper thread observes `PARKED` and unparks it,
    /// exercising the blocking fine-timer preparation and port wake path.
    fn park_then_unpark(engine: &Iocp, timeout: Option<Duration>) -> io::Result<()> {
        let shared = Arc::clone(&engine.inner.shared);
        let unparker = engine.unparker();
        let waker = std::thread::spawn(move || {
            while shared.state.load(Ordering::Acquire) != PARKED {
                std::thread::yield_now();
            }
            unparker.unpark();
        });
        let result = engine.park(timeout);
        waker.join().unwrap();
        result
    }

    /// A port-owned stream and a peer that sends only when the test asks.
    fn pair() -> io::Result<(TcpStream, net::TcpStream)> {
        let listener = net::TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0))?;
        let peer = net::TcpStream::connect(listener.local_addr()?)?;
        let (socket, _) = listener.accept()?;
        Ok((TcpStream::from_std(socket), peer))
    }

    #[test]
    fn the_engine_keeps_the_contract() {
        ruio_engine::conformance::check::<Iocp>(&Builder::new());
    }

    #[test]
    fn a_park_after_a_check_for_work_returns_at_once_and_once() {
        let engine = Builder::new().build().unwrap();
        engine.unparker().unpark();
        assert!(engine.has_work());
        engine.park(None).unwrap();
        assert!(!engine.has_work());
        let started = Instant::now();
        engine.park(Some(Duration::from_millis(20))).unwrap();
        assert!(started.elapsed() >= Duration::from_millis(20));
    }

    #[test]
    fn a_turn_that_does_not_wait_takes_the_packet_of_an_unpark() {
        let engine = Builder::new().build().unwrap();
        // Nothing is in flight and no unpark has posted: nothing to take.
        engine.submit().unwrap();
        assert!(!engine.has_work());
        let before = engine.inner.dequeues.get();
        engine.unparker().unpark();
        assert!(engine.has_work());
        engine.submit().unwrap();
        // An unpark while awake needs no IOCP packet or dequeue syscall.
        assert_eq!(engine.inner.dequeues.get(), before);
        assert!(!engine.has_work());
        // The permit is gone, so a park waits out its timeout.
        let started = Instant::now();
        engine.park(Some(Duration::from_millis(20))).unwrap();
        assert!(started.elapsed() >= Duration::from_millis(20));
    }

    #[test]
    fn busy_turns_space_empty_dequeues_but_do_not_need_a_park_to_deliver_io() -> io::Result<()> {
        let engine = Builder::new().build()?;
        let _entered = engine.enter();
        let (stream, mut peer) = pair()?;
        let mut read = pin!(stream.read(Vec::with_capacity(1)));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(read.as_mut().poll(&mut cx).is_pending());
        assert_eq!(engine.inner.pending(), 1);

        // Freeze only the pacing clock. Count real port calls, independently
        // of how long the host takes to run a batch.
        let at = Iocp::monotonic_now();
        let busy = |at| engine.inner.busy_turn(|| at);
        let calls = || engine.inner.dequeues.get();
        let before = calls();
        busy(at)?;
        assert_eq!(calls(), before + 1, "first probe is eager");
        for _ in 0..AT_ONCE {
            engine.finished_at_once();
        }
        for _ in 0..MAX_SKIPS {
            busy(at)?;
        }
        assert!(
            !engine.at_once_spent(),
            "a skipped probe is still a task turn"
        );
        assert_eq!(calls(), before + 1);
        busy(at)?;
        assert_eq!(calls(), before + 2, "turn bound forces a probe");
        busy(at + MAX_PROBE_DELAY / 2)?;
        assert_eq!(calls(), before + 2, "a skip must not renew the window");
        let later = at + MAX_PROBE_DELAY;
        busy(later)?;
        assert_eq!(calls(), before + 3, "time bound forces a probe");

        peer.write_all(b"x")?;
        let limit = Instant::now() + Duration::from_secs(5);
        loop {
            busy(later)?;
            if let Poll::Ready((result, buf)) = read.as_mut().poll(&mut cx) {
                assert_eq!(result?, 1);
                assert_eq!(buf, b"x");
                break;
            }
            assert!(
                Instant::now() < limit,
                "busy turns starved a ready completion"
            );
        }
        Ok(())
    }

    #[test]
    fn known_work_and_explicit_probes_bypass_busy_pacing() -> io::Result<()> {
        let engine = Builder::new().build()?;
        let _entered = engine.enter();
        let (stream, mut peer) = pair()?;
        let mut read = pin!(stream.read(Vec::with_capacity(1)));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(read.as_mut().poll(&mut cx).is_pending());
        let at = Iocp::monotonic_now();
        let busy = || engine.inner.busy_turn(|| at);
        let calls = || engine.inner.dequeues.get();

        busy()?;
        engine.unparker().unpark();
        busy()?;
        assert!(!engine.inner.shared.is_notified());
        busy()?;
        engine.wake_at(at)?;
        busy()?;
        assert!(engine.timer_fired());

        busy()?;
        let before = calls();
        engine.submit()?;
        assert_eq!(calls(), before + 1);
        busy()?;
        let before = calls();
        engine.park(Some(Duration::ZERO))?;
        assert_eq!(calls(), before + 1);

        busy()?;
        peer.write_all(b"s")?;
        let limit = Instant::now() + Duration::from_secs(5);
        while !engine.has_work() {
            assert!(Instant::now() < limit, "has_work did not find the read");
            std::thread::yield_now();
        }
        busy()?;
        let Poll::Ready((result, buf)) = read.as_mut().poll(&mut cx) else {
            panic!("busy turn skipped a stashed completion");
        };
        assert_eq!(result?, 1);
        assert_eq!(buf, b"s");
        Ok(())
    }

    #[test]
    fn an_operation_deadline_cuts_short_a_busy_window() -> io::Result<()> {
        let engine = Builder::new().build()?;
        let _entered = engine.enter();
        let (stream, _peer) = pair()?;
        let mut read = pin!(
            stream
                .read(Vec::with_capacity(1))
                .timeout(Duration::from_secs(60))
        );
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let due = engine.inner.deadlines.first().expect("the read is timed");
        // Advance the pacing clock without needing the OS to schedule two
        // turns within microseconds of an actual cancellation.
        let before = due - MAX_PROBE_DELAY / 2;
        engine.inner.busy_turn(|| before)?;
        let calls = engine.inner.dequeues.get();
        engine.inner.busy_turn(|| before)?;
        assert_eq!(engine.inner.dequeues.get(), calls);
        engine.inner.busy_turn(|| due)?;
        assert_eq!(engine.inner.dequeues.get(), calls + 1);
        assert!(engine.inner.quiet.get().is_none());
        Ok(())
    }

    #[test]
    fn a_turn_that_asks_the_port_for_nothing_still_notices_the_timer() {
        let engine = Builder::new().build().unwrap();
        engine.wake_at(Iocp::monotonic_now()).unwrap();
        engine.submit().unwrap();
        assert!(engine.timer_fired());
        assert!(!engine.timer_fired());

        // One that is due later is noticed once it is.
        engine
            .wake_at(Iocp::monotonic_now() + Duration::from_millis(5))
            .unwrap();
        engine.submit().unwrap();
        assert!(!engine.timer_fired());
        std::thread::sleep(Duration::from_millis(10));
        assert!(engine.has_work());
        engine.submit().unwrap();
        assert!(engine.timer_fired());
        // A park whose timeout has passed is such a turn too.
        engine.wake_at(Iocp::monotonic_now()).unwrap();
        engine.park(Some(Duration::ZERO)).unwrap();
        assert!(engine.timer_fired());
    }

    #[test]
    fn replacing_the_wheel_preserves_the_public_wake() -> io::Result<()> {
        let engine = Builder::new().build()?;
        let due = Window::new(Duration::ZERO, Duration::ZERO);
        let later = Iocp::monotonic_now() + Duration::from_secs(3600);
        engine.wake_at(due.earliest())?;
        engine.set_wheel_wake(Some(due))?;
        engine.set_wheel_wake(Some(Window::new(later, later)))?;
        assert!(engine.has_work());
        engine.turn_while_busy()?;
        assert!(engine.timer_fired());
        assert!(!engine.wheel_fired());
        assert!(!engine.has_work());

        engine.set_wheel_wake(Some(due))?;
        assert!(engine.has_work());
        engine.turn_while_busy()?;
        assert!(engine.wheel_fired());
        assert!(!engine.wheel_fired());
        assert!(!engine.timer_fired());
        Ok(())
    }

    #[test]
    fn a_park_ends_at_the_earlier_of_its_timeout_and_the_timer() {
        let engine = Builder::new().build().unwrap();
        engine
            .wake_at(Iocp::monotonic_now() + Duration::from_secs(3600))
            .unwrap();
        let started = Instant::now();
        engine.park(Some(Duration::from_millis(10))).unwrap();
        assert!(started.elapsed() >= Duration::from_millis(10));
        assert!(started.elapsed() < Duration::from_secs(60));
        assert!(!engine.timer_fired());
    }

    #[test]
    fn entering_makes_an_engine_current_until_the_guard_drops() {
        assert!(Iocp::current().is_none());
        let outer = Builder::new().build().unwrap();
        let inner = Builder::new().build().unwrap();
        let entered = outer.enter();
        {
            let _inner = inner.enter();
            assert_eq!(Iocp::current().map(|e| e.id()), Some(inner.id()));
        }
        assert_eq!(Iocp::current().map(|e| e.id()), Some(outer.id()));
        drop(entered);
        assert!(Iocp::current().is_none());
    }

    /// Whether `engine` has a timer finer than the ticks of Windows' own,
    /// which a system before Windows 10's version 1803 does not give it:
    /// its parks then end at those ticks, and the tests of when they end
    /// have nothing to test.
    fn has_fine_timer(engine: &Iocp) -> bool {
        let fine = engine.inner.fine.is_some();
        if !fine {
            super::skipped("the system gives the engine no high-resolution timer");
        }
        fine
    }

    /// How long `parks` parks of `each` take: the least of three tries, as
    /// what else runs on the machine can only make them longer.
    fn parks(engine: &Iocp, parks: u32, each: Duration) -> Duration {
        (0..3)
            .map(|_| {
                let started = Instant::now();
                for _ in 0..parks {
                    let before = Instant::now();
                    engine.park(Some(each)).unwrap();
                    assert!(before.elapsed() >= each, "a park ended early");
                }
                started.elapsed()
            })
            .min()
            .unwrap()
    }

    #[test]
    fn parks_end_at_their_deadlines_and_not_at_the_ticks_after() {
        let engine = Builder::new().build().unwrap();
        if !has_fine_timer(&engine) {
            return;
        }
        // Each park's packet is taken, and the timer's packet associated
        // again for the next. Waits that end at the ticks of Windows'
        // timer, 15.6 ms apart, would take 300 ms.
        let took = parks(&engine, 20, Duration::from_millis(2));
        assert!(
            took < Duration::from_millis(150),
            "20 parks of 2 ms took {took:?}"
        );
    }

    #[test]
    fn a_timer_set_for_another_deadline_ends_the_park_at_the_new_one() {
        let engine = Builder::new().build().unwrap();
        if !has_fine_timer(&engine) {
            return;
        }
        for _ in 0..3 {
            // The park sets the timer for an hour from now, and is woken while
            // parked, with the packet still waiting for the timer.
            park_then_unpark(&engine, Some(Duration::from_secs(3600))).unwrap();
            let took = parks(&engine, 1, Duration::from_millis(3));
            assert!(
                took < Duration::from_millis(15),
                "a park of 3 ms took {took:?}"
            );
        }
    }

    #[test]
    fn a_packet_of_an_earlier_deadline_does_not_end_a_later_park() {
        let engine = Builder::new().build().unwrap();
        if !has_fine_timer(&engine) {
            return;
        }
        // The park sets the timer for a millisecond from now and is woken
        // while parked; the timer then expires with no turn to take its packet.
        park_then_unpark(&engine, Some(Duration::from_millis(1))).unwrap();
        std::thread::sleep(Duration::from_millis(30));
        let started = Instant::now();
        engine.park(Some(Duration::from_millis(40))).unwrap();
        let took = started.elapsed();
        assert!(took >= Duration::from_millis(40), "the park took {took:?}");
        // Long before the tick after it, which is as late as a wait that
        // the timer does not end can be.
        assert!(took < Duration::from_millis(50), "the park took {took:?}");
    }

    #[test]
    fn withdrawing_the_wheel_stops_its_fine_wake() -> io::Result<()> {
        let engine = Builder::new().build()?;
        if !has_fine_timer(&engine) {
            return Ok(());
        }
        let due = Iocp::monotonic_now() + Duration::from_millis(250);
        engine.set_wheel_wake(Some(Window::new(due, due)))?;
        park_then_unpark(&engine, None)?;
        let fine = engine.inner.fine.as_ref().unwrap();
        assert!(matches!(fine.state.get(), FineState::Armed(at) if at == due));
        engine.set_wheel_wake(None)?;
        park_then_unpark(&engine, None)?;

        // A park would absorb stale timer packets. Look at the port itself
        // to make sure the obsolete deadline doesn't post in the first place.
        let mut entries = [MaybeUninit::<sys::OverlappedEntry>::uninit(); BATCH];
        assert_eq!(engine.inner.dequeue(&mut entries, 300)?.len(), 0);
        assert!(!engine.wheel_fired());

        // The stopped timer can still post when the next window sets it.
        let due = Iocp::monotonic_now() + Duration::from_millis(250);
        engine.set_wheel_wake(Some(Window::new(due, due)))?;
        park_then_unpark(&engine, None)?;
        let taken = engine.inner.dequeue(&mut entries, 500)?;
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].completion_key, TIMER);
        engine.inner.deliver(taken);
        Ok(())
    }

    #[test]
    fn the_timer_wakes_a_park_without_a_timeout_when_it_is_due() {
        let engine = Builder::new().build().unwrap();
        if !has_fine_timer(&engine) {
            return;
        }
        let took = (0..3)
            .map(|_| {
                let started = Instant::now();
                engine
                    .wake_at(Iocp::monotonic_now() + Duration::from_millis(3))
                    .unwrap();
                engine.park(None).unwrap();
                assert!(engine.timer_fired());
                started.elapsed()
            })
            .min()
            .unwrap();
        assert!(took >= Duration::from_millis(3), "the park took {took:?}");
        assert!(took < Duration::from_millis(15), "the park took {took:?}");
    }

    /// Parks until the timer fires for a window from 5 ms away with `room`,
    /// and gives how late past the window the park ended, if at all, and
    /// whether the fine timer was set for it: the least lateness of three
    /// tries, as what else runs on the machine can only make it more.
    fn park_through_a_window(engine: &Iocp, room: Duration) -> (Duration, bool) {
        let sets = || engine.inner.fine.as_ref().map_or(0, |fine| fine.sets.get());
        let before = sets();
        let late = (0..3)
            .map(|_| {
                let earliest = Iocp::monotonic_now() + Duration::from_millis(5);
                engine.wake_between(earliest, earliest + room).unwrap();
                while !engine.timer_fired() {
                    engine.park(None).unwrap();
                }
                let ended = Iocp::monotonic_now();
                assert!(ended >= earliest, "the park ended before the window");
                ended.saturating_sub(earliest + room)
            })
            .min()
            .unwrap();
        (late, sets() != before)
    }

    #[test]
    fn a_window_with_room_for_a_tick_ends_a_park_at_one_and_a_narrower_one_by_the_fine_timer() {
        let engine = Builder::new().build().unwrap();
        if !has_fine_timer(&engine) {
            return;
        }
        let room = engine
            .inner
            .tick_room
            .expect("Windows says how long a tick takes");
        let (late, fine) = park_through_a_window(&engine, room);
        assert!(
            !fine,
            "the fine timer was set for a window with room for a tick"
        );
        assert!(
            late < Duration::from_millis(5),
            "the park ended {late:?} late"
        );
        let (late, fine) = park_through_a_window(&engine, room - Duration::from_millis(2));
        assert!(fine, "the fine timer was not set for a narrower window");
        assert!(
            late < Duration::from_millis(5),
            "the park ended {late:?} late"
        );
    }

    #[test]
    fn an_engine_that_coalesces_its_timer_ends_a_park_at_a_tick_for_any_window() {
        let engine = Builder::new().coalesce_timer(true).build().unwrap();
        if !has_fine_timer(&engine) {
            return;
        }
        let room = engine
            .inner
            .tick_room
            .expect("Windows says how long a tick takes");
        let (late, fine) = park_through_a_window(&engine, Duration::ZERO);
        assert!(!fine, "the fine timer was set");
        assert!(late < room, "the park ended {late:?} late");
        // A park's own timeout still ends it when it comes.
        let took = parks(&engine, 1, Duration::from_millis(3));
        assert!(
            took < Duration::from_millis(15),
            "a park of 3 ms took {took:?}"
        );
    }
}
