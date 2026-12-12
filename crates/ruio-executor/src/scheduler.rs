//! The scheduler of one thread: the tasks it owns, the queue of those ready to
//! run, and the loop that runs them and turns the engine.

use std::alloc::{self, Layout};
use std::cell::{Cell, RefCell};
use std::hint;
use std::io;
use std::mem;
use std::ptr::{self, NonNull};
use std::sync::{Arc, PoisonError, Weak};
use std::time::Duration;

use ruio_engine::Window;

use crate::engine::{self, Engine, Native};
use crate::facade::atomic::{AtomicBool, Ordering};
use crate::facade::{Mutex, MutexGuard, OnceLock, UnsafeCell};
use crate::task::{self, Header, JoinHandle, LocalRef, Main, RemoteRef, Task};
use crate::time::{Clock, Instant, RemoteClock, Timers};
use crate::wheel::Key;

/// How many tasks may run between turns of the engine, so that a flood of
/// ready tasks cannot hold up completions.
const BUDGET: usize = 64;

/// Poll limit after a single remote handoff to an already busy worker.
const HANDOFF_BUDGET: usize = 8;

/// How many tasks in a row may come from the LIFO slot before the queue gets
/// a turn, so that tasks waking each other cannot starve the rest.
const LIFO_LIMIT: u32 = 3;

/// How many freed tasks' allocations a scheduler keeps for spawns to reuse,
/// of each of the layouts it keeps them for.
#[cfg(not(ruio_allocator = "fast"))]
const CACHED_TASKS: usize = 64;

/// How many layouts of task a scheduler keeps freed allocations of.
#[cfg(not(ruio_allocator = "fast"))]
const CACHED_LAYOUTS: usize = 8;

/// The allocations of tasks freed on the scheduler's thread, kept for spawns
/// of tasks of the same layout, which then take no call into the allocator,
/// as the frees did not. A task's layout is its future's, so a program has
/// few.
#[cfg(not(ruio_allocator = "fast"))]
#[derive(Default)]
struct TaskCache {
    buckets: [Bucket; CACHED_LAYOUTS],
}

/// The kept blocks of one layout.
#[cfg(not(ruio_allocator = "fast"))]
#[derive(Default)]
struct Bucket {
    /// The layout the blocks have, once a task of it has been freed.
    layout: Option<Layout>,
    blocks: Vec<NonNull<u8>>,
}

#[cfg(not(ruio_allocator = "fast"))]
impl TaskCache {
    /// The bucket of `layout`, if a task of it has been freed.
    #[inline]
    fn bucket(&mut self, layout: Layout) -> Option<&mut Bucket> {
        self.buckets
            .iter_mut()
            .find(|bucket| bucket.layout == Some(layout))
    }

    /// The bucket of `layout`, or an empty or unclaimed one claimed for it,
    /// so one-off startup layouts cannot permanently starve hot task layouts.
    #[inline]
    fn bucket_for(&mut self, layout: Layout) -> Option<&mut Bucket> {
        if let Some(index) = self
            .buckets
            .iter()
            .position(|bucket| bucket.layout == Some(layout))
        {
            return Some(&mut self.buckets[index]);
        }
        let bucket = self
            .buckets
            .iter_mut()
            .find(|bucket| bucket.layout.is_none() || bucket.blocks.is_empty())?;
        bucket.layout = Some(layout);
        Some(bucket)
    }
}

/// The part of a scheduler that other threads reach: the tasks woken there,
/// the timers dropped there, and what they reach of the scheduler's engine.
pub(crate) struct Shared {
    /// The runtime's id, unique in the process: its engine's.
    id: u64,
    remote: Mutex<Remote>,
    clock: OnceLock<Arc<RemoteClock>>,
    /// Set once anything is queued in `remote`, so that the scheduler takes
    /// the lock only when there may be something to take.
    pending: AtomicBool,
    /// What other threads reach of the engine: its unparker, and what
    /// else the engine offers them.
    pub(crate) engine: engine::Remote,
    /// What holds the part from the runtime's thread; see [`Holds`].
    holds: Holds,
    /// The runtime's clock, which the sleeps its handles make read from
    /// other threads.
    pub(crate) time: Clock,
}

/// How many hold a runtime's shared part by a count of the runtime's thread
/// rather than an atomic reference each: the scheduler, until it is dropped,
/// and the tasks it spawned, from their spawn until they are freed or may be
/// freed on another thread. Holding the part so takes no atomic operation,
/// and while anything is counted the count holds one reference of the
/// part's own for all of them, as a task's local references hold one of the
/// task's.
struct Holds(UnsafeCell<usize>);

// SAFETY: only the runtime's thread touches the count: the scheduler, which
// stays on its thread, and the tasks counted, which are spawned and freed
// there. A task that may be freed on another thread lets go of its count
// first, on the runtime's thread, and holds an atomic reference instead.
unsafe impl Sync for Holds {}

/// The runtimes alive in the process, by id, for what names a runtime
/// rather than holding it to find it again: a sleep dropped away from the
/// thread of the wheel its timer is in; see [`Shared::find`].
static RUNTIMES: std::sync::Mutex<Vec<(u64, Weak<Shared>)>> = std::sync::Mutex::new(Vec::new());

struct Remote {
    /// The tasks woken on other threads.
    tasks: Vec<RemoteRef>,
    /// The tasks spawned on other threads, for the scheduler to take in.
    spawns: Vec<RemoteRef>,
    /// Local wheel keys to remove, and whether the handle-timer inbox
    /// needs a drain. All pending work is claimed under this one gate.
    timers: Vec<Key>,
    clock_changed: bool,
    /// Set when the runtime shuts down, after which wakes, spawns and
    /// removals are dropped.
    closed: bool,
}

impl Shared {
    /// Queues a task woken on another thread and wakes the scheduler.
    pub(crate) fn schedule_remote(&self, task: RemoteRef) {
        let refused = {
            let mut remote = self.lock();
            if remote.closed {
                Some(task)
            } else {
                remote.tasks.push(task);
                None
            }
        };
        match refused {
            // The runtime is gone, and dropped its tasks' futures on its own
            // thread, so this reference holds nothing that is not Send.
            Some(task) => drop(task),
            None => self.notify(),
        }
    }

    /// Queues a task spawned on another thread, for the scheduler to take in
    /// at its next turn, and wakes the scheduler.
    ///
    /// # Errors
    ///
    /// The task back, if the runtime has shut down: the scheduler never
    /// takes it in.
    pub(crate) fn spawn_remote(&self, task: RemoteRef) -> Result<(), RemoteRef> {
        {
            let mut remote = self.lock();
            if remote.closed {
                return Err(task);
            }
            remote.spawns.push(task);
        }
        self.notify();
        Ok(())
    }

    /// Has the scheduler remove a timer from its wheel at its next turn,
    /// for a sleep that lets go of it where the wheel cannot be reached:
    /// on another thread, or outside the runtime. Until then the timer may
    /// still fire, waking for nothing whoever last polled the sleep. A
    /// runtime that has shut down has no wheel left to remove it from.
    pub(crate) fn remove_timer(&self, key: Key) {
        {
            let mut remote = self.lock();
            if remote.closed {
                return;
            }
            remote.timers.push(key);
        }
        self.notify();
    }

    /// Has the scheduler look at what other threads have left it, and wakes
    /// it if it is parked.
    #[inline]
    pub(crate) fn notify(&self) {
        self.pending.store(true, Ordering::Release);
        self.engine.unpark();
    }

    pub(crate) fn clock_changed(&self) {
        self.lock().clock_changed = true;
        self.notify();
    }

    pub(crate) fn timer_clock(self: &Arc<Self>) -> Arc<RemoteClock> {
        if let Some(clock) = self.clock.get() {
            return clock.clone();
        }
        // Publish before shutdown can close admission and inspect the cell.
        let remote = self.lock();
        self.clock
            .get_or_init(|| Arc::new(RemoteClock::new(Arc::downgrade(self), remote.closed)))
            .clone()
    }

    /// The runtime's id, unique in the process.
    #[inline]
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    /// The shared part of the runtime with `id`, if it is alive: registered
    /// as its scheduler is made, and struck off as the scheduler is dropped,
    /// after which there is no wheel to reach.
    pub(crate) fn find(id: u64) -> Option<Arc<Shared>> {
        let runtimes = RUNTIMES.lock().unwrap_or_else(PoisonError::into_inner);
        runtimes
            .iter()
            .find(|(known, _)| *known == id)
            .and_then(|(_, shared)| shared.upgrade())
    }

    /// Counts a hold of the part `this` names from the runtime's thread; the
    /// first takes the count's reference to the part. It takes the `Arc`
    /// rather than the part, so that the count's reference is taken through
    /// the `Arc`'s own pointer, which reaches its counts.
    ///
    /// # Safety
    ///
    /// Only on the runtime's thread, for its scheduler or a task of it.
    #[inline]
    pub(crate) unsafe fn hold(this: &Arc<Shared>) {
        let held = this.holds.0.with_mut(|held| {
            // SAFETY: this is the runtime's thread, the only one to touch the
            // count.
            let held = unsafe { &mut *held };
            let before = *held;
            *held = before + 1;
            before
        });
        if held == 0 {
            // SAFETY: the `Arc` keeps the part alive, and the pointer is the
            // one it gives.
            unsafe { Arc::increment_strong_count(Arc::as_ptr(this)) };
        }
    }

    /// Lets go of a hold that [`Shared::hold`] counted, and, with the last,
    /// of the count's reference to the part, which may free it.
    ///
    /// # Safety
    ///
    /// Only on the runtime's thread, for a counted hold that nothing else
    /// lets go of; `this` must be the pointer the part's `Arc` gives.
    #[inline]
    pub(crate) unsafe fn release_hold(this: *const Shared) {
        // SAFETY: the hold keeps the part alive.
        let holds = unsafe { &(*this).holds.0 };
        let left = holds.with_mut(|held| {
            // SAFETY: this is the runtime's thread, the only one to touch the
            // count.
            let held = unsafe { &mut *held };
            *held -= 1;
            *held
        });
        if left == 0 {
            // SAFETY: the count's reference, which the first hold took.
            unsafe { Arc::decrement_strong_count(this) };
        }
    }

    fn lock(&self) -> MutexGuard<'_, Remote> {
        self.remote.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Sentinel for the end of `Tasks`'s intrusive free list; tagged with bit 0
/// as `(NO_FREE_SLOT << 1) | 1 == usize::MAX`.
const NO_FREE_SLOT: usize = usize::MAX >> 1;

/// Low-bit tag distinguishing a vacant next-index entry from a live
/// `NonNull<Header>` pointer (which is aligned to at least 2 bytes).
const VACANT_TAG: usize = 1;

/// The tasks a scheduler owns, each at a fixed index until it finishes.
/// Vacant slots form an intrusive free list in the same pointer array,
/// avoiding a second heap allocation for free indices.
struct Tasks {
    slots: Vec<*mut Header>,
    free: usize,
}

impl Default for Tasks {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            free: NO_FREE_SLOT,
        }
    }
}

impl Tasks {
    #[inline]
    fn vacant(next: usize) -> *mut Header {
        ptr::without_provenance_mut((next << 1) | VACANT_TAG)
    }

    #[inline]
    fn is_vacant(slot: *mut Header) -> bool {
        slot.addr() & VACANT_TAG != 0
    }

    #[inline]
    fn insert(&mut self, task: LocalRef) -> usize {
        const { assert!(align_of::<Header>() >= 2) };
        let ptr = task.into_raw().as_ptr();
        if self.free != NO_FREE_SLOT {
            let index = self.free;
            self.free = self.slots[index].addr() >> 1;
            self.slots[index] = ptr;
            index
        } else {
            let index = self.slots.len();
            self.slots.push(ptr);
            index
        }
    }

    #[inline]
    fn remove(&mut self, index: usize) -> Option<LocalRef> {
        let slot = self.slots.get_mut(index)?;
        let ptr = *slot;
        if Self::is_vacant(ptr) {
            return None;
        }
        *slot = Self::vacant(self.free);
        self.free = index;
        // SAFETY: an occupied slot owns one `LocalRef` counted in the task's
        // local reference count on this thread.
        Some(unsafe { LocalRef::from_raw(ptr) })
    }

    fn take_all(&mut self) -> Vec<LocalRef> {
        self.free = NO_FREE_SLOT;
        self.slots
            .drain(..)
            .filter(|&slot| !Self::is_vacant(slot))
            // SAFETY: each occupied slot owns one `LocalRef` on this thread.
            .map(|slot| unsafe { LocalRef::from_raw(slot) })
            .collect()
    }
}

impl Drop for Tasks {
    fn drop(&mut self) {
        self.free = NO_FREE_SLOT;
        for slot in self.slots.drain(..) {
            if !Self::is_vacant(slot) {
                // SAFETY: each occupied slot owns one `LocalRef` on this thread.
                drop(unsafe { LocalRef::from_raw(slot) });
            }
        }
    }
}

/// Ready tasks. The FIFO is an intrusive singly-linked list threaded through
/// `Header::next_ready`, requiring no heap allocation or `RefCell` borrow.
/// Each queued pointer owns one `LocalRef` counted in `Header::local`.
#[derive(Default)]
struct ReadyQueue {
    head: Cell<Option<NonNull<Header>>>,
    tail: Cell<Option<NonNull<Header>>>,
    /// The task most recently woken by the running task.
    lifo: Cell<Option<NonNull<Header>>>,
    /// How many tasks in a row came from the LIFO slot.
    lifo_streak: Cell<u32>,
}

impl ReadyQueue {
    #[inline]
    fn is_empty(&self) -> bool {
        self.head.get().is_none() && self.lifo.get().is_none()
    }

    /// The last task currently queued, used to let `main` yield behind every
    /// task that was already ready when it yielded.
    #[inline]
    fn last_queued(&self) -> Option<NonNull<Header>> {
        self.tail.get().or_else(|| self.lifo.get())
    }

    #[inline]
    fn push_back(&self, task: LocalRef) {
        let ptr = task.into_raw();
        // SAFETY: `ptr` owns a `LocalRef` to a live task on this thread, and
        // `Header::queued` ensures it is not already linked into the FIFO.
        unsafe { ptr.as_ref().next_ready.set(None) };
        if let Some(tail) = self.tail.replace(Some(ptr)) {
            // SAFETY: `tail` is linked in the FIFO, so it is alive on this thread.
            unsafe { tail.as_ref().next_ready.set(Some(ptr)) };
        } else {
            self.head.set(Some(ptr));
        }
    }

    #[inline]
    fn push_lifo(&self, task: LocalRef) {
        let ptr = task.into_raw();
        if let Some(displaced) = self.lifo.replace(Some(ptr)) {
            // SAFETY: `displaced` owned one `LocalRef` in `self.lifo`.
            self.push_back(unsafe { LocalRef::from_non_null(displaced) });
        }
    }

    /// Give the FIFO its turn. Only reset the LIFO streak once the FIFO
    /// drains, so a task woken repeatedly by queued siblings (such as an
    /// HTTP/2 connection woken by each stream task) cannot preempt every
    /// remaining task in the burst.
    #[inline]
    fn pop_fifo(&self) -> Option<LocalRef> {
        let Some(ptr) = self.head.get() else {
            self.lifo_streak.set(0);
            return None;
        };
        // SAFETY: `ptr` is the FIFO head, alive on this thread.
        let next = unsafe { ptr.as_ref().next_ready.replace(None) };
        self.head.set(next);
        if next.is_none() {
            self.tail.set(None);
            self.lifo_streak.set(0);
        }
        // SAFETY: unlinked from the FIFO, transferring its `LocalRef` out.
        Some(unsafe { LocalRef::from_non_null(ptr) })
    }

    /// Prefer the LIFO slot for at most `LIFO_LIMIT` turns while FIFO work is
    /// queued.
    #[inline]
    fn pop(&self) -> Option<LocalRef> {
        let Some(lifo) = self.lifo.take() else {
            return self.pop_fifo();
        };
        if self.head.get().is_none() {
            self.lifo_streak.set(0);
            // SAFETY: removed from `self.lifo`, transferring its `LocalRef` out.
            return Some(unsafe { LocalRef::from_non_null(lifo) });
        }
        let streak = self.lifo_streak.get();
        if streak < LIFO_LIMIT {
            self.lifo_streak.set(streak + 1);
            // SAFETY: removed from `self.lifo`, transferring its `LocalRef` out.
            return Some(unsafe { LocalRef::from_non_null(lifo) });
        }
        let first = self.pop_fifo().expect("FIFO head checked non-empty");
        // SAFETY: removed from `self.lifo`, transferring its `LocalRef` to FIFO.
        self.push_back(unsafe { LocalRef::from_non_null(lifo) });
        Some(first)
    }

    fn clear(&self) {
        self.lifo_streak.set(0);
        // Detach the whole queue before releasing any of its task references.
        let lifo = self.lifo.take();
        let mut current = self.head.take();
        self.tail.set(None);
        if let Some(ptr) = lifo {
            // SAFETY: `ptr` owned one `LocalRef` in `self.lifo`.
            drop(unsafe { LocalRef::from_non_null(ptr) });
        }
        while let Some(ptr) = current {
            // SAFETY: `ptr` owned one `LocalRef` in the detached FIFO chain.
            current = unsafe { ptr.as_ref().next_ready.replace(None) };
            // SAFETY: `ptr` has been detached from the chain.
            drop(unsafe { LocalRef::from_non_null(ptr) });
        }
    }
}

impl Drop for ReadyQueue {
    fn drop(&mut self) {
        self.clear();
    }
}

/// Reusable buffers swapped into `Shared::remote` so task adoption and remote
/// ref drops happen outside the cross-thread mutex.
#[derive(Default)]
struct RemoteScratch {
    tasks: Vec<RemoteRef>,
    spawns: Vec<RemoteRef>,
}

/// Runs the tasks of one thread, and its engine.
pub(crate) struct Scheduler {
    engine: Native,
    shared: Arc<Shared>,
    queue: ReadyQueue,
    /// How many ready tasks to poll in the next turn. Without another
    /// handoff this doubles back to the normal budget.
    budget: Cell<usize>,
    /// The task being polled, if any, as a thin pointer.
    running: Cell<*const ()>,
    /// Every task whose future has not been dropped; this is what keeps a
    /// task alive while nothing else refers to it.
    tasks: RefCell<Tasks>,
    timers: Timers,
    /// The snapshot the engine has, including an empty wheel. After a
    /// notification even an unchanged window needs to be published again,
    /// and so does one whose clock has been changed by hand, which changes
    /// when the engine is to wake for it.
    published: Cell<WheelWake>,
    /// How long a wait for work polls the ring before it parks; see
    /// [`Builder::spin`](crate::Builder::spin). Zero parks at once, as on an
    /// engine that cannot be spun on.
    spin: Duration,
    /// How long the last wait for work took, polling and parking together.
    /// A wait polls only if the one before ended within the budget.
    last_wait: Cell<Duration>,
    /// The clock as this pass has read it, if it has: the timers polled in a
    /// pass share one reading, so a task arming many reads it once. Cleared
    /// as the pass ends, after its wait; see [`Scheduler::now`].
    now: Cell<Option<Instant>>,
    /// Freed tasks' allocations, for spawns to reuse; boxed, so that the
    /// scheduler's own fields keep their places in the cache lines a pass
    /// reads. Omitted when `--cfg ruio_allocator="fast"` delegates task
    /// caching directly to the process allocator.
    #[cfg(not(ruio_allocator = "fast"))]
    tasks_freed: Box<RefCell<TaskCache>>,
    /// Scratch buffers swapped into `Shared::remote` during `take_pending`.
    remote_scratch: Box<RefCell<RemoteScratch>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WheelWake {
    Published(Option<Window>),
    Consumed,
}

impl Scheduler {
    pub(crate) fn new(engine: Native, spin: Duration, paused: bool) -> Self {
        let id = Engine::id(&engine);
        let timers = Timers::new();
        let shared = Arc::new(Shared {
            id,
            clock: OnceLock::new(),
            remote: Mutex::new(Remote {
                tasks: Vec::new(),
                spawns: Vec::new(),
                timers: Vec::new(),
                clock_changed: false,
                closed: false,
            }),
            pending: AtomicBool::new(false),
            engine: engine::Remote::new(&engine),
            holds: Holds(UnsafeCell::new(0)),
            time: Clock::new(timers.start(), paused),
        });
        // SAFETY: this is the runtime's thread. The scheduler lets go of its
        // hold as it is dropped.
        unsafe { Shared::hold(&shared) };
        RUNTIMES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((id, Arc::downgrade(&shared)));
        // SAFETY: the retain counts a local reference only to a task of the
        // runtime running on this thread, the engine's, which keeps the task
        // alive until the release or the wake that lets go of it, on this
        // thread; and the wakes queue the task on its scheduler, or on its
        // remote queue, without using the engine.
        unsafe { Engine::set_local_waker(&engine, task::LOCAL_WAKER) };
        Self {
            engine,
            shared,
            queue: ReadyQueue::default(),
            budget: Cell::new(BUDGET),
            running: Cell::new(ptr::null()),
            tasks: RefCell::new(Tasks::default()),
            timers,
            published: Cell::new(WheelWake::Published(None)),
            spin: if <Native as Engine>::SPINS {
                spin
            } else {
                Duration::ZERO
            },
            last_wait: Cell::new(Duration::ZERO),
            now: Cell::new(None),
            #[cfg(not(ruio_allocator = "fast"))]
            tasks_freed: Box::new(RefCell::new(TaskCache::default())),
            remote_scratch: Box::new(RefCell::new(RemoteScratch::default())),
        }
    }

    /// Memory for a task of `layout`: a freed task's, if one of that layout
    /// is kept, and otherwise the allocator's.
    #[inline]
    pub(crate) fn alloc_task(&self, layout: Layout) -> NonNull<u8> {
        #[cfg(not(ruio_allocator = "fast"))]
        if let Some(block) = self
            .tasks_freed
            .borrow_mut()
            .bucket(layout)
            .and_then(|bucket| bucket.blocks.pop())
        {
            return block;
        }
        // SAFETY: a task has a size, its header's at the least.
        let block = unsafe { alloc::alloc(layout) };
        NonNull::new(block).unwrap_or_else(|| alloc::handle_alloc_error(layout))
    }

    /// Takes back the memory of a task freed on this thread, to keep for the
    /// next spawn of its layout if there is room for it, and otherwise to
    /// give back to the allocator.
    ///
    /// # Safety
    ///
    /// `block` must be memory of `layout` that the allocator gave, with
    /// nothing in it any more.
    #[cfg(not(ruio_allocator = "fast"))]
    #[inline]
    pub(crate) unsafe fn free_task(&self, block: NonNull<u8>, layout: Layout) {
        if let Some(bucket) = self.tasks_freed.borrow_mut().bucket_for(layout)
            && bucket.blocks.len() < CACHED_TASKS
        {
            bucket.blocks.push(block);
            return;
        }
        // SAFETY: the caller's contract.
        unsafe { alloc::dealloc(block.as_ptr(), layout) };
    }

    /// The time, as the pass first read it: never later than now, and
    /// earlier by at most the time the pass has run. A timer polled against
    /// it may be armed with a deadline just past, and fires at the next
    /// tick, rather than ending at once; none ends early.
    #[inline]
    pub(crate) fn now(&self) -> Instant {
        match self.now.get() {
            Some(now) => now,
            None => {
                let now = self.shared.time.now();
                self.now.set(Some(now));
                now
            }
        }
    }

    /// Changes the clock by hand, as `change` does if the clock is in a
    /// state to be changed so, which is what it returns. The engine has the
    /// wheel's wake as the clock was, so the wake is published anew, and
    /// the timers that the change has made due fire.
    pub(crate) fn set_clock(&self, change: impl FnOnce(&Clock) -> bool) -> bool {
        let changed = change(&self.shared.time);
        if changed {
            self.published.set(WheelWake::Consumed);
            self.fire_due();
        }
        changed
    }

    #[inline]
    pub(crate) fn timers(&self) -> &Timers {
        &self.timers
    }

    #[inline]
    pub(crate) fn engine(&self) -> &Native {
        &self.engine
    }

    #[inline]
    pub(crate) fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }

    pub(crate) fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        Task::spawn(future, self)
    }

    /// Takes ownership of a new task and returns its index.
    #[inline]
    pub(crate) fn adopt(&self, task: LocalRef) -> usize {
        self.tasks.borrow_mut().insert(task)
    }

    /// Lets go of a finished task.
    #[inline]
    pub(crate) fn release(&self, index: usize) {
        let task = self.tasks.borrow_mut().remove(index);
        drop(task);
    }

    /// Queues a woken task. One woken by the running task, other than
    /// itself, takes the LIFO slot; the task it displaces, and any other,
    /// joins the back of the queue.
    #[inline]
    pub(crate) fn schedule(&self, task: LocalRef) {
        let running = self.running.get();
        if !running.is_null() && !ptr::eq(task.as_ptr().cast::<()>(), running) {
            self.queue.push_lifo(task);
        } else {
            self.queue.push_back(task);
        }
    }

    /// Queues a new task, at the back of the queue.
    #[inline]
    pub(crate) fn schedule_new(&self, task: LocalRef) {
        self.queue.push_back(task);
    }

    #[inline]
    fn has_ready_tasks(&self) -> bool {
        !self.queue.is_empty()
    }

    /// Runs up to [`BUDGET`] ready spawned tasks without parking the engine,
    /// drains remote work, fires due timers, turns the engine non-blockingly,
    /// and reports whether more work is immediately ready and when the timing
    /// wheel next needs to wake.
    ///
    /// Used by host-driven runtimes (such as a browser JS event loop) and
    /// manual stepping on targets where blocking the thread is unsupported.
    #[cfg(target_family = "wasm")]
    pub(crate) fn run_turn(&self) -> io::Result<(bool, Option<Window>)> {
        self.take_remote();
        self.fire_timers();
        let budget = self.take_budget();
        let mut ran = 0;
        while ran < budget {
            let Some(task) = self.queue.pop() else {
                break;
            };
            self.running.set(task.as_ptr().cast());
            task.run(self);
            self.running.set(ptr::null());
            ran += 1;
        }
        self.take_remote();
        self.fire_timers();
        self.publish_wake()?;
        Engine::submit(&self.engine)?;
        self.take_remote();
        self.fire_timers();
        self.publish_wake()?;
        if self.now.get().is_some() {
            self.now.set(None);
        }
        let has_ready = self.has_ready_tasks()
            || self.shared.pending.load(Ordering::Acquire)
            // No host waits for the timers of a paused clock, which moves
            // on to them instead.
            || (self.shared.time.is_paused() && self.auto_advance());
        let next_wake = self.timers.next_wake().map(|(a, b)| Window::new(a, b));
        Ok((has_ready, self.shared.time.on_engine(next_wake)))
    }

    /// Runs up to [`BUDGET`] ready polls across `main` and spawned tasks,
    /// returning immediately if `main` completes, then turns the engine:
    /// without waiting if anything is ready to run, otherwise parking until a
    /// completion arrives, another thread wakes a task, or the next timer is
    /// due.
    ///
    /// # Panics
    ///
    /// If the engine fails, which means events were lost.
    #[inline]
    pub(crate) fn tick_with_main<R>(
        &self,
        main: &Main,
        mut poll_main: impl FnMut() -> Option<R>,
    ) -> Option<R> {
        let budget = self.take_budget();
        let mut ran = 0;
        let mut wait_for: Option<NonNull<Header>> = None;
        while ran < budget {
            if wait_for.is_none() && main.take_wake() {
                if let Some(output) = poll_main() {
                    return Some(output);
                }
                ran += 1;
                if main.is_woken() {
                    // `main` woke itself (`yield_now` or coop budget). Yield
                    // to the engine/remote queue if no local task is ready or
                    // remote work is pending; otherwise let every currently
                    // queued task run before polling `main` again.
                    if self.shared.pending.load(Ordering::Relaxed) {
                        break;
                    }
                    let Some(marker) = self.queue.last_queued() else {
                        break;
                    };
                    wait_for = Some(marker);
                }
                continue;
            }
            if !self.run_ready_tasks(main, &mut ran, budget, &mut wait_for) {
                break;
            }
        }
        self.finish_tick(main);
        None
    }

    /// Begins a pass: how many polls it may run, counted for the futures
    /// that take turns by the pass ([`coop::pass`](ruio_sync::coop::pass)).
    #[inline]
    fn take_budget(&self) -> usize {
        crate::coop::next_pass();
        let budget = self.budget.get();
        if budget < BUDGET {
            self.budget.set((budget * 2).min(BUDGET));
        }
        budget
    }

    /// Runs ready spawned tasks in a tight non-generic loop until the budget
    /// expires, the queue drains, or `main` is eligible to be polled. Returns
    /// `true` if `main` should be polled next, or `false` if this tick's poll
    /// phase is done.
    fn run_ready_tasks(
        &self,
        main: &Main,
        ran: &mut usize,
        budget: usize,
        wait_for: &mut Option<NonNull<Header>>,
    ) -> bool {
        let mut count = *ran;
        if let Some(marker) = *wait_for {
            while count < budget {
                let Some(task) = self.queue.pop() else {
                    *wait_for = None;
                    *ran = count;
                    return main.is_woken();
                };
                let reached = ptr::eq(task.as_ptr(), marker.as_ptr());
                self.running.set(task.as_ptr().cast());
                task.run(self);
                self.running.set(ptr::null());
                count += 1;
                if reached {
                    *wait_for = None;
                    *ran = count;
                    return main.is_woken();
                }
            }
            *ran = count;
            return false;
        }
        while count < budget {
            if main.is_woken() {
                *ran = count;
                return true;
            }
            let Some(task) = self.queue.pop() else {
                *ran = count;
                return main.is_woken();
            };
            self.running.set(task.as_ptr().cast());
            task.run(self);
            self.running.set(ptr::null());
            count += 1;
        }
        *ran = count;
        false
    }

    /// Drains remote work, fires due timers, and turns or parks the engine.
    fn finish_tick(&self, main: &Main) {
        self.take_remote();
        self.fire_timers();
        let turned = self.publish_wake().and_then(|()| {
            if !self.has_ready_tasks() && !main.is_woken() {
                self.wait(main)
            } else {
                Engine::turn_while_busy(&self.engine)
            }
        });
        if let Err(err) = turned {
            panic!("the I/O engine failed: {err}");
        }
        self.take_remote();
        self.fire_timers();
        // The wait may have been long: the next pass reads the clock anew.
        if self.now.get().is_some() {
            self.now.set(None);
        }
    }

    /// Publish the result of a batch of edits, not its intermediate arms.
    /// A park takes no relative timeout and a busy turn reads no clock here.
    #[inline]
    fn publish_wake(&self) -> io::Result<()> {
        let window = self.timers.next_wake().map(|(a, b)| Window::new(a, b));
        if self.published.get() == WheelWake::Published(window) {
            return Ok(());
        }
        self.tell_engine(window)
    }

    /// Has the engine wake for the wheel's `window`, at the times the
    /// runtime's clock makes of it. Out of line, so that a pass with nothing
    /// new to publish pays for none of it.
    #[inline(never)]
    fn tell_engine(&self, window: Option<Window>) -> io::Result<()> {
        Engine::set_wheel_wake(&self.engine, self.shared.time.on_engine(window))?;
        self.published.set(WheelWake::Published(window));
        Ok(())
    }

    /// Waits for work: a completion, the engine's timer, or a task woken or
    /// spawned on another thread. Parks the thread, unless the scheduler
    /// spins and its last wait was short enough for spinning to have caught
    /// what ended it: then it polls for the work first, with the thread
    /// awake, for up to the spin budget. No timer of the engine's ends the
    /// wait of a runtime whose clock is paused; see
    /// [`Scheduler::wait_paused`].
    #[inline(never)]
    fn wait(&self, main: &Main) -> io::Result<()> {
        // A callback can enqueue remote work and turn the engine itself,
        // consuming its unpark. Only an idle turn needs this final check.
        if self.shared.pending.load(Ordering::Acquire) {
            return Engine::turn_while_busy(&self.engine);
        }
        if self.shared.time.is_paused() {
            return self.wait_paused(main);
        }
        if self.spin.is_zero() {
            return Engine::park(&self.engine, None);
        }
        let started = Instant::now();
        let waited = if self.last_wait.get() <= self.spin {
            self.spin_then_park(main)
        } else {
            Engine::park(&self.engine, None)
        };
        self.last_wait.set(started.elapsed());
        waited
    }

    /// Polls for work for up to the spin budget, then parks if none has
    /// come; see [`Scheduler::wait`].
    fn spin_then_park(&self, main: &Main) -> io::Result<()> {
        // What the pass queued goes to the kernel first, as a park would
        // send it: what is waited for may be a reply to it. A completion
        // this delivers ends the wait before it begins.
        Engine::submit(&self.engine)?;
        self.fire_timers();
        if self.has_ready_tasks() || main.is_woken() {
            return Ok(());
        }
        // The submit and timer callbacks may have edited the wheel.
        self.publish_wake()?;
        let started = Instant::now();
        loop {
            if Engine::has_work(&self.engine) {
                // Something the park takes at once: the kernel's work,
                // posted completions, or an unpark, which it consumes.
                return Engine::park(&self.engine, None);
            }
            if self.shared.pending.load(Ordering::Acquire) {
                // Work from another thread, which the pass takes next.
                return Ok(());
            }
            if started.elapsed() >= self.spin {
                return Engine::park(&self.engine, None);
            }
            hint::spin_loop();
        }
    }

    /// Waits for work with the clock paused. The wheel's deadlines are
    /// instants that such a clock reaches only by being moved, so the
    /// engine has no timer for them, and if nothing else would end a park
    /// at once, the clock moves on to the next of them in place of the wait
    /// for it. With no deadline to move on to, or with work under way that
    /// holds the clock, the thread parks until an event or another thread
    /// ends the wait.
    #[cold]
    fn wait_paused(&self, main: &Main) -> io::Result<()> {
        // As before a spin: what the pass queued goes to the kernel, and a
        // completion that this delivers is work that no time need pass for.
        Engine::submit(&self.engine)?;
        if self.has_ready_tasks() || main.is_woken() {
            return Ok(());
        }
        if Engine::has_work(&self.engine) {
            // Events, or an unpark, either of which the park takes at once.
            return Engine::park(&self.engine, None);
        }
        // Work from another thread, or the timers the clock has moved on
        // to: the pass takes either next.
        if self.shared.pending.load(Ordering::Acquire) || self.auto_advance() {
            return Ok(());
        }
        Engine::park(&self.engine, None)
    }

    /// Moves a paused clock on to the wheel's next deadline and fires the
    /// timers due then, in place of the wait for them. Returns whether it
    /// did, which it does not with no timer in the wheel, or while
    /// something holds the clock.
    fn auto_advance(&self) -> bool {
        let moved = self
            .timers
            .next_deadline()
            .is_some_and(|deadline| self.shared.time.advance_to(deadline));
        if moved {
            self.fire_due();
        }
        moved
    }

    /// Fires the timers due, once the engine's timer has said some may be.
    #[inline]
    fn fire_timers(&self) {
        if self.published.get() != WheelWake::Published(None) && Engine::wheel_fired(&self.engine) {
            self.published.set(WheelWake::Consumed);
            self.fire_due();
        }
    }

    /// Fires the timers due by the clock: read anew, however stale the
    /// pass's reading, and kept for the timers armed as the woken tasks run.
    fn fire_due(&self) {
        let now = self.shared.time.now();
        self.now.set(Some(now));
        self.timers.fire(now, |id| {
            self.shared
                .clock
                .get()
                .expect("installed remote timer")
                .fire(id, &self.timers, now);
        });
    }

    /// Moves the tasks woken on other threads into the run queue, takes in
    /// the tasks spawned there, and removes the timers let go of there.
    #[inline]
    fn take_remote(&self) {
        // Anything queued after the check sets the flag again, and unparks
        // the ring: the next turn takes it.
        if self.shared.pending.load(Ordering::Acquire) {
            self.take_pending();
        }
    }

    /// What [`Scheduler::take_remote`] takes, once the flag says that
    /// something may have been queued.
    fn take_pending(&self) {
        self.shared.pending.store(false, Ordering::Relaxed);
        let mut scratch = self.remote_scratch.take();
        scratch.tasks.clear();
        scratch.spawns.clear();
        let (incoming, timers, clock_changed) = {
            let mut remote = self.shared.lock();
            let incoming = remote.tasks.len() + remote.spawns.len();
            mem::swap(&mut remote.tasks, &mut scratch.tasks);
            mem::swap(&mut remote.spawns, &mut scratch.spawns);
            (
                incoming,
                mem::take(&mut remote.timers),
                mem::take(&mut remote.clock_changed),
            )
        };
        if incoming != 0 {
            // A lone task arriving while local work is runnable can
            // be one leg of a handoff. Check for its follow-up sooner.
            // An idle worker or a burst needs no shorter turn.
            self.budget.set(if incoming == 1 && self.has_ready_tasks() {
                HANDOFF_BUDGET
            } else {
                BUDGET
            });
        }
        // Outside the lock: adopting tasks and dropping remote refs can touch
        // the task slab, run queue, or deallocator without blocking senders.
        for remote in scratch.tasks.drain(..) {
            if remote.claim() {
                self.queue.push_back(LocalRef::adopt(remote));
            }
        }
        for spawned in scratch.spawns.drain(..) {
            task::adopt_spawned(spawned, self);
        }
        // Keep the scratch buffers' allocations for subsequent remote turns.
        let mut slot = self.remote_scratch.borrow_mut();
        if slot.tasks.capacity() < scratch.tasks.capacity() {
            slot.tasks = scratch.tasks;
        }
        if slot.spawns.capacity() < scratch.spawns.capacity() {
            slot.spawns = scratch.spawns;
        }
        drop(slot);
        // Outside the lock: dropping a waker can drop a task, which can reach
        // this runtime or another.
        for key in timers {
            self.timers.remove_from_queue(key);
        }
        if clock_changed && let Some(clock) = self.shared.clock.get() {
            clock.apply(&self.timers);
        }
    }

    /// Drops the future of every unfinished task, on this thread.
    pub(crate) fn shutdown(&self) {
        let (woken, spawned) = {
            let mut remote = self.shared.lock();
            remote.closed = true;
            remote.timers.clear();
            (mem::take(&mut remote.tasks), mem::take(&mut remote.spawns))
        };
        drop(woken);
        if let Some(clock) = self.shared.clock.get() {
            clock.close();
        }
        // The tasks never taken in are cancelled here, which their handles
        // report.
        for task in spawned {
            task::cancel_spawned(task);
        }
        // Dropping a future can spawn more tasks, so repeat until none is left.
        loop {
            let tasks = self.tasks.borrow_mut().take_all();
            if tasks.is_empty() {
                break;
            }
            for task in &tasks {
                task.cancel();
            }
        }
        self.queue.clear();
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        #[cfg(not(ruio_allocator = "fast"))]
        for bucket in &mut self.tasks_freed.get_mut().buckets {
            let Some(layout) = bucket.layout else {
                continue;
            };
            for block in bucket.blocks.drain(..) {
                // SAFETY: the blocks are the allocator's, of `layout`, with
                // nothing in them: the tasks they held were dropped as they
                // were freed.
                unsafe { alloc::dealloc(block.as_ptr(), layout) };
            }
        }
        // The wheel goes with the scheduler: nothing is left to find the
        // runtime for.
        let id = self.shared.id;
        RUNTIMES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(known, _)| *known != id);
        // Tasks still held, by their handles, may hold the part beyond it.
        // SAFETY: this is the runtime's thread, the scheduler stays on it,
        // and its hold, counted as it was made, is let go of once.
        unsafe { Shared::release_hold(Arc::as_ptr(&self.shared)) };
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;

#[cfg(all(test, not(ruio_loom)))]
mod tests {
    use super::*;
    use crate::Runtime;

    // On the engines that keep their timers as park does and may be spun on.
    #[cfg(all(
        any(ruio_park, ruio_epoll),
        not(all(target_arch = "wasm32", target_os = "unknown"))
    ))]
    #[test]
    fn the_submit_before_spinning_cannot_consume_the_wheels_wake() {
        use std::future::Future;
        use std::pin::Pin;

        use ruio_engine::Unpark;

        let runtime = Runtime::new().unwrap();
        runtime.block_on(async {
            let scheduler = &runtime.scheduler;
            let main = Main::new(scheduler);
            assert!(main.take_wake());
            let mut nap = crate::time::sleep_until(scheduler.now() + Duration::from_millis(1));
            main.poll(|cx| assert!(Pin::new(&mut nap).poll(cx).is_pending()));
            scheduler.publish_wake().unwrap();
            let (due, _) = scheduler.timers.next_wake().unwrap();
            std::thread::sleep(due.saturating_sub(<Native as Engine>::monotonic_now()));
            assert!(Engine::has_work(scheduler.engine()));
            // Bound the park even if the submit clears the alarm and the
            // spin path forgets to deliver it.
            Engine::unparker(scheduler.engine()).unpark();
            scheduler.spin_then_park(&main).unwrap();
            assert!(main.take_wake());
        });
    }

    #[cfg(not(ruio_single_threaded))]
    #[test]
    fn consecutive_remote_spawns_do_not_wait_out_a_busy_budget() {
        use std::sync::atomic::AtomicUsize;

        let runtime = Runtime::new().unwrap();
        let polls = Arc::new(AtomicUsize::new(0));
        let counter = polls.clone();
        let _busy = runtime.spawn(async move {
            loop {
                counter.fetch_add(1, Ordering::Relaxed);
                crate::yield_now().await;
            }
        });
        let handle = runtime.handle();
        let first = runtime.handle().spawn(async move {
            let before = polls.load(Ordering::Relaxed);
            // Submit the follow-up during the first task's poll.
            let next = std::thread::spawn(move || {
                handle.spawn(async move { polls.load(Ordering::Relaxed) - before })
            })
            .join()
            .unwrap();
            next.await.unwrap()
        });
        let polls = runtime.block_on(first).unwrap();
        assert!(polls <= HANDOFF_BUDGET, "handoff waited for {polls} polls");
    }

    #[test]
    fn a_remote_main_wake_needs_no_run_queue_entry() {
        let runtime = Runtime::new().unwrap();
        let scheduler = &runtime.scheduler;
        let main = Main::new(scheduler);
        assert!(main.take_wake());
        // No runtime is entered, so the wake goes through the remote queue.
        main.poll(|cx| cx.waker().wake_by_ref());
        scheduler.take_remote();
        assert!(main.take_wake());
        assert!(!scheduler.has_ready_tasks());
        assert!(main.into_idle().is_some());
    }

    /// Freed blocks come back for the next task of their layout, each
    /// layout apart, up to the kept count; the rest go to the allocator.
    #[cfg(not(ruio_allocator = "fast"))]
    #[test]
    fn freed_tasks_are_kept_for_their_layout() {
        let runtime = Runtime::new().unwrap();
        runtime.block_on(async {
            crate::context::with_current(|scheduler| {
                let small = Layout::from_size_align(64, 8).unwrap();
                let large = Layout::from_size_align(256, 16).unwrap();
                let first = scheduler.alloc_task(small);
                let second = scheduler.alloc_task(large);
                // SAFETY: the blocks are the allocator's, of these layouts,
                // and nothing was put in them.
                unsafe { scheduler.free_task(first, small) };
                // SAFETY: as above.
                unsafe { scheduler.free_task(second, large) };
                assert_eq!(scheduler.alloc_task(small), first);
                assert_eq!(scheduler.alloc_task(large), second);
                let blocks: Vec<_> = (0..CACHED_TASKS + 1)
                    .map(|_| scheduler.alloc_task(small))
                    .collect();
                for &block in &blocks {
                    // SAFETY: as above.
                    unsafe { scheduler.free_task(block, small) };
                }
                let kept = scheduler.tasks_freed.borrow().buckets[0].blocks.len();
                assert_eq!(kept, CACHED_TASKS);
                // The two in use go back too: the small one to the allocator,
                // its bucket being full, and the large one to its bucket. The
                // scheduler frees what it kept as it is dropped.
                // SAFETY: as above.
                unsafe { scheduler.free_task(first, small) };
                // SAFETY: as above.
                unsafe { scheduler.free_task(second, large) };
            })
            .unwrap();
        });
    }

    #[test]
    fn a_runtime_is_found_by_its_id_while_it_lives() {
        let runtime = Runtime::new().unwrap();
        let id = Engine::id(runtime.scheduler.engine());
        let found = Shared::find(id).expect("a live runtime is registered");
        assert_eq!(found.id(), id);
        drop(found);
        drop(runtime);
        assert!(
            Shared::find(id).is_none(),
            "a dropped runtime is struck off"
        );
        assert!(Shared::find(u64::MAX).is_none());
    }

    #[cfg(not(ruio_allocator = "fast"))]
    #[test]
    fn task_cache_reclaims_empty_buckets_for_new_layouts() {
        let runtime = Runtime::new().unwrap();
        runtime.block_on(async {
            crate::context::with_current(|scheduler| {
                // Claim every bucket with a distinct layout, then drain them.
                let layouts: Vec<_> = (0..CACHED_LAYOUTS)
                    .map(|i| Layout::from_size_align(64 + i * 16, 8).unwrap())
                    .collect();
                for &layout in &layouts {
                    let block = scheduler.alloc_task(layout);
                    // SAFETY: allocated by `alloc_task` of `layout`, unused.
                    unsafe { scheduler.free_task(block, layout) };
                    let reused = scheduler.alloc_task(layout);
                    assert_eq!(reused, block);
                    // SAFETY: as above; free directly back to allocator so the
                    // bucket stays empty after testing reclamation below.
                    unsafe { alloc::dealloc(reused.as_ptr(), layout) };
                }
                // A layout past `CACHED_LAYOUTS` reclaims an empty bucket.
                let extra = Layout::from_size_align(64 + CACHED_LAYOUTS * 16, 8).unwrap();
                let block = scheduler.alloc_task(extra);
                // SAFETY: allocated by `alloc_task` of `extra`, unused.
                unsafe { scheduler.free_task(block, extra) };
                let reused = scheduler.alloc_task(extra);
                assert_eq!(reused, block);
                // SAFETY: as above.
                unsafe { alloc::dealloc(reused.as_ptr(), extra) };
            })
            .unwrap();
        });
    }

    #[test]
    fn tasks_slab_reuses_vacant_slots_via_intrusive_free_list() {
        let runtime = Runtime::new().unwrap();
        runtime.block_on(async {
            crate::context::with_current(|scheduler| {
                let mut slab = Tasks::default();
                let m0 = Main::new(scheduler);
                let m1 = Main::new(scheduler);
                let m2 = Main::new(scheduler);
                let p0 = m0.as_ptr();
                let p1 = m1.as_ptr();
                let p2 = m2.as_ptr();
                // SAFETY: each `Main` header is live on this thread.
                let i0 = slab.insert(unsafe { LocalRef::from_raw(p0) });
                // SAFETY: as above.
                let i1 = slab.insert(unsafe { LocalRef::from_raw(p1) });
                // SAFETY: as above.
                let i2 = slab.insert(unsafe { LocalRef::from_raw(p2) });
                assert_eq!((i0, i1, i2), (0, 1, 2));
                // Prevent `m0..m2` from double-releasing the local ref transferred
                // into `slab`.
                mem::forget((m0, m1, m2));

                let r1 = slab.remove(i1).unwrap();
                assert_eq!(r1.as_ptr(), p1);
                assert!(slab.remove(i1).is_none());
                let r0 = slab.remove(i0).unwrap();
                assert_eq!(r0.as_ptr(), p0);

                // LIFO reuse of freed slots without growing `slots`.
                assert_eq!(slab.insert(r0), i0);
                assert_eq!(slab.insert(r1), i1);
                assert_eq!(slab.slots.len(), 3);

                let remaining = slab.take_all();
                assert_eq!(remaining.len(), 3);
                assert!(slab.remove(i2).is_none());
            })
            .unwrap();
        });
    }

    #[cfg(not(ruio_single_threaded))]
    #[test]
    fn tls_helpers_are_safe_during_thread_exit() {
        use std::task::{Context, Waker};

        struct OnExit;
        impl Drop for OnExit {
            fn drop(&mut self) {
                assert!(!crate::context::is_active());
                let mut cx = Context::from_waker(Waker::noop());
                assert!(crate::coop::poll_proceed(&mut cx).is_ready());
            }
        }
        thread_local! {
            static GUARD: OnExit = const { OnExit };
        }
        std::thread::spawn(|| {
            GUARD.with(|_| {});
            let rt = Runtime::new().unwrap();
            rt.block_on(async {
                crate::yield_now().await;
            });
        })
        .join()
        .unwrap();
    }

    #[test]
    fn main_yield_runs_all_queued_tasks_before_resuming() {
        use std::rc::Rc;

        let runtime = Runtime::new().unwrap();
        let ran = Rc::new(Cell::new(0usize));
        runtime.block_on(async {
            for _ in 0..8 {
                let ran = Rc::clone(&ran);
                drop(crate::spawn(async move {
                    ran.set(ran.get() + 1);
                }));
            }
            crate::yield_now().await;
            assert_eq!(ran.get(), 8);
        });
    }

    #[cfg(all(not(ruio_single_threaded), not(ruio_allocator = "fast")))]
    #[test]
    fn detached_remote_task_from_other_thread_does_not_enter_worker_task_cache() {
        use std::sync::atomic::AtomicBool;

        let runtime = Runtime::new().unwrap();
        let handle = runtime.handle();
        let done = Arc::new(AtomicBool::new(false));
        let done_task = Arc::clone(&done);

        // Spawn a detached task from outside `runtime`, so the worker thread
        // drops the last reference and runs `RemoteTask::dealloc`.
        std::thread::spawn(move || {
            drop(handle.spawn(async move {
                done_task.store(true, Ordering::Release);
            }));
        })
        .join()
        .unwrap();

        runtime.block_on(async {
            while !done.load(Ordering::Acquire) {
                crate::yield_now().await;
            }
            // Give the worker's own `tasks_freed` cache an inspection: no
            // foreign-allocated task block may have been retained here.
            let cached: usize = crate::context::with_current(|scheduler| {
                scheduler
                    .tasks_freed
                    .borrow()
                    .buckets
                    .iter()
                    .map(|bucket| bucket.blocks.len())
                    .sum()
            })
            .unwrap();
            assert_eq!(cached, 0);
        });
    }
}
