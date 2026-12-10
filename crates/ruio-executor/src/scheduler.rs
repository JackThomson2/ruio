//! The scheduler of one thread: the tasks it owns, the queue of those ready to
//! run, and the loop that runs them and turns the engine.

use std::alloc::{self, Layout};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::hint;
use std::io;
use std::mem;
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

use ruio_engine::Window;

use crate::engine::{self, Engine, Native};
use crate::task::{self, JoinHandle, LocalRef, Main, RemoteRef, Task};
use crate::time::{RemoteClock, Timers};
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
const CACHED_TASKS: usize = 64;

/// How many layouts of task a scheduler keeps freed allocations of: the
/// first that many whose tasks are freed on its thread.
const CACHED_LAYOUTS: usize = 4;

/// The allocations of tasks freed on the scheduler's thread, kept for spawns
/// of tasks of the same layout, which then take no call into the allocator,
/// as the frees did not. A task's layout is its future's, so a program has
/// few.
#[derive(Default)]
struct TaskCache {
    buckets: [Bucket; CACHED_LAYOUTS],
}

/// The kept blocks of one layout.
#[derive(Default)]
struct Bucket {
    /// The layout the blocks have, once a task of it has been freed.
    layout: Option<Layout>,
    blocks: Vec<NonNull<u8>>,
}

impl TaskCache {
    /// The bucket of `layout`, if a task of it has been freed.
    #[inline]
    fn bucket(&mut self, layout: Layout) -> Option<&mut Bucket> {
        self.buckets
            .iter_mut()
            .find(|bucket| bucket.layout == Some(layout))
    }

    /// The bucket of `layout`, or an empty one claimed for it, if any is.
    #[inline]
    fn bucket_for(&mut self, layout: Layout) -> Option<&mut Bucket> {
        let bucket = self
            .buckets
            .iter_mut()
            .find(|bucket| bucket.layout.is_none_or(|kept| kept == layout))?;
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
}

/// How many hold a runtime's shared part by a count of the runtime's thread
/// rather than an atomic reference each: the scheduler, until it is dropped,
/// and the tasks it spawned, from their spawn until they are freed or may be
/// freed on another thread. Holding the part so takes no atomic operation,
/// and while anything is counted the count holds one reference of the
/// part's own for all of them, as a task's local references hold one of the
/// task's.
struct Holds(Cell<usize>);

// SAFETY: only the runtime's thread touches the count: the scheduler, which
// stays on its thread, and the tasks counted, which are spawned and freed
// there. A task that may be freed on another thread lets go of its count
// first, on the runtime's thread, and holds an atomic reference instead.
unsafe impl Sync for Holds {}

/// The runtimes alive in the process, by id, for what names a runtime
/// rather than holding it to find it again: a sleep dropped away from the
/// thread of the wheel its timer is in; see [`Shared::find`].
static RUNTIMES: Mutex<Vec<(u64, Weak<Shared>)>> = Mutex::new(Vec::new());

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

    #[inline]
    fn notify(&self) {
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
        let held = this.holds.0.get();
        if held == 0 {
            // SAFETY: the `Arc` keeps the part alive, and the pointer is the
            // one it gives.
            unsafe { Arc::increment_strong_count(Arc::as_ptr(this)) };
        }
        this.holds.0.set(held + 1);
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
        let left = holds.get() - 1;
        holds.set(left);
        if left == 0 {
            // SAFETY: the count's reference, which the first hold took.
            unsafe { Arc::decrement_strong_count(this) };
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Remote> {
        self.remote.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The tasks a scheduler owns, each at a fixed index until it finishes.
#[derive(Default)]
struct Tasks {
    slots: Vec<Option<LocalRef>>,
    free: Vec<usize>,
}

impl Tasks {
    #[inline]
    fn insert(&mut self, task: LocalRef) -> usize {
        match self.free.pop() {
            Some(index) => {
                self.slots[index] = Some(task);
                index
            }
            None => {
                self.slots.push(Some(task));
                self.slots.len() - 1
            }
        }
    }

    #[inline]
    fn remove(&mut self, index: usize) -> Option<LocalRef> {
        let task = self.slots.get_mut(index)?.take()?;
        self.free.push(index);
        Some(task)
    }

    fn take_all(&mut self) -> Vec<LocalRef> {
        self.free.clear();
        self.slots.drain(..).flatten().collect()
    }
}

/// Ready tasks. The FIFO is `head` followed by `tail`, which is empty
/// whenever `head` is absent. A lone FIFO task needs no buffer, and a wake
/// that fills the LIFO slot need not borrow the FIFO.
#[derive(Default)]
struct ReadyQueue {
    head: Cell<Option<LocalRef>>,
    tail: RefCell<VecDeque<LocalRef>>,
    /// The task most recently woken by the running task.
    lifo: Cell<Option<LocalRef>>,
    /// How many tasks in a row came from the LIFO slot.
    lifo_streak: Cell<u32>,
}

impl ReadyQueue {
    /// Inspect a slot without cloning or releasing its task reference.
    #[inline]
    fn vacant(slot: &Cell<Option<LocalRef>>) -> bool {
        let task = slot.take();
        let vacant = task.is_none();
        slot.set(task);
        vacant
    }

    #[inline]
    fn is_empty(&self) -> bool {
        Self::vacant(&self.head) && Self::vacant(&self.lifo)
    }

    #[inline]
    fn push_back(&self, task: LocalRef) {
        if Self::vacant(&self.head) {
            self.head.set(Some(task));
        } else {
            self.push_tail(task);
        }
    }

    /// Keep the deque's borrow and possible growth out of an inline-slot wake.
    #[inline(never)]
    fn push_tail(&self, task: LocalRef) {
        self.tail.borrow_mut().push_back(task);
    }

    #[inline]
    fn push_lifo(&self, task: LocalRef) {
        if let Some(displaced) = self.lifo.replace(Some(task)) {
            self.push_back(displaced);
        }
    }

    fn extend(&self, mut tasks: impl Iterator<Item = LocalRef>) {
        let Some(first) = tasks.next() else { return };
        self.push_back(first);
        self.tail.borrow_mut().extend(tasks);
    }

    /// Give the FIFO its turn. Only reset the LIFO streak once the FIFO
    /// drains, so a task woken repeatedly by queued siblings (such as an
    /// HTTP/2 connection woken by each stream task) cannot preempt every
    /// remaining task in the burst.
    #[inline]
    fn pop_fifo(&self) -> Option<LocalRef> {
        if Self::vacant(&self.head) {
            self.lifo_streak.set(0);
            return None;
        }
        let next = self.tail.borrow_mut().pop_front();
        if next.is_none() {
            self.lifo_streak.set(0);
        }
        self.head.replace(next)
    }

    /// Prefer the LIFO slot for at most `LIFO_LIMIT` turns while FIFO work is
    /// queued.
    #[inline]
    fn pop(&self) -> Option<LocalRef> {
        let Some(task) = self.lifo.take() else {
            return self.pop_fifo();
        };
        if Self::vacant(&self.head) {
            self.lifo_streak.set(0);
            return Some(task);
        }
        let streak = self.lifo_streak.get();
        if streak < LIFO_LIMIT {
            self.lifo_streak.set(streak + 1);
            return Some(task);
        }
        // Pop before appending a deferred task, so yielding the slot to
        // a full FIFO need not grow it.
        let first = self.pop_fifo().expect("FIFO head checked non-empty");
        self.push_back(task);
        Some(first)
    }

    fn clear(&self) {
        self.lifo_streak.set(0);
        // Empty the whole queue before releasing any of its task references.
        drop((self.head.take(), self.tail.take(), self.lifo.take()));
    }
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
    /// notification even an unchanged window needs to be published again.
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
    /// reads.
    tasks_freed: Box<RefCell<TaskCache>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WheelWake {
    Published(Option<Window>),
    Consumed,
}

impl Scheduler {
    pub(crate) fn new(engine: Native, spin: Duration) -> Self {
        let id = Engine::id(&engine);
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
            holds: Holds(Cell::new(0)),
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
            timers: Timers::new(),
            published: Cell::new(WheelWake::Published(None)),
            spin: if <Native as Engine>::SPINS {
                spin
            } else {
                Duration::ZERO
            },
            last_wait: Cell::new(Duration::ZERO),
            now: Cell::new(None),
            tasks_freed: Box::new(RefCell::new(TaskCache::default())),
        }
    }

    /// Memory for a task of `layout`: a freed task's, if one of that layout
    /// is kept, and otherwise the allocator's.
    #[inline]
    pub(crate) fn alloc_task(&self, layout: Layout) -> NonNull<u8> {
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
                let now = Instant::now();
                self.now.set(Some(now));
                now
            }
        }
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

    /// Runs up to [`BUDGET`] ready tasks and fires the due timers, then turns
    /// the engine: without waiting if anything is ready to run, otherwise
    /// parking until a completion arrives, another thread wakes a task, or the
    /// next timer is due.
    ///
    /// # Panics
    ///
    /// If the engine fails, which means events were lost.
    pub(crate) fn tick(&self, main: &Main) {
        let budget = self.budget.get();
        if budget < BUDGET {
            self.budget.set((budget * 2).min(BUDGET));
        }
        for _ in 0..budget {
            let Some(task) = self.queue.pop() else {
                break;
            };
            self.running.set(task.as_ptr().cast());
            task.run(self);
            self.running.set(ptr::null());
        }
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
        self.now.set(None);
    }

    /// Publish the result of a batch of edits, not its intermediate arms.
    /// A park takes no relative timeout and a busy turn reads no clock here.
    #[inline]
    fn publish_wake(&self) -> io::Result<()> {
        let window = self.timers.next_wake().map(|(a, b)| Window::new(a, b));
        let snapshot = WheelWake::Published(window);
        if self.published.get() != snapshot {
            Engine::set_wheel_wake(&self.engine, window)?;
            self.published.set(snapshot);
        }
        Ok(())
    }

    /// Waits for work: a completion, the engine's timer, or a task woken or
    /// spawned on another thread. Parks the thread, unless the scheduler
    /// spins and its last wait was short enough for spinning to have caught
    /// what ended it: then it polls for the work first, with the thread
    /// awake, for up to the spin budget.
    #[inline(never)]
    fn wait(&self, main: &Main) -> io::Result<()> {
        // A callback can enqueue remote work and turn the engine itself,
        // consuming its unpark. Only an idle turn needs this final check.
        if self.shared.pending.load(Ordering::Acquire) {
            return Engine::turn_while_busy(&self.engine);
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

    /// Fires the timers due, once the engine's timer has said some may be.
    #[inline]
    fn fire_timers(&self) {
        if Engine::wheel_fired(&self.engine) {
            self.published.set(WheelWake::Consumed);
            // Read anew, however stale the pass's reading, and kept for the
            // timers armed as the woken tasks run.
            let now = Instant::now();
            self.now.set(Some(now));
            self.timers.fire(now, |id| {
                self.shared
                    .clock
                    .get()
                    .expect("installed remote timer")
                    .fire(id, &self.timers, now);
            });
        }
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
        let (timers, clock_changed) = {
            let mut remote = self.shared.lock();
            let incoming = remote.tasks.len() + remote.spawns.len();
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
            if !remote.tasks.is_empty() {
                // A task woken here meanwhile is in the queue already.
                let claimed = remote
                    .tasks
                    .drain(..)
                    .filter(RemoteRef::claim)
                    .map(LocalRef::adopt);
                self.queue.extend(claimed);
            }
            // Taking a task in runs no code but the scheduler's own.
            for spawned in remote.spawns.drain(..) {
                task::adopt_spawned(spawned, self);
            }
            (
                mem::take(&mut remote.timers),
                mem::take(&mut remote.clock_changed),
            )
        };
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Runtime;

    #[cfg(not(ruio_io))]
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
}
