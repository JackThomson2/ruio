//! A pool of threads for blocking work, and [`spawn_blocking`], which runs a
//! closure on one and hands its output back to whoever awaits it.
//!
//! A runtime's thread must not block: a system call that waits, such as a
//! name lookup, or work that runs long, holds up every task of the runtime
//! and the ring under them. `spawn_blocking` runs such a closure on a thread
//! of a pool the process shares, and gives a [`BlockingHandle`] that awaits
//! the output from any thread, inside a runtime or not. The pool makes
//! threads as jobs come, up to a limit, and lets them go once they have been
//! idle for a while; a program that wants other limits for it builds it
//! with [`Builder::build_global`] before its first use, and one that wants a
//! pool of its own for some of its work makes a [`Pool`].
//!
//! A job is one allocation: the closure, its output and the waker of the
//! task awaiting it, with one word of state they are handed over through,
//! as the halves of a [`oneshot`](crate::sync::oneshot) channel hand over
//! their value. The worker publishes the output and finds the waker with
//! one read-modify-write. Once the job is complete, the handle can take
//! the output and be dropped without writing the state. The queue mutex
//! is taken once to submit a job or a group from [`Pool::spawn_batch`].
//! Workers take one job at a time. For a full group, they share a cursor
//! so that taking the next job does not require taking the queue mutex
//! again. Idle workers wait on a condition variable. A job wakes one
//! worker, if one waits, or makes a thread if none does and the limit
//! allows. No job waits for a thread that is not coming. A pool may
//! let one worker spin before sleeping, so that
//! a job that comes soon after the last is taken without a system call.
//! Spinning is off unless set, as it takes a core from a runtime pinned there.
//! A job runs in the quality-of-service class of the thread that submitted
//! it, as the system's own dispatch queues pass a class on with their work
//! on macOS, iOS and watchOS, or in the pool's, if it was built with one:
//! a worker reads its own class before each job, which the job before may
//! have changed, and takes on the job's with a system call when the two
//! differ. Where the system cannot say which class a thread is in, as on
//! Windows and Linux, the class of a thread is the one ruio last put it in;
//! and as a thread on Linux starts in the class of the thread that made
//! it, a worker made by a thread of another class than its own puts itself
//! in its own first.

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, OnceLock, PoisonError};
use std::task::{Context, Poll, Waker, ready};
#[cfg(not(all(test, ruio_loom)))]
use std::thread;
use std::time::Duration;
#[cfg(not(all(test, ruio_loom)))]
use std::time::Instant;

#[cfg(all(test, ruio_loom))]
use loom::thread;

use crate::coop;
use crate::facade::atomic::{AtomicBool, AtomicUsize, Ordering};
use crate::facade::{Condvar, Mutex, MutexGuard, UnsafeCell};
use crate::qos::Class;
use crate::task::JoinError;
use crate::time::Hold;

#[inline]
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The handle asked for the job not to run. The worker checks once before
/// calling the closure.
const CANCELLED: usize = 1;
/// The output is written: the job is over.
const COMPLETE: usize = 2;
/// The handle's waker is registered, to be woken as the job completes.
const RX_TASK: usize = 4;

/// Bound the work under one queue lock and let workers start a long batch
/// before its producer has finished building it.
const SUBMIT_CHUNK: usize = 128;

/// How many threads a pool may have unless set. On iOS and watchOS it is as
/// many as the system lets the concurrent dispatch queues of an app run on
/// an iPhone or a watch (`kern.wq_max_constrained_threads`: five a CPU, and
/// 64 at least), whose work the pool's is like: such a device pays in
/// energy and memory for each thread that a burst of file I/O would
/// otherwise make.
#[cfg(any(target_os = "ios", target_os = "watchos"))]
const THREADS: usize = 64;
/// On 32-bit WebAssembly with threads, every worker stack comes out of the
/// single 4 GiB linear address space, so cap the default pool conservatively.
#[cfg(ruio_wasm_threads)]
const THREADS: usize = 32;
/// How many threads a pool may have unless set.
#[cfg(not(any(target_os = "ios", target_os = "watchos", ruio_wasm_threads)))]
const THREADS: usize = 512;

/// Runs `f` on a thread of the process's pool of threads for blocking work,
/// and gives a handle that awaits its output; see [`Pool::spawn`].
///
/// The pool has the default configuration of [`Builder`], up to 512
/// threads, 64 on iOS and watchOS, each let go after ten seconds idle, and
/// no spinning, unless the program built it with [`Builder::build_global`].
///
/// ```
/// # ruio_executor::Runtime::new()?.block_on(async {
/// let sum = ruio_executor::spawn_blocking(|| (1..=100u64).sum::<u64>())
///     .await
///     .unwrap();
/// assert_eq!(sum, 5050);
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn spawn_blocking<F, R>(f: F) -> BlockingHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    global().spawn(f)
}

/// The pool [`spawn_blocking`] runs its closures on, and ruio's I/O its
/// blocking work: made at the first use, unless [`Builder::build_global`]
/// made it before, and never dropped.
pub fn global() -> &'static Pool {
    GLOBAL.get_or_init(Pool::new)
}

/// The process's pool; see [`global`].
static GLOBAL: OnceLock<Pool> = OnceLock::new();

/// Configures and creates a [`Pool`].
#[derive(Clone, Debug)]
pub struct Builder {
    threads: usize,
    keep_alive: Duration,
    spin: Duration,
    stack_size: Option<usize>,
    /// The class every job runs in, rather than its spawner's.
    class: Option<Class>,
}

impl Builder {
    /// A builder with the default configuration: up to 512 threads, 64 on
    /// iOS and watchOS, each let go after ten seconds idle, no spinning, the
    /// standard library's stack size, and each job in the class of the
    /// thread that spawned it.
    pub fn new() -> Self {
        Self {
            threads: THREADS,
            keep_alive: Duration::from_secs(10),
            spin: Duration::ZERO,
            stack_size: None,
            class: None,
        }
    }

    /// Sets how many threads the pool may have at once. Jobs beyond that
    /// wait in the queue for a thread to finish its job.
    ///
    /// # Panics
    ///
    /// If `threads` is zero.
    pub fn threads(mut self, threads: usize) -> Self {
        assert!(threads > 0, "a pool has at least one thread");
        self.threads = threads;
        self
    }

    /// Sets how long a thread with nothing to do waits for a job before it
    /// goes.
    pub fn keep_alive(mut self, keep_alive: Duration) -> Self {
        self.keep_alive = keep_alive;
        self
    }

    /// Lets one idle thread spin for up to `budget`, looking for the next
    /// job, while the other idle threads sleep. A job that comes within the
    /// budget is taken without the system calls that wake a waiting thread,
    /// and without the wait for the kernel to run it. A spinning thread
    /// occupies its core, so this is for pools whose jobs come close
    /// together, on hosts with cores to spare beside the runtimes' own.
    ///
    /// Off unless set; `Duration::ZERO` turns it off.
    pub fn spin(mut self, budget: Duration) -> Self {
        self.spin = budget;
        self
    }

    /// Sets the stack size of the pool's threads, in bytes; the standard
    /// library's unless set.
    pub fn stack_size(mut self, bytes: usize) -> Self {
        self.stack_size = Some(bytes);
        self
    }

    /// Runs every job of the pool in quality-of-service class `qos`,
    /// whatever the class of the thread that spawns it, as a dispatch queue
    /// of a class does: work an interactive runtime hands off that no one
    /// waits on, say, run at [`Qos::Background`](crate::Qos::Background).
    ///
    /// Nothing raises a job's class while a task of a higher one awaits it,
    /// and under load, or to save power, the system can hold work of a low
    /// class back for long: give a pool of a low class only the work
    /// nothing urgent waits for.
    ///
    /// Unless set, each job runs in the class of the thread that spawned it.
    pub fn qos(mut self, qos: crate::Qos) -> Self {
        self.class = Some(qos.class());
        self
    }

    /// Creates the pool, with no threads until the first job comes.
    pub fn build(&self) -> Pool {
        Pool {
            inner: Arc::new(Inner {
                shared: Mutex::new(Shared {
                    queue: Queue::default(),
                    threads: 0,
                    idle: 0,
                    notified: 0,
                    spinning: false,
                    closed: false,
                }),
                condvar: Condvar::new(),
                spin_ready: AtomicBool::new(false),
                limit: self.threads,
                keep_alive: self.keep_alive,
                spin: self.spin,
                stack_size: self.stack_size,
                class: self.class,
            }),
        }
    }

    /// Creates the pool as the process's, the one [`global`] gives, which
    /// [`spawn_blocking`] and ruio's I/O use for blocking work: so that a
    /// program can bound the threads that work takes, or give them a stack
    /// of its choosing. It must come before the pool's first use, as the
    /// program starts.
    ///
    /// ```
    /// ruio_executor::blocking::Pool::builder()
    ///     .threads(8)
    ///     .build_global()?;
    /// # Ok::<(), std::io::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// `AlreadyExists` if the process's pool has been made, by an earlier
    /// call or by its first use.
    pub fn build_global(&self) -> io::Result<()> {
        GLOBAL.set(self.build()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "the process's blocking pool is in use",
            )
        })
    }
}

impl Default for Builder {
    fn default() -> Self {
        Self::new()
    }
}

/// A pool of threads that run blocking closures; see [`spawn_blocking`],
/// which runs them on the process's.
///
/// Threads are made as jobs come, up to the pool's limit, and let go after
/// its keep-alive idle. Dropping the pool lets its threads go once they have
/// run the jobs queued; a handle to such a job still gets its output.
///
/// ```
/// use std::time::Duration;
///
/// use ruio_executor::blocking::Pool;
///
/// # ruio_executor::Runtime::new()?.block_on(async {
/// let pool = Pool::builder().threads(2).keep_alive(Duration::from_secs(1)).build();
/// let answer = pool.spawn(|| 42).await.unwrap();
/// assert_eq!(answer, 42);
/// # });
/// # Ok::<(), std::io::Error>(())
/// ```
pub struct Pool {
    inner: Arc<Inner>,
}

/// What a pool and its workers share.
struct Inner {
    shared: Mutex<Shared>,
    /// Waited on by workers with nothing to do.
    condvar: Condvar,
    /// Tells spinners to take the lock again. Cleared only under the lock
    /// when the queue is open and empty; the lock, not the hint, publishes
    /// the jobs and the close.
    spin_ready: AtomicBool,
    /// How many threads the pool may have.
    limit: usize,
    /// How long an idle thread waits for a job before it goes.
    keep_alive: Duration,
    /// How long a thread spins for a job before it waits, if at all.
    spin: Duration,
    stack_size: Option<usize>,
    /// The class every job runs in, if not its spawner's.
    class: Option<Class>,
}

struct Shared {
    /// The jobs waiting for a thread, oldest first.
    queue: Queue,
    /// How many threads the pool has, those being made included.
    threads: usize,
    /// How many threads wait on the condition variable without a wake
    /// coming to them: a job wakes one, counting it out here and into
    /// `notified`, so that the next job does not count on the same thread.
    idle: usize,
    /// How many wakes are on their way to waiting threads, each for a job.
    notified: usize,
    /// Whether one worker is spinning for the next job.
    spinning: bool,
    /// Whether the pool is dropped: the threads go once the queue is empty.
    closed: bool,
}

impl Shared {
    /// Claims the one spin slot on an open, empty queue.
    fn try_spin(&mut self) -> bool {
        !std::mem::replace(&mut self.spinning, true)
    }

    /// Releases the spin slot under the queue lock and returns whether it
    /// must retry rather than park. A push or close may have come after
    /// its last probe.
    fn finish_spin(&mut self) -> bool {
        self.spinning = false;
        !self.queue.is_empty() || self.closed
    }
}

/// Only the batch at the front can have jobs claimed from it. A worker
/// can keep a reference to it, not a reservation on any further jobs.
#[derive(Default)]
struct Queue {
    entries: VecDeque<Entry>,
    /// Includes the entire front batch until it is removed.
    jobs: usize,
}

enum Entry {
    One(Runnable),
    Batch(Arc<Batch>),
}

impl Queue {
    fn len(&self) -> usize {
        match self.entries.front() {
            Some(Entry::Batch(batch)) => self.jobs - batch.next.load(Ordering::Relaxed),
            _ => self.jobs,
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Take a single job or share the front batch. It may drain before
    /// this worker gets to claim a job from it.
    fn front(&mut self) -> Option<Entry> {
        while let Some(Entry::Batch(batch)) = self.entries.front() {
            if batch.next.load(Ordering::Relaxed) < batch.jobs.len() {
                return Some(Entry::Batch(Arc::clone(batch)));
            }
            // The last job has been claimed, not necessarily finished.
            // No reference a worker still holds can yield another job.
            self.jobs -= batch.jobs.len();
            self.entries.pop_front();
        }
        let job = self.entries.pop_front()?;
        self.jobs -= 1;
        Some(job)
    }
}

struct Batch {
    next: AtomicUsize,
    jobs: Vec<UnsafeCell<Option<Runnable>>>,
}

// SAFETY: only the worker that advances `next` past a slot can access it.
unsafe impl Sync for Batch {}

impl Batch {
    fn new(jobs: Vec<Runnable>) -> Self {
        Self {
            next: AtomicUsize::new(0),
            jobs: jobs
                .into_iter()
                .map(|job| UnsafeCell::new(Some(job)))
                .collect(),
        }
    }

    fn drain(&self) {
        while let Some(job) = self.claim() {
            job.run();
        }
    }

    fn claim(&self) -> Option<Runnable> {
        // The queue lock published the jobs. The cursor only assigns
        // indices, each to a single worker, never past the end.
        let mut i = self.next.load(Ordering::Relaxed);
        while let Some(slot) = self.jobs.get(i) {
            match self
                .next
                .compare_exchange_weak(i, i + 1, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => {
                    // SAFETY: this worker alone claimed i.
                    return slot.with_mut(|p| unsafe { (*p).take() });
                }
                Err(next) => i = next,
            }
        }
        None
    }
}

/// The unique right to run a job. The `Arc` keeps the allocation alive
/// during submission; the runnable itself is not cloneable.
struct Runnable {
    job: Arc<dyn Run>,
    /// The class of the thread that submitted the job.
    class: Class,
    /// Keeps the paused clock of the runtime whose task submitted the job
    /// from moving until the job is over: the task's wait for it takes no
    /// time on that clock.
    hold: Option<Hold>,
}

impl Runnable {
    fn run(self) {
        let Self { job, class, hold } = self;
        // The worker's class as it is, which the job before may have
        // changed. One the system refuses leaves the worker in its own,
        // and the job runs there.
        if !cfg!(all(test, ruio_loom)) && class != Class::current() {
            let _ = class.enter();
        }
        job.run();
        // Only now that the job has woken whoever awaits it: a clock
        // let go of sooner could move on before the wake is taken.
        drop(hold);
    }
}

trait Run: Send + Sync {
    fn run(self: Arc<Self>);
}

impl Inner {
    /// The class a job spawned now runs in: the pool's, or the calling
    /// thread's.
    fn job_class(&self) -> Class {
        self.class.unwrap_or_else(Class::current)
    }

    fn push(self: &Arc<Self>, job: Runnable) {
        self.enqueue(1, |queue| queue.push_back(Entry::One(job)));
    }

    fn push_batch(self: &Arc<Self>, mut jobs: Vec<Runnable>) {
        let count = jobs.len();
        if count < SUBMIT_CHUNK {
            // Short bursts need no shared allocation or cursor.
            self.enqueue(count, |queue| queue.extend(jobs.drain(..).map(Entry::One)));
            return;
        }
        let batch = Arc::new(Batch::new(jobs));
        self.enqueue(count, |queue| queue.push_back(Entry::Batch(batch)));
    }

    /// Queues already prepared jobs, never running a caller's iterator
    /// under the mutex. Reserve workers here; wake or start them outside.
    fn enqueue(self: &Arc<Self>, count: usize, append: impl FnOnce(&mut VecDeque<Entry>)) {
        let (notify, wake_all, make) = {
            let mut shared = lock(&self.shared);
            // A spinner covers one new job only if none was queued before.
            let spin = shared.spinning && shared.queue.is_empty();
            append(&mut shared.queue.entries);
            shared.queue.jobs += count;
            if spin {
                self.spin_ready.store(true, Ordering::Relaxed);
            }
            let need = count - usize::from(spin);
            if need == 0 || (shared.idle == 0 && shared.threads == self.limit) {
                return;
            }
            let notify = need.min(shared.idle);
            shared.idle -= notify;
            shared.notified += notify;
            let make = (need - notify).min(self.limit - shared.threads);
            // Broadcast only if this batch claimed every existing worker
            // from the idle count, not including threads about to be made.
            let wake_all = notify > 1 && notify == shared.threads;
            shared.threads += make;
            (notify, wake_all, make)
        };
        if wake_all {
            self.condvar.notify_all();
        } else {
            for _ in 0..notify {
                self.condvar.notify_one();
            }
        }
        if make != 0 {
            self.make_threads(make);
        }
    }

    /// Starts workers whose slots have already been reserved in `threads`.
    ///
    /// # Panics
    ///
    /// If the system cannot make the thread.
    #[cold]
    fn make_threads(self: &Arc<Self>, mut remaining: usize) {
        #[cfg(not(all(test, ruio_loom)))]
        let maker = Class::current();
        #[cfg(all(test, ruio_loom))]
        let maker = crate::Qos::Default.class();
        while remaining != 0 {
            let inner = Arc::clone(self);
            let mut builder = thread::Builder::new().name("ruio-blocking".to_owned());
            if let Some(bytes) = self.stack_size {
                builder = builder.stack_size(bytes);
            }
            if let Err(err) = builder.spawn(move || inner.work(maker)) {
                lock(&self.shared).threads -= remaining;
                panic!("cannot make a thread of the blocking pool: {err}");
            }
            remaining -= 1;
            if remaining != 0 {
                // Workers may have drained short jobs while the OS was
                // starting this thread. Give back slots no job needs.
                let mut shared = lock(&self.shared);
                let needed = remaining.min(shared.queue.len());
                shared.threads -= remaining - needed;
                remaining = needed;
            }
        }
    }

    /// A worker's life: jobs, one after another, each in the class of the
    /// thread that submitted it, until it has waited for one in vain for the
    /// keep-alive, or the pool is dropped and the queue empty. `maker` is the
    /// class of the thread that made the worker.
    fn work(&self, maker: Class) {
        // A thread may start in its maker's class, as on Linux, where ruio
        // takes one it has put in none for one of the default class: a
        // worker made by a thread of another class puts itself in that one,
        // so that it is in the class its jobs take it to be in.
        if !cfg!(all(test, ruio_loom)) {
            let own = Class::current();
            if own != maker {
                let _ = own.enter();
            }
        }
        while let Some(entry) = self.next_job() {
            match entry {
                Entry::One(job) => job.run(),
                Entry::Batch(batch) => batch.drain(),
            }
        }
    }

    /// Waits for a job or a share in a batch. Returns `None` once the
    /// worker is to go, counted out of the pool's threads.
    fn next_job(&self) -> Option<Entry> {
        let mut shared = lock(&self.shared);
        loop {
            if let Some(entry) = shared.queue.front() {
                return Some(entry);
            }
            if shared.closed {
                shared.threads -= 1;
                return None;
            }
            if !self.spin.is_zero() && shared.try_spin() {
                self.spin_ready.store(false, Ordering::Relaxed);
                drop(shared);
                self.spin_for_job();
                shared = lock(&self.shared);
                if shared.finish_spin() {
                    continue;
                }
            }
            shared.idle += 1;
            let timed_out;
            (shared, timed_out) = self.wait_for_job(shared);
            if shared.notified > 0 {
                // Woken for a job, which the next turn of the loop takes;
                // the job counted this thread out of the idle ones.
                shared.notified -= 1;
                continue;
            }
            shared.idle -= 1;
            if timed_out && shared.queue.is_empty() {
                shared.threads -= 1;
                return None;
            }
        }
    }

    #[inline]
    fn wait_for_job<'a>(
        &'a self,
        shared: MutexGuard<'a, Shared>,
    ) -> (MutexGuard<'a, Shared>, bool) {
        #[cfg(all(test, ruio_loom))]
        if loom_tests::first_wait_expires() {
            // A timed-out waiter is off the condvar but still counted until
            // it can reacquire the queue mutex.
            drop(shared);
            thread::yield_now();
            return (lock(&self.shared), true);
        }

        let (shared, timeout) = self
            .condvar
            .wait_timeout(shared, self.keep_alive)
            .unwrap_or_else(PoisonError::into_inner);
        (shared, timeout.timed_out())
    }

    /// Spins until a push or close is seen, or the budget is spent.
    #[cfg(not(all(test, ruio_loom)))]
    #[cold]
    fn spin_for_job(&self) {
        let start = Instant::now();
        loop {
            for _ in 0..64 {
                if self.spin_ready.load(Ordering::Relaxed) {
                    return;
                }
                std::hint::spin_loop();
            }
            if start.elapsed() >= self.spin {
                return;
            }
        }
    }

    #[cfg(all(test, ruio_loom))]
    fn spin_for_job(&self) {
        // One final probe before the worker has to take the mutex again.
        if !self.spin_ready.load(Ordering::Relaxed) {
            thread::yield_now();
        }
    }
}

impl Pool {
    /// A pool with the default configuration; see [`Builder`].
    pub fn new() -> Self {
        Builder::new().build()
    }

    /// A builder for a pool with a different configuration.
    pub fn builder() -> Builder {
        Builder::new()
    }

    /// Runs `f` on a thread of the pool, as soon as one is free, and gives a
    /// handle that awaits its output: the closure's return value, or a
    /// [`JoinError`] if it panicked or the job was aborted before it ran.
    /// The handle can be awaited from any thread, inside a runtime or not,
    /// and dropping it leaves the job to run, its output dropped as it is
    /// made. The job runs in the quality-of-service class of the calling
    /// thread, or in the pool's if it was built with one (`Builder::qos`).
    pub fn spawn<F, R>(&self, f: F) -> BlockingHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let (job, handle) = prepare(f, self.inner.job_class());
        self.inner.push(job);
        handle
    }

    /// Submits independent closures, returning one handle per input in
    /// iterator order. As with [`spawn`](Self::spawn), jobs can run before
    /// their handles are polled. Workers take jobs from the ordinary queue
    /// one at a time, so any free worker can take the next one.
    ///
    /// A long iterator is submitted in bounded groups. Other submissions
    /// may interleave between groups. Producing a closure must not depend
    /// on another in the same group having started. As jobs are dequeued
    /// oldest first, smaller bursts leave less work ahead of other callers.
    ///
    /// # Panics
    ///
    /// If a needed worker cannot be started. If producing closures panics,
    /// groups already submitted are not cancelled; the unsubmitted tail is
    /// dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// # ruio_executor::Runtime::new()?.block_on(async {
    /// let pool = ruio_executor::blocking::Pool::new();
    /// let jobs = pool.spawn_batch((0..4).map(|n| move || n * n));
    /// for (n, job) in jobs.into_iter().enumerate() {
    ///     assert_eq!(job.await.unwrap(), n * n);
    /// }
    /// # });
    /// # Ok::<(), std::io::Error>(())
    /// ```
    pub fn spawn_batch<F, R>(&self, closures: impl IntoIterator<Item = F>) -> Vec<BlockingHandle<R>>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let mut closures = closures.into_iter();
        let mut handles = Vec::with_capacity(closures.size_hint().0.min(SUBMIT_CHUNK));
        let class = self.inner.job_class();
        loop {
            let jobs: Vec<_> = closures
                .by_ref()
                .take(SUBMIT_CHUNK)
                .map(|f| {
                    let (job, handle) = prepare(f, class);
                    handles.push(handle);
                    job
                })
                .collect();
            let count = jobs.len();
            if count != 0 {
                self.inner.push_batch(jobs);
            }
            if count < SUBMIT_CHUNK {
                return handles;
            }
        }
    }

    /// How many threads the pool has at the moment, busy or idle.
    pub fn threads(&self) -> usize {
        lock(&self.inner.shared).threads
    }
}

impl Default for Pool {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        {
            let mut shared = lock(&self.inner.shared);
            shared.closed = true;
            self.inner.spin_ready.store(true, Ordering::Relaxed);
        }
        self.inner.condvar.notify_all();
    }
}

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shared = lock(&self.inner.shared);
        f.debug_struct("Pool")
            .field("threads", &shared.threads)
            .field("queued", &shared.queue.len())
            .field("limit", &self.inner.limit)
            .finish_non_exhaustive()
    }
}

/// A job: its closure, until a worker takes it; its output, once the worker
/// is done; and the waker of the task awaiting it.
struct Job<F, R> {
    /// Accessed only by the worker that took the job from the queue.
    closure: UnsafeCell<Option<F>>,
    completion: Completion<R>,
}

/// The part of the allocation the handle needs, independent of the closure.
struct Completion<R> {
    /// The [`CANCELLED`], [`COMPLETE`] and [`RX_TASK`] bits.
    state: AtomicUsize,
    /// Written by the worker before `COMPLETE`; then the handle's.
    output: UnsafeCell<Option<Result<R, JoinError>>>,
    /// The handle's slot unless the worker set `COMPLETE` and found
    /// `RX_TASK`. In that case the worker may still be borrowing the waker
    /// even after another thread sees `COMPLETE`.
    waker: UnsafeCell<Option<Waker>>,
}

impl<R> Completion<R> {
    /// Withdraws a registration that dropping the handle found pending.
    fn retract_waker(&self) {
        // Relaxed: the order of the two RMWs decides who owns the slot.
        // Completion may have won since Drop's load; the worker that found
        // RX_TASK then has the right to read the waker.
        if self.state.fetch_and(!RX_TASK, Ordering::Relaxed) & COMPLETE == 0 {
            // SAFETY: only the handle sets RX_TASK, and the worker cannot
            // find it now. Release the waker outside the slot borrow.
            let waker = self.waker.with_mut(|p| unsafe { (*p).take() });
            drop(waker);
        }
    }
}

// SAFETY: the queue hands the closure to one worker. The completion state
// hands off the output and ensures that borrows of the waker overlap only
// when both sides are reading it. Neither F nor R is shared by reference.
unsafe impl<F: Send, R: Send> Sync for Job<F, R> {}

/// The runnable reference and the handle own the allocation even if the
/// producer unwinds before submitting it. The job is to run in `class`.
fn prepare<F, R>(f: F, class: Class) -> (Runnable, BlockingHandle<R>)
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let job = Arc::new(Job {
        closure: UnsafeCell::new(Some(f)),
        completion: Completion {
            state: AtomicUsize::new(0),
            output: UnsafeCell::new(None),
            waker: UnsafeCell::new(None),
        },
    });
    let runnable = Runnable {
        job: job.clone(),
        class,
        hold: Hold::for_job(),
    };
    (runnable, BlockingHandle { job })
}

impl<F: FnOnce() -> R + Send, R: Send> Run for Job<F, R> {
    /// Runs the closure, unless the job was cancelled first, and completes
    /// the job with what it returned, or the error, waking the handle's task
    /// if it waits.
    fn run(self: Arc<Self>) {
        // This load decides cancellation; an abort after it is too late.
        // Relaxed: abort publishes only a bit, not the closure.
        let state = self.completion.state.load(Ordering::Relaxed);
        // SAFETY: only one worker can remove the job from the queue.
        let closure = self.closure.with_mut(|p| unsafe { (*p).take() });
        let closure = closure.expect("a job runs once");
        let result = if state & CANCELLED != 0 {
            // Dropped before anything is published: dropping a closure can
            // run any code.
            drop(closure);
            Err(JoinError::cancelled())
        } else {
            panic::catch_unwind(AssertUnwindSafe(closure)).map_err(JoinError::panicked)
        };
        self.completion.output.with_mut(|p| {
            // SAFETY: until `COMPLETE` the output is the worker's alone.
            unsafe { *p = Some(result) };
        });
        // Release: the handle that sees `COMPLETE` sees the output. Acquire:
        // the waker read is the one registered.
        let state = self.completion.state.fetch_or(COMPLETE, Ordering::AcqRel);
        if state & RX_TASK != 0 {
            self.completion.waker.with(|p| {
                // SAFETY: with `COMPLETE` set the handle no longer writes
                // the waker, and `RX_TASK` says it wrote one.
                if let Some(waker) = unsafe { &*p } {
                    waker.wake_by_ref();
                }
            });
        }
    }
}

/// What a handle reaches of its job, whatever the closure.
trait Reach<R>: Send + Sync {
    fn completion(&self) -> &Completion<R>;
}

impl<F: Send, R: Send> Reach<R> for Job<F, R> {
    fn completion(&self) -> &Completion<R> {
        &self.completion
    }
}

/// Awaits the output of a blocking job; made by [`Pool::spawn`] and
/// [`spawn_blocking`]. `Send` and `Sync`, so it can be awaited from any
/// thread, and from the task that spawned the job or another.
///
/// The output is the closure's, or a [`JoinError`]: a panic's, with its
/// payload, if the closure panicked, or a cancelled one if the job was
/// aborted before a thread took it. Dropping the handle leaves the job to
/// run; its output is then dropped as it is made.
#[must_use = "futures do nothing unless polled"]
pub struct BlockingHandle<R> {
    job: Arc<dyn Reach<R>>,
}

impl<R> BlockingHandle<R> {
    /// Cancels the job if no thread has taken it yet, in which case awaiting
    /// the handle returns a cancelled [`JoinError`]. A job that has started
    /// runs to its end, as a thread in a blocking call cannot be stopped.
    pub fn abort(&self) {
        // Relaxed: the bit carries no other data.
        self.job
            .completion()
            .state
            .fetch_or(CANCELLED, Ordering::Relaxed);
    }

    /// Whether the job is over: run, or cancelled before it ran.
    pub fn is_finished(&self) -> bool {
        // Acquire: as in `poll`.
        self.job.completion().state.load(Ordering::Acquire) & COMPLETE != 0
    }
}

impl<R> Future for BlockingHandle<R> {
    type Output = Result<R, JoinError>;

    /// # Panics
    ///
    /// If polled again after it completed.
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let proceed = ready!(coop::poll_proceed(cx));
        let completion = self.job.completion();
        let state = &completion.state;
        // Acquire: the output written before `COMPLETE` is seen, and the
        // waker this registered before is the one in the cell.
        let mut current = state.load(Ordering::Acquire);
        if current & COMPLETE == 0 && current & RX_TASK != 0 {
            let registered = completion.waker.with(|p| {
                // SAFETY: the handle alone writes the waker, so reading it
                // races only with the worker's reading.
                unsafe { &*p }
                    .as_ref()
                    .is_some_and(|w| w.will_wake(cx.waker()))
            });
            if registered {
                return Poll::Pending;
            }
            // Acquire, as above. Once `RX_TASK` is clear before the job
            // completes, the worker leaves the waker alone.
            current = state.fetch_and(!RX_TASK, Ordering::AcqRel);
        }
        if current & COMPLETE == 0 {
            let old = completion.waker.with_mut(|p| {
                // SAFETY: `RX_TASK` is clear and the job has not completed,
                // so the worker does not read the waker until registration.
                unsafe { (*p).replace(cx.waker().clone()) }
            });
            // Release: a worker that finds `RX_TASK` reads the new waker.
            // Acquire: as above.
            current = state.fetch_or(RX_TASK, Ordering::AcqRel);
            // Dropped once the state is settled: dropping a waker can run
            // any code.
            drop(old);
            if current & COMPLETE == 0 {
                return Poll::Pending;
            }
        }
        proceed.made_progress();
        // SAFETY: `COMPLETE` is set, after which only the handle touches the
        // output.
        let output = completion.output.with_mut(|p| unsafe { (*p).take() });
        Poll::Ready(output.expect("`BlockingHandle` polled after it completed"))
    }
}

impl<R> Drop for BlockingHandle<R> {
    fn drop(&mut self) {
        let completion = self.job.completion();
        // Only the handle registers a waker. If none is registered, or
        // completion already decided the wake, there is nothing to undo.
        if completion.state.load(Ordering::Relaxed) & (RX_TASK | COMPLETE) == RX_TASK {
            completion.retract_waker();
        }
    }
}

impl<R> fmt::Debug for BlockingHandle<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockingHandle")
            .field("finished", &self.is_finished())
            .finish_non_exhaustive()
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;

#[cfg(all(test, not(ruio_loom)))]
mod tests {
    use super::*;

    #[test]
    fn completion_keeps_the_waker_if_it_beats_retraction() {
        let done = Completion::<()> {
            state: AtomicUsize::new(RX_TASK),
            waker: UnsafeCell::new(Some(Waker::noop().clone())),
            output: UnsafeCell::new(Some(Ok(()))),
        };
        // Completion falls between Drop's pending check and its retraction.
        let worker = done.state.fetch_or(COMPLETE, Ordering::AcqRel);
        done.retract_waker();
        assert_ne!(worker & RX_TASK, 0);
        // SAFETY: nothing else reaches the completion.
        let kept = done.waker.with(|waker| unsafe { (*waker).is_some() });
        assert!(kept, "the worker can still wake");
    }

    #[test]
    fn a_panicking_batch_drops_its_tail_but_runs_the_submitted_prefix() {
        use std::sync::mpsc;

        let pool = Pool::builder().threads(1).build();
        let (sent, received) = mpsc::channel();
        let result = panic::catch_unwind(AssertUnwindSafe(|| {
            pool.spawn_batch((0..).map(|n| {
                assert!(n <= SUBMIT_CHUNK, "end of input");
                let sent = sent.clone();
                move || sent.send(n).unwrap()
            }))
        }));
        assert!(result.is_err());
        drop(sent);
        // A single worker takes the published chunk in order. The sender
        // in the unsubmitted tail must be dropped too, not leaked.
        let patience = Duration::from_secs(20);
        for n in 0..SUBMIT_CHUNK {
            assert_eq!(received.recv_timeout(patience), Ok(n));
        }
        assert_eq!(
            received.recv_timeout(patience),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
    }

    #[test]
    fn a_blocked_job_holds_up_neither_its_batch_nor_the_next() {
        use std::sync::mpsc;

        let pool = Pool::builder().threads(2).build();
        let (release, gate) = mpsc::channel();
        let mut gate = Some(gate);
        let (sent, received) = mpsc::channel();
        let count = 2 * SUBMIT_CHUNK + 1;
        let jobs = pool.spawn_batch((0..count).map(|i| {
            let gate = gate.take();
            let sent = sent.clone();
            move || match gate {
                Some(gate) => gate.recv().unwrap(),
                None => sent.send(i).unwrap(),
            }
        }));
        drop(pool);

        // One worker owns job zero. The other must be able to take
        // everything else in order, including the unbatched tail.
        for i in 1..count {
            assert_eq!(received.recv_timeout(Duration::from_secs(20)), Ok(i));
        }
        assert!(!jobs[0].is_finished());
        release.send(()).unwrap();
    }

    /// A worker has made its last empty probe but not reacquired the lock.
    fn pool_with_spinner() -> Pool {
        let pool = Pool::builder()
            .threads(2)
            .spin(Duration::from_micros(100))
            .build();
        {
            let mut shared = lock(&pool.inner.shared);
            shared.threads = 1;
            assert!(shared.try_spin());
            assert!(!shared.try_spin(), "another worker would spin too");
        }
        pool
    }

    #[test]
    fn a_batch_counts_on_the_spinner_for_only_one_job() {
        let pool = pool_with_spinner();
        let inner = Arc::clone(&pool.inner);
        {
            let mut shared = lock(&inner.shared);
            shared.threads += 1;
            shared.idle += 1;
        }
        let jobs = pool.spawn_batch(std::iter::repeat_n(|| (), 2));
        {
            let mut shared = lock(&inner.shared);
            assert!(inner.spin_ready.load(Ordering::Relaxed));
            assert_eq!((shared.idle, shared.notified), (0, 1));
            assert!(
                shared.finish_spin(),
                "the spinner would park with jobs queued"
            );
        }
        drop(pool);
        inner.work(Class::current());
        assert!(jobs.iter().all(BlockingHandle::is_finished));
    }

    #[test]
    fn the_spinner_does_not_park_over_a_close() {
        let pool = pool_with_spinner();
        let inner = Arc::clone(&pool.inner);
        drop(pool);
        assert!(lock(&inner.shared).finish_spin());
    }
}
