//! The runtime: a scheduler, its ring, and the loop of `block_on`.

use std::cell::Cell;
use std::fmt;
use std::future::Future;
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use crate::engine::{self, Build, Engine, NativeBuilder};
use crate::handle::Handle;
use crate::scheduler::Scheduler;
use crate::task::{JoinHandle, Main};
use crate::{context, coop};

/// Information about the runtime thread passed to [`Builder::on_thread_start`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThreadInfo {
    core: Option<crate::Core>,
    qos: Option<crate::Qos>,
}

impl ThreadInfo {
    /// The [`Cores`](crate::Cores) worker identity if this thread was started
    /// by `Cores::run`, or `None` for a standalone [`Builder::build`].
    pub fn core(self) -> Option<crate::Core> {
        self.core
    }

    /// The selected CPU number, if this thread was started by
    /// [`Cores::run`](crate::Cores::run).
    pub fn cpu(self) -> Option<usize> {
        self.core.map(crate::Core::cpu)
    }

    /// The quality-of-service class requested on [`Builder::qos`], if any.
    pub fn qos(self) -> Option<crate::Qos> {
        self.qos
    }
}

/// Configures and creates a [`Runtime`].
#[derive(Clone, Default)]
pub struct Builder {
    pub(crate) engine: NativeBuilder,
    spin: Duration,
    qos: Option<crate::Qos>,
    on_thread_start: Option<Arc<dyn Fn(ThreadInfo) + Send + Sync>>,
    start_paused: bool,
}

impl fmt::Debug for Builder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Builder")
            .field("engine", &self.engine)
            .field("spin", &self.spin)
            .field("qos", &self.qos)
            .field("on_thread_start", &self.on_thread_start.is_some())
            .field("start_paused", &self.start_paused)
            .finish()
    }
}

impl Builder {
    /// A builder with the default configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets how long dropping the runtime waits for the kernel to finish
    /// with the operations of its tasks, which the drop cancels, before it
    /// leaks what the kernel still holds and closes the engine. The default
    /// is one second. Through [`Cores::builder`](crate::Cores::builder) it
    /// bounds the shutdown of every core's runtime.
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.engine = Build::shutdown_timeout(self.engine, timeout);
        self
    }

    /// Has the runtime, when it runs out of work, poll the ring for up to
    /// `budget` before it parks, as long as its waits are that short.
    ///
    /// A runtime with nothing to run parks its thread until a completion
    /// arrives, a timer is due or another thread wakes a task, and the
    /// kernel wakes the thread, which takes a few microseconds, and longer on
    /// a busy host. With a budget, a runtime whose last wait ended within it
    /// polls for the budget instead, with the thread awake, and parks only
    /// if nothing has come by then; a runtime whose waits are longer parks
    /// at once, so an idle one never polls. A thread that polls occupies its
    /// core, so this is for cores given to the runtime, as [`Cores`] pins
    /// them, and for work whose turns come within the budget: a single
    /// connection's round trip, say.
    ///
    /// On macOS, iOS and watchOS the budget is ignored. kqueue keeps its
    /// events in the kernel, so each look for work is a system call, and a
    /// server on one loopback connection, its client on another thread, made
    /// a fifth fewer round trips with a budget of 20 µs than without, at
    /// twice the CPU.
    ///
    /// Off unless set; `Duration::ZERO` turns it off.
    ///
    /// [`Cores`]: crate::Cores
    pub fn spin(mut self, budget: Duration) -> Self {
        self.spin = budget;
        self
    }

    /// Puts the thread that builds the runtime, the thread it runs on, in
    /// quality-of-service class `qos`, as it does each core's thread when
    /// [`Cores`](crate::Cores) builds with it, after any affinity hint,
    /// which could clear the class.
    ///
    /// On macOS, iOS and watchOS a class above
    /// [`Qos::Default`](crate::Qos::Default) keeps the thread on the
    /// faster cores under load and runs it sooner when it wakes, at a cost
    /// in energy that matters most on a phone or a watch. At
    /// [`Qos::Utility`](crate::Qos::Utility) and
    /// [`Qos::Background`](crate::Qos::Background) the runtime's timers fire
    /// as late as the system lets those classes' own, so that the thread
    /// wakes less often: a sleep of a millisecond takes some 4 ms at
    /// `Utility` and 30 ms at `Background`, where it takes 1.2 ms at the
    /// other classes. So does a runtime whose thread has one of those
    /// classes when it is built, however it came by it.
    ///
    /// On Windows a class above the default raises the thread's priority
    /// over the process's others and keeps Windows from throttling it. At
    /// `Utility` and `Background`, at EcoQoS, the runtime's timers come at
    /// the ticks of Windows' timer, as the thread's own waits do, some 16 ms
    /// apart, so that the thread wakes only when Windows wakes for other
    /// timers too: a sleep of a millisecond takes as long as a tick.
    ///
    /// On Linux a class above the default has the scheduler run the thread
    /// on a fast core, fast, and `Utility` and `Background` on an efficient
    /// one, slowly, where the kernel can clamp a thread's utilization, and
    /// those two lower the thread's priority for the disk. At them the
    /// runtime's timers fire as much as 4 ms and 30 ms late, by the thread's
    /// timer slack, so that it wakes less often. A setting the kernel lacks
    /// or refuses is left as it was, and fails nothing.
    ///
    /// The thread keeps its class unless set.
    pub fn qos(mut self, qos: crate::Qos) -> Self {
        self.qos = Some(qos);
        self.engine = engine::for_qos(self.engine, qos);
        self
    }

    /// Runs `hook` on the runtime thread as it starts, after CPU placement
    /// (when started by [`Cores`](crate::Cores)) and [`Builder::qos`] have
    /// been applied, and before the I/O engine is created.
    ///
    /// Use this for per-thread setup such as configuring a thread-local
    /// allocator domain, initializing tracing context, or recording worker
    /// placement before the engine allocates its rings and buffers.
    ///
    /// Calling this again replaces any previously installed hook.
    pub fn on_thread_start<F>(mut self, hook: F) -> Self
    where
        F: Fn(ThreadInfo) + Send + Sync + 'static,
    {
        self.on_thread_start = Some(Arc::new(hook));
        self
    }

    /// Builds the runtime with its clock paused, for a test whose waits are
    /// to take no time: timers then fire as the clock is moved on to them,
    /// by hand or as the runtime runs out of work, as
    /// [`time::pause`](crate::time::pause) describes, which pauses the
    /// clock of a runtime as it runs.
    ///
    /// The clock is the runtime's own. Through
    /// [`Cores::builder`](crate::Cores::builder) every core's runtime starts
    /// with its clock paused, and each clock then moves as its own
    /// runtime's timers take it, so the cores come to read different times.
    ///
    /// Off unless set.
    pub fn start_paused(mut self, start_paused: bool) -> Self {
        self.start_paused = start_paused;
        self
    }

    /// Creates the runtime, and its engine on the calling thread.
    ///
    /// # Errors
    ///
    /// If the engine cannot be created: with io_uring, as for
    /// `ruio_uring::Builder::build`; or if the thread cannot be put in the
    /// requested quality-of-service class.
    pub fn build(&self) -> io::Result<Runtime> {
        self.build_with_core(None)
    }

    /// Builds a runtime on the calling thread, reporting `core` to any
    /// installed [`Builder::on_thread_start`] hook.
    pub(crate) fn build_with_core(&self, core: Option<crate::Core>) -> io::Result<Runtime> {
        if let Some(qos) = self.qos {
            qos.apply()?;
        }
        if let Some(hook) = &self.on_thread_start {
            hook(ThreadInfo {
                core,
                qos: self.qos,
            });
        }
        let engine = Build::build(&self.engine)?;
        Ok(Runtime {
            idle_main: Cell::new(None),
            scheduler: Rc::new(Scheduler::new(engine, self.spin, self.start_paused)),
        })
    }
}

/// Runs futures on the thread that created it, with its I/O engine for
/// their I/O.
///
/// [`Runtime::block_on`] runs a future to completion, and runs the tasks
/// spawned meanwhile. Dropping the runtime drops the futures of the tasks
/// that have not finished, then closes its engine once the kernel is done
/// with their operations.
///
/// ```compile_fail
/// fn assert_send<T: Send>() {}
/// assert_send::<ruio_executor::Runtime>();
/// ```
pub struct Runtime {
    /// A main header that no waker or registration from its call can reach.
    idle_main: Cell<Option<Main>>,
    pub(crate) scheduler: Rc<Scheduler>,
}

impl Runtime {
    /// Creates a runtime with the default configuration; see [`Builder`].
    ///
    /// # Errors
    ///
    /// As for [`Builder::build`].
    pub fn new() -> io::Result<Self> {
        Builder::new().build()
    }

    /// A builder for a runtime with a different configuration.
    pub fn builder() -> Builder {
        Builder::new()
    }

    /// Runs `future` to completion on this thread, running spawned tasks and
    /// the engine meanwhile, and returns its output.
    ///
    /// # Panics
    ///
    /// If the thread is already inside `block_on`, or if `future` panics.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let _enter = context::enter(Rc::clone(&self.scheduler));
        // Portable operations first polled here queue on the runtime's ring,
        // and find it again with one comparison while they stay.
        let _current = Engine::enter(self.scheduler.engine());
        // Wakers of the future name it as a task's name the task, so that
        // waking it on this thread takes no atomic operation.
        let main = self
            .idle_main
            .take()
            .unwrap_or_else(|| Main::new(&self.scheduler));
        let output = self.run_main(&main, future);
        self.idle_main.set(main.into_idle());
        output
    }

    /// Drops the pinned future, including any waker it kept, before the
    /// caller decides whether the header can be reused.
    fn run_main<F: Future>(&self, main: &Main, future: F) -> F::Output {
        let mut future = pin!(future);
        loop {
            if let Some(output) = self.scheduler.tick_with_main(main, || {
                match main.poll(|cx| coop::budgeted(|| future.as_mut().poll(cx))) {
                    Poll::Ready(output) => Some(output),
                    Poll::Pending => None,
                }
            }) {
                return output;
            }
        }
    }

    /// Spawns a task, which runs whenever this thread is inside
    /// [`Runtime::block_on`].
    #[cfg_attr(
        target_family = "wasm",
        doc = "\n\nOn WebAssembly, spawned tasks also run when driven by [`Runtime::turn`]."
    )]
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.scheduler.spawn(future)
    }

    /// Drives up to one batch of ready tasks, due timers, and nonblocking
    /// engine events without parking the thread.
    ///
    /// Returns whether additional tasks are already ready to run immediately
    /// (for example because the poll budget was reached or new tasks were
    /// woken during the turn) together with the next timing-wheel deadline
    /// window on the engine's monotonic clock, if any.
    ///
    /// This lets host-driven environments (such as a browser JS event loop)
    /// and manual-clock embedders drive a `Runtime` without blocking the
    /// thread.
    ///
    /// # Errors
    ///
    /// If the engine reports an error while submitting or polling events.
    ///
    /// # Panics
    ///
    /// If the thread is already inside [`Runtime::block_on`] or another
    /// [`Runtime::turn`].
    #[cfg(target_family = "wasm")]
    pub fn turn(&self) -> io::Result<(bool, Option<ruio_engine::Window>)> {
        let _enter = context::enter(Rc::clone(&self.scheduler));
        let _current = Engine::enter(self.scheduler.engine());
        self.scheduler.run_turn()
    }

    /// A handle that spawns tasks onto this runtime from any thread; see
    /// [`Handle`].
    pub fn handle(&self) -> Handle {
        Handle::new(Arc::clone(self.scheduler.shared()))
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        // Dropping futures runs their destructors, which may expect to be
        // inside the runtime, and drops the portable operations of its tasks,
        // which so find their ring at hand.
        let _enter = context::enter_if_idle(Rc::clone(&self.scheduler));
        let _current = Engine::enter(self.scheduler.engine());
        self.scheduler.shutdown();
    }
}

impl fmt::Debug for Runtime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime").finish_non_exhaustive()
    }
}
