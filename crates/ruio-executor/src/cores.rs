//! Running a runtime on each of several cores: thread per core.

use std::cell::RefCell;
use std::future::Future;
#[cfg(not(ruio_single_threaded))]
use std::future::poll_fn;
use std::io;
#[cfg(not(ruio_single_threaded))]
use std::mem;
#[cfg(not(ruio_single_threaded))]
use std::panic;
use std::sync::Arc;
#[cfg(not(ruio_single_threaded))]
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
#[cfg(not(ruio_single_threaded))]
use std::task::{Poll, Waker};
#[cfg(not(ruio_single_threaded))]
use std::thread;

use crate::handle::Handle;
use crate::runtime::Builder;
use crate::task::RemoteJoinHandle;

use affinity::allowed_cpus;

/// A core of a [`Cores`] run: its runtime index and selected CPU number.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Core {
    index: usize,
    cpu: usize,
}

impl Core {
    /// The core's index, from 0: what [`spawn_on`] takes.
    pub fn index(self) -> usize {
        self.index
    }

    /// The selected CPU number. On Linux and Windows the thread is pinned
    /// to that CPU. Elsewhere this is a logical label, not a measurement
    /// of the CPU currently executing the thread.
    pub fn cpu(self) -> usize {
        self.cpu
    }
}

/// The cores of a run, as each of them sees the others.
struct Registry {
    cores: Vec<(Core, Handle)>,
}

thread_local! {
    /// The thread's core and its run's registry, inside [`Cores::run`].
    static CURRENT: RefCell<Option<(Core, Arc<Registry>)>> = const { RefCell::new(None) };
}

/// The core the thread is, inside [`Cores::run`].
pub fn core() -> Option<Core> {
    CURRENT.with(|current| current.borrow().as_ref().map(|(core, _)| *core))
}

/// How many cores the thread's run has: 1 outside [`Cores::run`], as a
/// runtime on its own is one core.
pub fn core_count() -> usize {
    CURRENT.with(|current| {
        current
            .borrow()
            .as_ref()
            .map_or(1, |(_, registry)| registry.cores.len())
    })
}

/// Spawns `future` onto core `index` of the thread's run: the core makes it
/// a task at its next turn; see [`Handle::spawn`].
///
/// # Panics
///
/// Outside [`Cores::run`], or if the run has no core `index`.
pub fn spawn_on<F>(index: usize, future: F) -> RemoteJoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    handle_of(index).spawn(future)
}

/// The handle of core `index` of the thread's run: to spawn onto it, with a
/// future made there if need be ([`Handle::spawn_with`]), and, with
/// io_uring, to send it direct descriptors (`Handle::ring`).
///
/// # Panics
///
/// Outside [`Cores::run`], or if the run has no core `index`.
pub fn handle_of(index: usize) -> Handle {
    CURRENT.with(|current| {
        let current = current.borrow();
        let (_, registry) = current
            .as_ref()
            .expect("only a core of a `Cores` run can reach the others");
        let (_, handle) = registry
            .cores
            .get(index)
            .unwrap_or_else(|| panic!("the run has no core {index}"));
        handle.clone()
    })
}

/// A set of CPUs to run on, a runtime on each: thread per core.
///
/// On Linux and on Windows each core's thread is pinned to its CPU. On
/// Windows a CPU's number is 64 times the number of its processor group
/// plus its number within the group, which on a machine of 64 processors
/// or fewer is the number Windows gives it. Elsewhere the selectable numbers
/// are `0..available_parallelism`, and the OS chooses where each thread
/// runs. On macOS a run can opt in to cache-locality hints; these do not
/// pin a thread to a particular processor.
///
/// ```
/// # fn main() -> std::io::Result<()> {
/// use ruio_executor::{Cores, spawn_on};
///
/// let cores = Cores::all()?;
/// let count = cores.count();
/// // Each core spawns a task onto the next, which says where it ran.
/// let ran_on = cores.run(|core| async move {
///     let next = (core.index() + 1) % count;
///     let task = spawn_on(next, async { ruio_executor::core().unwrap().index() });
///     task.await.unwrap()
/// })?;
/// assert_eq!(ran_on, (0..count).map(|index| (index + 1) % count).collect::<Vec<_>>());
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Cores {
    cpus: Vec<usize>,
    builder: Builder,
    #[cfg(target_os = "macos")]
    affinity_hints: bool,
}

impl Cores {
    /// All selectable CPU numbers, in order, whichever thread asks:
    /// on Linux those its main thread may run on, which `taskset(1)` or a
    /// cgroup's cpuset limits; on Windows those of the process's affinity
    /// mask, or, on a machine with several processor groups, where a
    /// thread may be given to any of them, every processor of every group.
    /// Elsewhere the numbers are logical slots, starting at zero.
    ///
    /// # Errors
    ///
    /// What the system reports when querying affinity or available parallelism.
    pub fn all() -> io::Result<Self> {
        Ok(Self::cpus(allowed_cpus()?))
    }

    /// The first `count` CPUs the process may run on.
    ///
    /// # Errors
    ///
    /// What the system reports, as for [`Cores::all`], and `InvalidInput`
    /// if `count` is zero or the process may run on fewer CPUs.
    pub fn first(count: usize) -> io::Result<Self> {
        let cpus = allowed_cpus()?;
        if count == 0 || count > cpus.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{count} cores asked for, of the {} CPUs the process may run on",
                    cpus.len()
                ),
            ));
        }
        Ok(Self::cpus(cpus.into_iter().take(count)))
    }

    /// These CPU numbers, in this order: core `i` is assigned the `i`th.
    /// A repeated number creates another runtime thread with the same selection.
    ///
    /// # Panics
    ///
    /// If there are none.
    pub fn cpus(cpus: impl IntoIterator<Item = usize>) -> Self {
        let cpus: Vec<usize> = cpus.into_iter().collect();
        assert!(!cpus.is_empty(), "a run needs at least one core");
        Self {
            cpus,
            builder: Builder::new(),
            #[cfg(target_os = "macos")]
            affinity_hints: false,
        }
    }

    /// Requests a Mach cache-affinity hint on each macOS worker, before
    /// building its runtime. Off by default: changing Mach thread policy
    /// can clear the worker's requested quality-of-service (QoS) class,
    /// which [`Builder::qos`] sets again after the hint.
    ///
    /// Equal CPU selections request the same affinity tag, including across
    /// runs in the process. Different tags do not guarantee separate caches,
    /// CPUs, or performance and efficiency cores. If affinity sets are
    /// disabled or unsupported (as on current Apple Silicon), the run
    /// proceeds under ordinary OS scheduling.
    #[cfg(target_os = "macos")]
    pub fn affinity_hints(mut self, enabled: bool) -> Self {
        self.affinity_hints = enabled;
        self
    }

    /// Builds each core's runtime as `builder` says.
    pub fn builder(mut self, builder: Builder) -> Self {
        self.builder = builder;
        self
    }

    /// How many cores there are.
    pub fn count(&self) -> usize {
        self.cpus.len()
    }

    /// The CPUs, in core order.
    pub fn cpu_list(&self) -> &[usize] {
        &self.cpus
    }

    /// Set placement before allocating the worker's runtime and its engine.
    fn build_on(&self, core: Core) -> io::Result<crate::Runtime> {
        let cpu = core.cpu;
        #[cfg(any(target_os = "linux", target_os = "android", windows))]
        affinity::pin(cpu)?;
        #[cfg(not(any(target_os = "linux", target_os = "android", windows)))]
        affinity::validate(cpu)?;
        #[cfg(target_os = "macos")]
        if self.affinity_hints {
            mach_affinity::hint(cpu)?;
        }
        self.builder.build_with_core(Some(core))
    }

    /// Runs `main` on each core, and returns their outputs in core order
    /// once every one has finished.
    ///
    /// Each core is a thread of its own, placed as described by [`Cores`].
    /// Its runtime runs `main(core)` as [`Runtime::block_on`] does:
    /// its tasks run on it. Every core's runtime is built, and every core can
    /// reach every other with [`spawn_on`], before any `main` starts, and
    /// each keeps running what others spawn onto it until every `main` has
    /// returned; then the runtimes end, with their tasks.
    ///
    /// # Errors
    ///
    /// If a selection is invalid, a thread cannot be spawned, its placement
    /// setup fails, or a runtime cannot be built, no `main` runs.
    ///
    /// # Panics
    ///
    /// If a core's `main` panics: the panic carries on once every core's
    /// thread has ended, which one waiting for the core that panicked may
    /// never do.
    ///
    /// [`Runtime::block_on`]: crate::Runtime::block_on
    #[cfg(not(ruio_single_threaded))]
    pub fn run<F, Fut>(&self, main: F) -> io::Result<Vec<Fut::Output>>
    where
        F: Fn(Core) -> Fut + Sync,
        Fut: Future,
        Fut::Output: Send,
    {
        let start = Start::new(self.cpus.len());
        let finish = Finish::new(self.cpus.len());
        let ends = thread::scope(|scope| {
            let mut threads = Vec::with_capacity(self.cpus.len());
            for (index, &cpu) in self.cpus.iter().enumerate() {
                let core = Core { index, cpu };
                let (start, finish, main) = (&start, &finish, &main);
                let spawned = thread::Builder::new()
                    .name(format!("ruio-core-{index}"))
                    .spawn_scoped(scope, move || run_core(core, self, start, finish, main));
                match spawned {
                    Ok(thread) => threads.push(thread),
                    Err(err) => {
                        // The cores spawned so far wait for this one.
                        start.fail(err);
                        break;
                    }
                }
            }
            threads
                .into_iter()
                .map(|thread| thread.join())
                .collect::<Vec<_>>()
        });
        let mut outputs = Vec::with_capacity(ends.len());
        for end in ends {
            match end {
                Ok(output) => outputs.push(output),
                // Only now that every core's thread has ended.
                Err(payload) => panic::resume_unwind(payload),
            }
        }
        match start.take_error() {
            Some(err) => Err(err),
            None => Ok(outputs
                .into_iter()
                .map(|output| output.expect("every core ran"))
                .collect()),
        }
    }

    /// Runs `main` on the single logical core available on single-threaded
    /// WebAssembly, returning an error if more than one core was requested.
    ///
    /// # Errors
    ///
    /// If more than one core was requested or the runtime cannot be built.
    #[cfg(ruio_single_threaded)]
    pub fn run<F, Fut>(&self, main: F) -> io::Result<Vec<Fut::Output>>
    where
        F: Fn(Core) -> Fut + Sync,
        Fut: Future,
        Fut::Output: Send,
    {
        if self.cpus.len() > 1 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "single-threaded WebAssembly supports at most one core",
            ));
        }
        let core = Core {
            index: 0,
            cpu: self.cpus[0],
        };
        let _clear = Clear;
        let runtime = self.build_on(core)?;
        let registry = Arc::new(Registry {
            cores: vec![(core, runtime.handle())],
        });
        CURRENT.with(|current| *current.borrow_mut() = Some((core, registry)));
        Ok(vec![runtime.block_on(main(core))])
    }
}

/// The cores' meeting point before any `main` starts: each puts its handle
/// in, or the first error that keeps it from starting.
#[cfg(not(ruio_single_threaded))]
struct Start {
    state: Mutex<StartState>,
    ready: Condvar,
}

#[cfg(not(ruio_single_threaded))]
struct StartState {
    handles: Vec<Option<(Core, Handle)>>,
    registered: usize,
    registry: Option<Arc<Registry>>,
    error: Option<io::Error>,
}

#[cfg(not(ruio_single_threaded))]
impl Start {
    fn new(cores: usize) -> Self {
        Self {
            state: Mutex::new(StartState {
                handles: (0..cores).map(|_| None).collect(),
                registered: 0,
                registry: None,
                error: None,
            }),
            ready: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, StartState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records that a core cannot start, and lets the others know.
    fn fail(&self, err: io::Error) {
        self.lock().error.get_or_insert(err);
        self.ready.notify_all();
    }

    /// Puts a core's handle in, and waits for every core's: the run's
    /// registry, or `None` if a core cannot start.
    fn register(&self, core: Core, handle: Handle) -> Option<Arc<Registry>> {
        let mut state = self.lock();
        state.handles[core.index] = Some((core, handle));
        state.registered += 1;
        if state.registered == state.handles.len() {
            let cores = mem::take(&mut state.handles)
                .into_iter()
                .map(|entry| entry.expect("every core registered"))
                .collect();
            state.registry = Some(Arc::new(Registry { cores }));
            self.ready.notify_all();
        }
        loop {
            if state.error.is_some() {
                return None;
            }
            if let Some(registry) = &state.registry {
                return Some(Arc::clone(registry));
            }
            state = self
                .ready
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn take_error(&self) -> Option<io::Error> {
        self.lock().error.take()
    }
}

/// The cores' meeting point after their `main`s: each keeps running until
/// every one has returned, or panicked.
#[cfg(not(ruio_single_threaded))]
struct Finish {
    state: Mutex<FinishState>,
}

#[cfg(not(ruio_single_threaded))]
struct FinishState {
    /// How many cores' `main`s have yet to return.
    running: usize,
    /// The waker of each core waiting for them, at the core's index.
    waiting: Vec<Option<Waker>>,
}

#[cfg(not(ruio_single_threaded))]
impl Finish {
    fn new(cores: usize) -> Self {
        Self {
            state: Mutex::new(FinishState {
                running: cores,
                waiting: vec![None; cores],
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, FinishState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts a core's `main` as returned; the last wakes the others.
    fn arrive(&self) {
        let waiting = {
            let mut state = self.lock();
            state.running -= 1;
            if state.running == 0 {
                mem::take(&mut state.waiting)
            } else {
                Vec::new()
            }
        };
        for waker in waiting.into_iter().flatten() {
            waker.wake();
        }
    }

    /// Waits until every core's `main` has returned.
    async fn wait(&self, core: Core) {
        poll_fn(|cx| {
            let mut state = self.lock();
            if state.running == 0 {
                return Poll::Ready(());
            }
            // One waker a core, however often its loop polls this.
            let slot = &mut state.waiting[core.index];
            if !slot
                .as_ref()
                .is_some_and(|waker| waker.will_wake(cx.waker()))
            {
                *slot = Some(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;
    }
}

/// Counts its core as arrived when dropped, unless it has been: a `main`
/// that panics counts too, so that the others do not wait for it.
#[cfg(not(ruio_single_threaded))]
struct Arrival<'a> {
    finish: Option<&'a Finish>,
}

#[cfg(not(ruio_single_threaded))]
impl Arrival<'_> {
    fn arrive(&mut self) {
        if let Some(finish) = self.finish.take() {
            finish.arrive();
        }
    }
}

#[cfg(not(ruio_single_threaded))]
impl Drop for Arrival<'_> {
    fn drop(&mut self) {
        self.arrive();
    }
}

/// What a core's thread does: sets its placement, builds its runtime, meets the
/// others, runs `main`, and serves the others until they are done. `None`
/// if the run cannot start.
#[cfg(not(ruio_single_threaded))]
fn run_core<F, Fut>(
    core: Core,
    run: &Cores,
    start: &Start,
    finish: &Finish,
    main: &F,
) -> Option<Fut::Output>
where
    F: Fn(Core) -> Fut,
    Fut: Future,
{
    // Dropped last, however the thread ends: the thread is still its core
    // while its runtime drops the tasks, whose destructors may reach others.
    let _clear = Clear;
    let runtime = match run.build_on(core) {
        Ok(runtime) => runtime,
        Err(err) => {
            start.fail(err);
            return None;
        }
    };
    let registry = start.register(core, runtime.handle())?;
    CURRENT.with(|current| *current.borrow_mut() = Some((core, registry)));
    let mut arrival = Arrival {
        finish: Some(finish),
    };
    Some(runtime.block_on(async {
        let output = main(core).await;
        arrival.arrive();
        finish.wait(core).await;
        output
    }))
}

/// Leaves the thread no core when dropped.
struct Clear;

impl Drop for Clear {
    fn drop(&mut self) {
        CURRENT.with(|current| current.borrow_mut().take());
    }
}

/// The CPUs the process may run on, and pinning a thread to one, through
/// Linux's affinity masks.
#[cfg(any(target_os = "linux", target_os = "android"))]
mod affinity {
    use std::io;
    use std::mem;
    use std::process;

    /// `CPU_SETSIZE`, as many CPUs as a set has bits for, which the libc
    /// crate gives as an int on Linux and as a size on Android.
    const CPU_SETSIZE: usize = 8 * mem::size_of::<libc::cpu_set_t>();

    /// The CPUs the process may run on, in order: those of its main thread,
    /// whose ID is the process's, since the thread asking may be a core's,
    /// which may run on its own CPU alone.
    pub(super) fn allowed_cpus() -> io::Result<Vec<usize>> {
        // Linux's process IDs are `pid_t`s.
        let main = process::id() as libc::pid_t;
        // SAFETY: all zeroes is an empty CPU set.
        let mut set: libc::cpu_set_t = unsafe { mem::zeroed() };
        // SAFETY: sched_getaffinity writes at most the set's size into it.
        let ret =
            unsafe { libc::sched_getaffinity(main, mem::size_of::<libc::cpu_set_t>(), &mut set) };
        if ret != 0 {
            return Err(io::Error::last_os_error());
        }
        let cpus = (0..CPU_SETSIZE)
            // SAFETY: the index is below the set's size.
            .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) })
            .collect();
        Ok(cpus)
    }

    /// Pins the calling thread to `cpu`.
    pub(super) fn pin(cpu: usize) -> io::Result<()> {
        if cpu >= CPU_SETSIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("no CPU {cpu}"),
            ));
        }
        // SAFETY: all zeroes is an empty CPU set.
        let mut set: libc::cpu_set_t = unsafe { mem::zeroed() };
        // SAFETY: the CPU is below the set's size.
        unsafe { libc::CPU_SET(cpu, &mut set) };
        // SAFETY: sched_setaffinity reads the one set it is given.
        let ret = unsafe { libc::sched_setaffinity(0, mem::size_of::<libc::cpu_set_t>(), &set) };
        if ret != 0 {
            let err = io::Error::last_os_error();
            return Err(io::Error::new(
                err.kind(),
                format!("pinning to CPU {cpu}: {err}"),
            ));
        }
        Ok(())
    }
}

/// The CPUs the process may run on, and pinning a thread to one, through
/// Windows' affinity masks and processor groups. A CPU's number is 64
/// times its group's plus its number within the group.
#[cfg(windows)]
mod affinity {
    use std::ffi::c_void;
    use std::io;
    use std::ptr;

    /// How many processors a group holds at most: as many as a mask has
    /// bits on a 64-bit system.
    const GROUP_SIZE: usize = 64;

    /// `GROUP_AFFINITY`: processors of one group.
    #[repr(C)]
    struct GroupAffinity {
        /// `Mask`: a bit for each of them.
        mask: usize,
        /// `Group`: the group's number.
        group: u16,
        reserved: [u16; 3],
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        /// A pseudo-handle of the calling process, which is not closed.
        safe fn GetCurrentProcess() -> *mut c_void;

        /// A pseudo-handle of the calling thread, which is not closed.
        safe fn GetCurrentThread() -> *mut c_void;

        /// How many processor groups the system has.
        safe fn GetActiveProcessorGroupCount() -> u16;

        /// How many processors `group` has, or none if there is no such
        /// group.
        safe fn GetActiveProcessorCount(group: u16) -> u32;

        /// Writes the processors `process` may run on, and those the system
        /// has, as masks of its group. False on failure.
        fn GetProcessAffinityMask(
            process: *mut c_void,
            process_mask: *mut usize,
            system_mask: *mut usize,
        ) -> i32;

        /// Confines `thread` to the processors of `affinity`, and writes
        /// those it had to `previous` if that is not null. False on
        /// failure, as when the process may run on none of them.
        fn SetThreadGroupAffinity(
            thread: *mut c_void,
            affinity: *const GroupAffinity,
            previous: *mut GroupAffinity,
        ) -> i32;
    }

    /// The CPUs the process may run on, in order: those of its affinity
    /// mask, which pinning a thread leaves as it is, or, on a system with
    /// several groups, every processor of every group, as a thread may be
    /// given to any group, whichever the process started in.
    pub(super) fn allowed_cpus() -> io::Result<Vec<usize>> {
        let groups = GetActiveProcessorGroupCount();
        if groups > 1 {
            let cpus = (0..groups)
                .flat_map(|group| {
                    let count = GetActiveProcessorCount(group) as usize;
                    (0..count).map(move |cpu| usize::from(group) * GROUP_SIZE + cpu)
                })
                .collect();
            return Ok(cpus);
        }
        let (mut process, mut system) = (0_usize, 0_usize);
        // SAFETY: the masks are written during the call, and the process's
        // pseudo-handle is always valid.
        let ok = unsafe { GetProcessAffinityMask(GetCurrentProcess(), &mut process, &mut system) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        let cpus = (0..usize::BITS as usize)
            .filter(|cpu| process & (1 << cpu) != 0)
            .collect();
        Ok(cpus)
    }

    /// Pins the calling thread to `cpu`.
    pub(super) fn pin(cpu: usize) -> io::Result<()> {
        let none = || io::Error::new(io::ErrorKind::InvalidInput, format!("no CPU {cpu}"));
        let group = u16::try_from(cpu / GROUP_SIZE).map_err(|_| none())?;
        // A mask has fewer bits than a group has numbers on a 32-bit system.
        let mask = 1_usize
            .checked_shl((cpu % GROUP_SIZE) as u32)
            .ok_or_else(none)?;
        let affinity = GroupAffinity {
            mask,
            group,
            reserved: [0; 3],
        };
        // SAFETY: the affinity is read during the call, the thread's
        // pseudo-handle is always valid, and what the thread had is not
        // asked for.
        let ok = unsafe { SetThreadGroupAffinity(GetCurrentThread(), &affinity, ptr::null_mut()) };
        if ok == 0 {
            let err = io::Error::last_os_error();
            return Err(io::Error::new(
                err.kind(),
                format!("pinning to CPU {cpu}: {err}"),
            ));
        }
        Ok(())
    }
}

/// Single-threaded WebAssembly exposes a single logical core (`0`).
#[cfg(ruio_single_threaded)]
mod affinity {
    use std::io;

    pub(super) fn allowed_cpus() -> io::Result<Vec<usize>> {
        Ok(vec![0])
    }

    pub(super) fn validate(cpu: usize) -> io::Result<()> {
        if cpu != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("no CPU {cpu}, of the 1 logical core available on single-threaded wasm"),
            ));
        }
        Ok(())
    }
}

/// Threaded WebAssembly exposes logical slots and falls back to `[0]` if the
/// host does not report `available_parallelism`.
#[cfg(ruio_wasm_threads)]
mod affinity {
    use std::io;
    use std::thread;

    pub(super) fn allowed_cpus() -> io::Result<Vec<usize>> {
        match thread::available_parallelism() {
            Ok(n) => Ok((0..n.get()).collect()),
            Err(err) if err.kind() == io::ErrorKind::Unsupported => Ok(vec![0]),
            Err(err) => Err(err),
        }
    }

    pub(super) fn validate(cpu: usize) -> io::Result<()> {
        match thread::available_parallelism() {
            Ok(n) => {
                let count = n.get();
                if cpu >= count {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("no CPU {cpu}, of the {count} the process can use"),
                    ));
                }
                Ok(())
            }
            Err(err) if err.kind() == io::ErrorKind::Unsupported => Ok(()),
            Err(err) => Err(err),
        }
    }
}

/// Select logical slots where the OS does not expose hard CPU pinning.
#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    windows,
    target_family = "wasm"
)))]
mod affinity {
    use std::io;
    use std::thread;

    /// CPUs numbered from 0, as many as the process can use.
    pub(super) fn allowed_cpus() -> io::Result<Vec<usize>> {
        Ok((0..thread::available_parallelism()?.get()).collect())
    }

    pub(super) fn validate(cpu: usize) -> io::Result<()> {
        let count = thread::available_parallelism()?.get();
        if cpu >= count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("no CPU {cpu}, of the {count} the process can use"),
            ));
        }
        Ok(())
    }
}

#[cfg(target_os = "macos")]
mod mach_affinity {
    use std::io;

    pub(super) fn hint(cpu: usize) -> io::Result<()> {
        // Tag zero clears affinity. Use the selection, not the runtime
        // index, so repeated selections join the same set.
        let tag = libc::integer_t::try_from(cpu)
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("no affinity tag for CPU {cpu}"),
                )
            })?;
        let mut policy = libc::thread_affinity_policy { affinity_tag: tag };
        // SAFETY: pthread_self has no preconditions.
        let pthread = unsafe { libc::pthread_self() };
        // SAFETY: this worker is live. Unlike mach_thread_self, the
        // pthread accessor acquires no send right that we must release.
        let thread = unsafe { libc::pthread_mach_thread_np(pthread) };
        // SAFETY: the thread port is borrowed for this call. The policy
        // has the flavor's layout; the count is in integers, not bytes.
        let status = unsafe {
            libc::thread_policy_set(
                thread,
                libc::THREAD_AFFINITY_POLICY as libc::thread_policy_flavor_t,
                (&raw mut policy).cast(),
                libc::THREAD_AFFINITY_POLICY_COUNT,
            )
        };
        match status {
            // XNU distinguishes disabled affinity sets from a scheduler
            // with no affinity sets. Neither invalidates the logical slot.
            libc::KERN_SUCCESS | libc::KERN_INVALID_POLICY | libc::KERN_NOT_SUPPORTED => Ok(()),
            // Mach return codes are not errno values.
            code => Err(io::Error::other(format!(
                "setting affinity tag {tag} for CPU {cpu}: Mach error {code}"
            ))),
        }
    }
}
