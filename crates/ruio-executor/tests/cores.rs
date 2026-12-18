//! Runtimes on several cores.

use std::future::pending;
use std::io::ErrorKind;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruio_executor::sync::{mpsc, oneshot};
use ruio_executor::time::sleep;
use ruio_executor::{Core, Cores, core, spawn, spawn_on};
// What the tests that look at the CPUs use besides.
#[cfg(any(target_os = "linux", target_os = "android", windows))]
use ruio_executor::{JoinSet, Runtime, core_count};

/// A few cores, however many CPUs the machine has: on one with fewer, some
/// share a CPU.
fn few() -> Cores {
    let all = Cores::all().unwrap();
    Cores::cpus(all.cpu_list().iter().copied().cycle().take(4))
}

/// The CPU the calling thread is on, as [`Cores`] numbers CPUs. Linux and
/// Windows pin a core's thread to its CPU, so the tests that look are
/// theirs.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn current_cpu() -> usize {
    // SAFETY: sched_getcpu reads the thread's CPU and changes nothing.
    usize::try_from(unsafe { libc::sched_getcpu() }).unwrap()
}

#[cfg(windows)]
fn current_cpu() -> usize {
    /// `PROCESSOR_NUMBER`: a processor, by its group and its number there.
    #[repr(C)]
    struct ProcessorNumber {
        group: u16,
        number: u8,
        reserved: u8,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        /// Writes the processor the calling thread is running on.
        fn GetCurrentProcessorNumberEx(number: *mut ProcessorNumber);
    }

    let mut on = ProcessorNumber {
        group: 0,
        number: 0,
        reserved: 0,
    };
    // SAFETY: the processor is written during the call.
    unsafe { GetCurrentProcessorNumberEx(&mut on) };
    assert_eq!(on.reserved, 0);
    usize::from(on.group) * 64 + usize::from(on.number)
}

#[test]
fn cores_are_cpus_the_process_may_run_on() {
    let all = Cores::all().unwrap();
    assert!(all.count() >= 1);
    assert!(all.cpu_list().windows(2).all(|pair| pair[0] < pair[1]));
    let first = Cores::first(1).unwrap();
    assert_eq!(first.cpu_list(), &all.cpu_list()[..1]);
    for count in [0, all.count() + 1] {
        let err = Cores::first(count).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput, "{err}");
    }
    // Enumerating from a worker must still describe the process, not the worker.
    let seen = few()
        .run(|_| async { Cores::all().unwrap().cpu_list().to_vec() })
        .unwrap();
    assert!(seen.iter().all(|cpus| cpus == all.cpu_list()), "{seen:?}");
}

/// Compare with a direct request on an ordinary pthread on the same host.
/// A system may reject this flavor, disable it, or accept but ignore it.
/// Check the recorded tag, never the CPU on which the getter happens to run.
#[cfg(target_os = "macos")]
#[test]
fn macos_workers_request_the_selected_affinity_tag() -> std::io::Result<()> {
    fn tag(request: Option<libc::integer_t>) -> Option<libc::integer_t> {
        // SAFETY: pthread_self has no preconditions.
        let pthread = unsafe { libc::pthread_self() };
        // SAFETY: this pthread is live throughout both operations.
        let port = unsafe { libc::pthread_mach_thread_np(pthread) };
        let flavor = libc::THREAD_AFFINITY_POLICY as libc::thread_policy_flavor_t;
        let mut count = libc::THREAD_AFFINITY_POLICY_COUNT;
        let mut policy = libc::thread_affinity_policy { affinity_tag: 0 };
        if let Some(value) = request {
            policy.affinity_tag = value;
            // SAFETY: this is the flavor's one-integer policy on a live port.
            let result =
                unsafe { libc::thread_policy_set(port, flavor, (&raw mut policy).cast(), count) };
            assert!(
                matches!(
                    result,
                    libc::KERN_SUCCESS | libc::KERN_NOT_SUPPORTED | libc::KERN_INVALID_POLICY
                ),
                "Mach set: {result}"
            );
        }
        let mut default = 0;
        // Ask for the current tag, not the default. Discard the input value
        // so only the getter can supply the answer.
        policy.affinity_tag = -1;
        // SAFETY: policy and count provide the flavor's full output storage.
        let result = unsafe {
            libc::thread_policy_get(
                port,
                flavor,
                (&raw mut policy).cast(),
                &mut count,
                &mut default,
            )
        };
        match result {
            libc::KERN_NOT_SUPPORTED | libc::KERN_INVALID_POLICY => None,
            libc::KERN_SUCCESS => {
                assert_eq!(count, libc::THREAD_AFFINITY_POLICY_COUNT);
                Some(policy.affinity_tag)
            }
            code => panic!("Mach get: {code}"),
        }
    }

    let last = Cores::all()?.count() - 1;
    let cpus = [last, 0, last];
    let cores = Cores::cpus(cpus);
    let observed = |_: Core| async { tag(None) };
    let unhinted = std::thread::spawn(|| tag(None)).join().unwrap();
    assert_eq!(cores.clone().run(observed)?, [unhinted; 3]);
    let expected = cpus.map(|cpu| {
        std::thread::spawn(move || tag(Some(i32::try_from(cpu + 1).unwrap())))
            .join()
            .unwrap()
    });
    assert_eq!(cores.affinity_hints(true).run(observed)?, expected);
    Ok(())
}

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
#[test]
fn runtime_threads_run_at_the_requested_qos() -> std::io::Result<()> {
    use ruio_executor::{Builder, Qos};

    fn class() -> u32 {
        let mut class = libc::qos_class_t::QOS_CLASS_UNSPECIFIED;
        let mut priority = 0;
        // SAFETY: pthread_self has no preconditions.
        let thread = unsafe { libc::pthread_self() };
        // SAFETY: the thread is the caller, live, and both outputs are writable.
        let result = unsafe { libc::pthread_get_qos_class_np(thread, &mut class, &mut priority) };
        assert_eq!(result, 0);
        class as u32
    }

    // A thread starts at the default class, whatever its creator's.
    let builder = Builder::new().qos(Qos::Utility);
    let own = std::thread::spawn(move || builder.build().map(|_runtime| class()))
        .join()
        .unwrap()?;
    assert_eq!(own, libc::qos_class_t::QOS_CLASS_UTILITY as u32);
    let cores = few().builder(Builder::new().qos(Qos::UserInitiated));
    // A Mach affinity hint, which can clear the class, comes first.
    #[cfg(target_os = "macos")]
    let cores = cores.affinity_hints(true);
    let classes = cores.run(|_| async { class() })?;
    let expected = libc::qos_class_t::QOS_CLASS_USER_INITIATED as u32;
    assert!(
        classes.iter().all(|&class| class == expected),
        "{classes:?}"
    );
    Ok(())
}

/// The calling thread's priority among the others of its process.
#[cfg(windows)]
fn thread_priority() -> i32 {
    use std::ffi::c_void;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        /// A pseudo-handle of the calling thread, which is not closed.
        safe fn GetCurrentThread() -> *mut c_void;

        /// `thread`'s priority among the others of its process.
        safe fn GetThreadPriority(thread: *mut c_void) -> i32;
    }

    GetThreadPriority(GetCurrentThread())
}

#[cfg(windows)]
#[test]
fn runtime_threads_run_at_the_priority_of_the_requested_qos() -> std::io::Result<()> {
    use ruio_executor::{Builder, Qos};

    // Highest, above normal and normal; background mode lowers the
    // priority, and leaving it puts the one from before back.
    let priorities = std::thread::spawn(|| {
        [Qos::UserInteractive, Qos::Background, Qos::Default].map(|qos| {
            Builder::new()
                .qos(qos)
                .build()
                .map(|_runtime| thread_priority())
        })
    })
    .join()
    .unwrap();
    let [interactive, background, default] = priorities;
    assert_eq!(interactive?, 2);
    assert!(background? < 0);
    assert_eq!(default?, 0);
    let cores = few().builder(Builder::new().qos(Qos::UserInitiated));
    let priorities = cores.run(|_| async { thread_priority() })?;
    assert!(
        priorities.iter().all(|&priority| priority == 1),
        "{priorities:?}"
    );
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn runtime_threads_take_the_settings_of_the_requested_qos() -> std::io::Result<()> {
    use ruio_executor::{Builder, Qos};

    /// `struct sched_attr` with the utilization clamps of Linux 5.3.
    #[repr(C)]
    #[derive(Default)]
    struct SchedAttr {
        size: u32,
        policy: u32,
        flags: u64,
        nice: i32,
        priority: u32,
        runtime: u64,
        deadline: u64,
        period: u64,
        util_min: u32,
        util_max: u32,
    }

    /// The calling thread's timer slack, its I/O priority, and its
    /// utilization clamps, which a kernel without them reports as none.
    fn settings() -> (i32, i64, (u32, u32)) {
        // SAFETY: PR_GET_TIMERSLACK reads the calling thread's slack.
        let slack = unsafe { libc::prctl(libc::PR_GET_TIMERSLACK) };
        // SAFETY: ioprio_get takes no pointer; it reads the priority of the
        // calling thread, IOPRIO_WHO_PROCESS with no ID.
        let io = unsafe { libc::syscall(libc::SYS_ioprio_get, 1, 0) };
        let mut attr = SchedAttr::default();
        let size = size_of::<SchedAttr>() as u32;
        // SAFETY: the kernel writes at most `size` bytes of the calling
        // thread's attributes to `attr`.
        let read = unsafe { libc::syscall(libc::SYS_sched_getattr, 0, &raw mut attr, size, 0) };
        assert_eq!(read, 0, "{}", std::io::Error::last_os_error());
        (slack, io, (attr.util_min, attr.util_max))
    }

    /// Whether the calling thread may set its utilization clamps. A kernel
    /// built without them refuses, and so does Android's to an unprivileged
    /// thread: ruio leaves the clamps as they were, and they go unchecked.
    fn may_clamp() -> bool {
        let attr = SchedAttr {
            size: size_of::<SchedAttr>() as u32,
            // SCHED_FLAG_KEEP_ALL | SCHED_FLAG_UTIL_CLAMP, which the libc
            // crate does not name on Android.
            flags: 0x18 | 0x60,
            // Both clamps back to the kernel's own, as Qos::Default asks.
            util_min: u32::MAX,
            util_max: u32::MAX,
            ..SchedAttr::default()
        };
        // SAFETY: the kernel reads the attributes during the call, and sets
        // the calling thread's clamps alone.
        let set = unsafe { libc::syscall(libc::SYS_sched_setattr, 0, &raw const attr, 0) };
        set == 0
    }

    let classes = [
        Qos::UserInteractive,
        Qos::Utility,
        Qos::Background,
        Qos::Default,
    ];
    let settings = std::thread::spawn(move || {
        classes.map(|qos| Builder::new().qos(qos).build().map(|_runtime| settings()))
    })
    .join()
    .unwrap();
    let [interactive, utility, background, default] = settings;
    let (interactive, utility, background, default) =
        (interactive?, utility?, background?, default?);
    assert_eq!((utility.0, utility.1), (4_000_000, 2 << 13 | 7));
    assert_eq!((background.0, background.1), (30_000_000, 3 << 13));
    assert_eq!((interactive.0, default.0), (50_000, 50_000));
    if may_clamp() {
        assert_eq!(interactive.2, (512, 1024));
        assert_eq!(utility.2, (0, 512));
        assert_eq!(background.2, (0, 256));
        assert_eq!(default.2, (0, 1024));
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "android", windows))]
#[test]
fn each_core_runs_main_pinned_to_its_cpu() {
    let cores = few();
    let seen = cores
        .run(|core| async move {
            assert_eq!(ruio_executor::core(), Some(core));
            (
                core,
                current_cpu(),
                core_count(),
                std::thread::current().name().map(String::from),
            )
        })
        .unwrap();
    for (index, (core, cpu, count, name)) in seen.into_iter().enumerate() {
        assert_eq!(core.index(), index);
        assert_eq!(core.cpu(), cores.cpu_list()[index]);
        assert_eq!(cpu, core.cpu(), "pinned");
        assert_eq!(count, cores.count());
        assert_eq!(name.as_deref(), Some(format!("ruio-core-{index}").as_str()));
    }
    // Outside a run, a thread is no core.
    assert_eq!(core(), None);
    assert_eq!(core_count(), 1);
    Runtime::new()
        .unwrap()
        .block_on(async { assert_eq!(core(), None) });
}

/// Each core spawns onto the next, which runs the task as itself.
#[cfg(any(target_os = "linux", target_os = "android", windows))]
#[test]
fn cores_spawn_onto_each_other() {
    let cores = few();
    let count = cores.count();
    let answers = cores
        .run(|me: Core| async move {
            // A core's handle names its ring.
            #[cfg(ruio_uring)]
            {
                let ring = ruio_executor::handle_of(me.index()).ring().id();
                assert_eq!(ring, ruio_executor::driver().id());
            }
            let next = (me.index() + 1) % count;
            let there = spawn_on(next, async { (core().unwrap(), current_cpu()) })
                .await
                .unwrap();
            (next, there)
        })
        .unwrap();
    for (next, (there, cpu)) in answers {
        assert_eq!(there.index(), next);
        assert_eq!(cpu, there.cpu());
    }
}

/// A set spawns onto every core of the run, and the outputs come as those of
/// the set's own tasks do.
#[cfg(any(target_os = "linux", target_os = "android", windows))]
#[test]
fn a_set_spawns_onto_other_cores() {
    let cores = few();
    let count = cores.count();
    let answers = cores
        .run(|me| async move {
            let mut set = JoinSet::new();
            for index in 0..count {
                set.spawn_on(
                    index,
                    async move { (core().unwrap().index(), current_cpu()) },
                );
            }
            set.spawn(async move { (me.index(), current_cpu()) });
            let mut ran_on = Vec::new();
            while let Some(output) = set.join_next().await {
                ran_on.push(output.unwrap());
            }
            ran_on.sort_unstable();
            ran_on
        })
        .unwrap();
    for (me, ran_on) in answers.into_iter().enumerate() {
        let mut expected: Vec<_> = (0..count)
            .map(|index| (index, cores.cpu_list()[index]))
            .collect();
        expected.push((me, cores.cpu_list()[me]));
        expected.sort_unstable();
        assert_eq!(ran_on, expected);
    }
}

/// A token goes round a ring of channels between the cores, again and
/// again: every hop wakes a task on another core.
#[test]
fn a_token_goes_round_the_cores() {
    const ROUNDS: usize = 200;
    let cores = few();
    let count = cores.count();
    // A channel into each core, which it keeps the receiver of.
    let channels: Vec<_> = (0..count).map(|_| mpsc::channel::<usize>(1)).collect();
    let senders: Vec<_> = channels.iter().map(|(tx, _)| tx.clone()).collect();
    let receivers: Vec<_> = channels
        .into_iter()
        .map(|(_, rx)| Mutex::new(Some(rx)))
        .collect();
    let hops = AtomicUsize::new(0);
    cores
        .run(|me| {
            let mut rx = receivers[me.index()].lock().unwrap().take().unwrap();
            let next = senders[(me.index() + 1) % count].clone();
            let hops = &hops;
            async move {
                if me.index() == 0 {
                    next.send(0).await.unwrap();
                }
                while let Some(token) = rx.recv().await {
                    hops.fetch_add(1, Ordering::Relaxed);
                    if token == ROUNDS * count {
                        break;
                    }
                    next.send(token + 1).await.unwrap();
                    // The next token this core would get is past the last.
                    if token + count > ROUNDS * count {
                        break;
                    }
                }
            }
        })
        .unwrap();
    assert!(hops.load(Ordering::Relaxed) >= ROUNDS * count);
}

/// A core whose `main` has returned still runs what the others spawn onto
/// it, until every `main` has returned.
#[test]
fn a_core_serves_the_others_until_every_main_returns() {
    let cores = few();
    let (returning, returned) = oneshot::channel::<()>();
    let returning = Mutex::new(Some(returning));
    let returned = Mutex::new(Some(returned));
    let answers = cores
        .run(|me| {
            let (returning, returned) = (&returning, &returned);
            async move {
                match me.index() {
                    0 => {
                        returning.lock().unwrap().take().unwrap().send(()).unwrap();
                        None
                    }
                    1 => {
                        let returned = returned.lock().unwrap().take().unwrap();
                        returned.await.unwrap();
                        // Time for core 0 to be past its `main`.
                        sleep(Duration::from_millis(10)).await;
                        let task = spawn_on(0, async { core().unwrap().index() });
                        Some(task.await.unwrap())
                    }
                    _ => None,
                }
            }
        })
        .unwrap();
    assert_eq!(answers[1], Some(0));
}

/// When the run ends, each core's runtime drops the tasks left on it while
/// the thread is still that core.
#[test]
fn a_core_drops_its_tasks_as_itself() {
    /// Records which core it is dropped on.
    struct Witness(Arc<Mutex<Vec<Option<Core>>>>);

    impl Drop for Witness {
        fn drop(&mut self) {
            self.0.lock().unwrap().push(core());
        }
    }

    let cores = few();
    let dropped_on = Arc::new(Mutex::new(Vec::new()));
    cores
        .run(|_| {
            let witness = Witness(Arc::clone(&dropped_on));
            async move {
                // Never finishes, so it is left when the run ends.
                drop(spawn(async move {
                    let _witness = witness;
                    pending::<()>().await;
                }));
            }
        })
        .unwrap();
    let mut indices: Vec<_> = dropped_on
        .lock()
        .unwrap()
        .iter()
        .map(|core| core.expect("dropped on its core").index())
        .collect();
    indices.sort_unstable();
    assert_eq!(indices, (0..cores.count()).collect::<Vec<_>>());
}

/// A core that cannot start keeps every `main` from running, and lets the
/// cores that could start go.
#[test]
fn a_run_that_cannot_start_runs_nothing() {
    let ran = AtomicUsize::new(0);
    let cpu = Cores::all().unwrap().cpu_list()[0];
    let cores = Cores::cpus([cpu, 1 << 20]);
    let err = cores
        .run(|_| async {
            ran.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput, "{err}");
    assert_eq!(ran.load(Ordering::Relaxed), 0);
}

/// A core's panic carries on once the others have finished.
#[test]
fn a_panic_on_a_core_ends_the_run() {
    let finished = AtomicUsize::new(0);
    let cores = few();
    let result = panic::catch_unwind(AssertUnwindSafe(|| {
        cores.run(|core| {
            let finished = &finished;
            async move {
                if core.index() == 0 {
                    panic!("core 0 panics");
                }
                finished.fetch_add(1, Ordering::Relaxed);
            }
        })
    }));
    assert!(result.is_err());
    assert_eq!(finished.load(Ordering::Relaxed), cores.count() - 1);
}

/// `Builder::on_thread_start` runs once on the runtime thread for a standalone
/// `Builder::build`, reporting no `Core` and the configured `Qos`.
#[test]
fn on_thread_start_runs_on_standalone_build() {
    use ruio_executor::{Builder, Qos, ThreadInfo};

    let seen = Arc::new(Mutex::new(Vec::<(std::thread::ThreadId, ThreadInfo)>::new()));
    let seen_hook = Arc::clone(&seen);
    let builder = Builder::new()
        .qos(Qos::Default)
        .on_thread_start(move |info| {
            seen_hook
                .lock()
                .unwrap()
                .push((std::thread::current().id(), info));
        });
    assert!(format!("{builder:?}").contains("on_thread_start: true"));
    let _rt = builder.build().unwrap();

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, std::thread::current().id());
    assert_eq!(seen[0].1.core(), None);
    assert_eq!(seen[0].1.cpu(), None);
    assert_eq!(seen[0].1.qos(), Some(Qos::Default));
}

/// `Builder::on_thread_start` runs on each worker thread started by `Cores::run`,
/// passing that worker's `Core`, CPU, and `Qos` before `main` begins.
#[test]
fn on_thread_start_runs_on_each_core_thread() {
    use ruio_executor::{Builder, Qos, ThreadInfo};
    use std::cell::Cell;

    thread_local! {
        static HOOK_INFO: Cell<Option<ThreadInfo>> = const { Cell::new(None) };
    }

    let cores = few().builder(
        Builder::new()
            .qos(Qos::Default)
            .on_thread_start(|info| HOOK_INFO.with(|cell| cell.set(Some(info)))),
    );

    let observed = cores
        .run(|core| async move {
            let info = HOOK_INFO
                .with(Cell::get)
                .expect("on_thread_start must have run on this worker thread");
            (core, info)
        })
        .unwrap();

    assert_eq!(observed.len(), cores.count());
    for (i, (core, info)) in observed.into_iter().enumerate() {
        assert_eq!(core.index(), i);
        assert_eq!(core.cpu(), cores.cpu_list()[i]);
        assert_eq!(info.core(), Some(core));
        assert_eq!(info.cpu(), Some(core.cpu()));
        assert_eq!(info.qos(), Some(Qos::Default));
    }
}
