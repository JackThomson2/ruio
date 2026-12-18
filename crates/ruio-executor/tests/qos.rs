//! Temporary quality-of-service raises with [`Qos::raise`] and [`QosGuard`].

use ruio_executor::Qos;

#[test]
fn qos_orders_from_background_to_user_interactive() {
    let ascending = [
        Qos::Background,
        Qos::Utility,
        Qos::Default,
        Qos::UserInitiated,
        Qos::UserInteractive,
    ];
    for (i, a) in ascending.iter().enumerate() {
        for (j, b) in ascending.iter().enumerate() {
            assert_eq!(a.cmp(b), i.cmp(&j), "{a:?} vs {b:?}");
        }
    }
}

#[test]
fn guard_formats_with_debug() {
    std::thread::spawn(|| {
        let guard = Qos::UserInitiated.raise().unwrap();
        let text = format!("{guard:?}");
        assert!(text.contains("QosGuard"), "{text}");
        assert!(text.contains("UserInitiated"), "{text}");
    })
    .join()
    .unwrap();
}

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]
mod apple {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::thread;

    use libc::qos_class_t::{self, *};
    use ruio_executor::blocking::Pool;
    use ruio_executor::{Builder, Qos, Runtime};

    /// The calling thread's class and relative priority.
    fn current() -> (u32, libc::c_int) {
        let mut class = QOS_CLASS_UNSPECIFIED;
        let mut priority = 0;
        // SAFETY: pthread_self has no preconditions.
        let thread = unsafe { libc::pthread_self() };
        // SAFETY: the thread is the caller, live, and both outputs are writable.
        let read = unsafe { libc::pthread_get_qos_class_np(thread, &mut class, &mut priority) };
        assert_eq!(read, 0);
        (class as u32, priority)
    }

    /// Puts the calling thread in `(class, priority)` directly.
    fn set_raw(class: qos_class_t, priority: libc::c_int) {
        // SAFETY: changes the calling thread alone.
        let set = unsafe { libc::pthread_set_qos_class_self_np(class, priority) };
        assert_eq!(set, 0);
    }

    #[test]
    fn raise_elevates_and_restores_previous_class_and_relative_priority() {
        thread::spawn(|| {
            set_raw(QOS_CLASS_UTILITY, -4);
            assert_eq!(current(), (QOS_CLASS_UTILITY as u32, -4));

            let guard = Qos::UserInitiated.raise().unwrap();
            assert_eq!(current(), (QOS_CLASS_USER_INITIATED as u32, 0));

            drop(guard);
            assert_eq!(current(), (QOS_CLASS_UTILITY as u32, -4));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn raise_does_not_lower_higher_or_equal_class() {
        thread::spawn(|| {
            set_raw(QOS_CLASS_USER_INTERACTIVE, -3);

            let lower = Qos::UserInitiated.raise().unwrap();
            assert_eq!(current(), (QOS_CLASS_USER_INTERACTIVE as u32, -3));

            let equal = Qos::UserInteractive.raise().unwrap();
            assert_eq!(current(), (QOS_CLASS_USER_INTERACTIVE as u32, -3));

            drop(equal);
            assert_eq!(current(), (QOS_CLASS_USER_INTERACTIVE as u32, -3));
            drop(lower);
            assert_eq!(current(), (QOS_CLASS_USER_INTERACTIVE as u32, -3));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn nested_and_out_of_order_guards_maintain_highest_floor() {
        thread::spawn(|| {
            set_raw(QOS_CLASS_BACKGROUND, 0);

            let g_util = Qos::Utility.raise().unwrap();
            assert_eq!(current().0, QOS_CLASS_UTILITY as u32);

            let g_init_1 = Qos::UserInitiated.raise().unwrap();
            assert_eq!(current().0, QOS_CLASS_USER_INITIATED as u32);

            let g_init_2 = Qos::UserInitiated.raise().unwrap();
            assert_eq!(current().0, QOS_CLASS_USER_INITIATED as u32);

            let g_inter = Qos::UserInteractive.raise().unwrap();
            assert_eq!(current().0, QOS_CLASS_USER_INTERACTIVE as u32);

            // Dropping the lowest guard first keeps the thread at interactive.
            drop(g_util);
            assert_eq!(current().0, QOS_CLASS_USER_INTERACTIVE as u32);

            // Dropping interactive out of order steps down to UserInitiated.
            drop(g_inter);
            assert_eq!(current().0, QOS_CLASS_USER_INITIATED as u32);

            // One UserInitiated guard still lives.
            drop(g_init_1);
            assert_eq!(current().0, QOS_CLASS_USER_INITIATED as u32);

            // Last guard restores Background.
            drop(g_init_2);
            assert_eq!(current(), (QOS_CLASS_BACKGROUND as u32, 0));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn guard_restores_class_on_unwind() {
        thread::spawn(|| {
            set_raw(QOS_CLASS_UTILITY, -2);
            let panicked = catch_unwind(AssertUnwindSafe(|| {
                let _guard = Qos::UserInteractive.raise().unwrap();
                assert_eq!(current().0, QOS_CLASS_USER_INTERACTIVE as u32);
                panic!("unwind while boosted");
            }));
            assert!(panicked.is_err());
            assert_eq!(current(), (QOS_CLASS_UTILITY as u32, -2));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn blocking_job_inherits_raised_class_and_returns_after_drop() {
        thread::spawn(|| {
            let rt = Builder::new().qos(Qos::Utility).build().unwrap();
            let pool = Pool::builder().threads(1).build();
            rt.block_on(async {
                let before = pool.spawn(|| current().0).await.unwrap();
                assert_eq!(before, QOS_CLASS_UTILITY as u32);

                let guard = Qos::UserInitiated.raise().unwrap();
                let during = pool.spawn(|| current().0).await.unwrap();
                assert_eq!(during, QOS_CLASS_USER_INITIATED as u32);

                drop(guard);
                let after = pool.spawn(|| current().0).await.unwrap();
                assert_eq!(after, QOS_CLASS_UTILITY as u32);
            });
        })
        .join()
        .unwrap();
    }

    #[test]
    fn builder_qos_during_guard_updates_restored_class() {
        thread::spawn(|| {
            set_raw(QOS_CLASS_UTILITY, 0);

            let guard = Qos::UserInitiated.raise().unwrap();
            assert_eq!(current().0, QOS_CLASS_USER_INITIATED as u32);

            // Lowering the underlying class via Builder::qos keeps the guard's
            // floor in effect until the guard drops, then lands on Background.
            let _rt = Builder::new().qos(Qos::Background).build().unwrap();
            assert_eq!(current().0, QOS_CLASS_USER_INITIATED as u32);
            drop(guard);
            assert_eq!(current().0, QOS_CLASS_BACKGROUND as u32);

            // Raising the underlying class above the guard takes effect at once
            // and persists after the guard drops.
            let guard = Qos::Utility.raise().unwrap();
            assert_eq!(current().0, QOS_CLASS_UTILITY as u32);
            let _rt = Builder::new().qos(Qos::UserInteractive).build().unwrap();
            assert_eq!(current().0, QOS_CLASS_USER_INTERACTIVE as u32);
            drop(guard);
            assert_eq!(current().0, QOS_CLASS_USER_INTERACTIVE as u32);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn overlapping_local_tasks_compose_guards_on_one_runtime() {
        thread::spawn(|| {
            let rt: Runtime = Builder::new().qos(Qos::Utility).build().unwrap();
            rt.block_on(async {
                let (tx_a_done, rx_a_done) = ruio_executor::sync::oneshot::channel::<()>();
                let (tx_b_ready, rx_b_ready) = ruio_executor::sync::oneshot::channel::<()>();
                let (tx_b_release, rx_b_release) = ruio_executor::sync::oneshot::channel::<()>();

                let task_a = ruio_executor::spawn(async move {
                    let _guard = Qos::UserInitiated.raise().unwrap();
                    assert_eq!(current().0, QOS_CLASS_USER_INITIATED as u32);
                    rx_b_ready.await.unwrap();
                    // Task B raised the thread further while Task A waited.
                    assert_eq!(current().0, QOS_CLASS_USER_INTERACTIVE as u32);
                    drop(_guard);
                    // Task B's guard still keeps the thread at interactive.
                    assert_eq!(current().0, QOS_CLASS_USER_INTERACTIVE as u32);
                    let _ = tx_a_done.send(());
                });

                let task_b = ruio_executor::spawn(async move {
                    let _guard = Qos::UserInteractive.raise().unwrap();
                    assert_eq!(current().0, QOS_CLASS_USER_INTERACTIVE as u32);
                    let _ = tx_b_ready.send(());
                    rx_b_release.await.unwrap();
                });

                rx_a_done.await.unwrap();
                assert_eq!(current().0, QOS_CLASS_USER_INTERACTIVE as u32);
                let _ = tx_b_release.send(());
                task_a.await.unwrap();
                task_b.await.unwrap();
                assert_eq!(current().0, QOS_CLASS_UTILITY as u32);
            });
        })
        .join()
        .unwrap();
    }
}

#[cfg(windows)]
mod windows {
    use std::ffi::c_void;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::thread;

    use ruio_executor::blocking::Pool;
    use ruio_executor::{Builder, Qos};

    #[link(name = "kernel32")]
    unsafe extern "system" {
        /// A pseudo-handle of the calling thread, which is not closed.
        safe fn GetCurrentThread() -> *mut c_void;

        /// `thread`'s priority among the others of its process.
        safe fn GetThreadPriority(thread: *mut c_void) -> i32;
    }

    fn priority() -> i32 {
        GetThreadPriority(GetCurrentThread())
    }

    #[test]
    fn raise_elevates_nests_and_restores_across_background_mode() {
        thread::spawn(|| {
            let _rt = Builder::new().qos(Qos::Background).build().unwrap();
            assert!(priority() < 0, "expected background priority");

            let g_init = Qos::UserInitiated.raise().unwrap();
            assert_eq!(priority(), 1);

            let g_inter = Qos::UserInteractive.raise().unwrap();
            assert_eq!(priority(), 2);

            // Lower raise does not downgrade.
            let g_util = Qos::Utility.raise().unwrap();
            assert_eq!(priority(), 2);

            // Drop out of order: drop interactive first -> steps down to +1.
            drop(g_inter);
            assert_eq!(priority(), 1);

            drop(g_init);
            assert_eq!(priority(), 0);

            drop(g_util);
            assert!(priority() < 0, "expected background priority after drop");
        })
        .join()
        .unwrap();
    }

    #[test]
    fn guard_restores_on_unwind_and_propagates_to_blocking_pool() {
        thread::spawn(|| {
            let rt = Builder::new().qos(Qos::Background).build().unwrap();
            let pool = Pool::builder().threads(1).build();
            rt.block_on(async {
                let guard = Qos::UserInteractive.raise().unwrap();
                assert_eq!(pool.spawn(priority).await.unwrap(), 2);
                drop(guard);
                assert!(pool.spawn(priority).await.unwrap() < 0);
            });

            let panicked = catch_unwind(AssertUnwindSafe(|| {
                let _guard = Qos::UserInitiated.raise().unwrap();
                assert_eq!(priority(), 1);
                panic!("unwind while boosted");
            }));
            assert!(panicked.is_err());
            assert!(priority() < 0);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn builder_qos_during_guard_updates_restored_class() {
        thread::spawn(|| {
            let _rt = Builder::new().qos(Qos::Utility).build().unwrap();
            let guard = Qos::UserInitiated.raise().unwrap();
            assert_eq!(priority(), 1);

            let _rt = Builder::new().qos(Qos::Background).build().unwrap();
            assert_eq!(priority(), 1);
            drop(guard);
            assert!(priority() < 0);
        })
        .join()
        .unwrap();
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
mod linux {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::thread;

    use ruio_executor::blocking::Pool;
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

    fn settings() -> (i32, i64, (u32, u32)) {
        // SAFETY: PR_GET_TIMERSLACK reads the calling thread's slack.
        let slack = unsafe { libc::prctl(libc::PR_GET_TIMERSLACK) };
        // SAFETY: ioprio_get takes no pointer; reads the calling thread's I/O priority.
        let io = unsafe { libc::syscall(libc::SYS_ioprio_get, 1, 0) };
        let mut attr = SchedAttr::default();
        let size = size_of::<SchedAttr>() as u32;
        // SAFETY: kernel writes at most `size` bytes into `attr`.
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

    #[test]
    fn raise_elevates_nests_and_restores_linux_settings() {
        let clamps = may_clamp();
        thread::spawn(move || {
            let _rt = Builder::new().qos(Qos::Background).build().unwrap();
            let bg = settings();
            assert_eq!((bg.0, bg.1), (30_000_000, 3 << 13));

            let g_util = Qos::Utility.raise().unwrap();
            let util = settings();
            assert_eq!((util.0, util.1), (4_000_000, 2 << 13 | 7));

            let g_inter = Qos::UserInteractive.raise().unwrap();
            let inter = settings();
            assert_eq!(inter.0, 50_000);
            if clamps {
                assert_eq!(inter.2, (512, 1024));
            }

            // Lower raise does not downgrade.
            let g_default = Qos::Default.raise().unwrap();
            assert_eq!(settings().0, 50_000);
            if clamps {
                assert_eq!(settings().2, (512, 1024));
            }

            // Drop out of order: interactive first -> steps down to Default.
            drop(g_inter);
            assert_eq!(settings().0, 50_000);
            if clamps {
                assert_eq!(settings().2, (0, 1024));
            }

            drop(g_default);
            let util_again = settings();
            assert_eq!((util_again.0, util_again.1), (4_000_000, 2 << 13 | 7));

            drop(g_util);
            let bg_again = settings();
            assert_eq!((bg_again.0, bg_again.1), (30_000_000, 3 << 13));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn guard_restores_on_unwind_and_propagates_to_blocking_pool() {
        thread::spawn(|| {
            let rt = Builder::new().qos(Qos::Background).build().unwrap();
            let pool = Pool::builder().threads(1).build();
            rt.block_on(async {
                let guard = Qos::Utility.raise().unwrap();
                assert_eq!(pool.spawn(|| settings().0).await.unwrap(), 4_000_000);
                drop(guard);
                assert_eq!(pool.spawn(|| settings().0).await.unwrap(), 30_000_000);
            });

            let panicked = catch_unwind(AssertUnwindSafe(|| {
                let _guard = Qos::UserInitiated.raise().unwrap();
                assert_eq!(settings().0, 50_000);
                panic!("unwind while boosted");
            }));
            assert!(panicked.is_err());
            assert_eq!(settings().0, 30_000_000);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn builder_qos_during_guard_updates_restored_class() {
        thread::spawn(|| {
            let _rt = Builder::new().qos(Qos::Utility).build().unwrap();
            let guard = Qos::UserInitiated.raise().unwrap();
            assert_eq!(settings().0, 50_000);

            let _rt = Builder::new().qos(Qos::Background).build().unwrap();
            assert_eq!(settings().0, 50_000);
            drop(guard);
            assert_eq!(settings().0, 30_000_000);
        })
        .join()
        .unwrap();
    }

    /// The calling thread's nice value: the system call returns 20 less.
    fn nice() -> i64 {
        // SAFETY: getpriority takes two numbers, and touches no memory.
        20 - unsafe { libc::syscall(libc::SYS_getpriority, libc::PRIO_PROCESS, 0) }
    }

    #[test]
    fn enter_for_exec_sets_a_nice_value_too_and_remembers_nothing() {
        thread::spawn(|| {
            let before = nice();
            Qos::Utility.enter_for_exec();
            let utility = settings();
            assert_eq!((utility.0, utility.1), (4_000_000, 2 << 13 | 7));
            assert_eq!(nice(), before.max(10));

            Qos::Background.enter_for_exec();
            let background = settings();
            assert_eq!((background.0, background.1), (30_000_000, 3 << 13));
            assert_eq!(nice(), 19);

            // ruio still takes the thread for one of the default class,
            // which a guard for a lower one has nothing to raise.
            let guard = Qos::Utility.raise().unwrap();
            assert_eq!(settings().0, 30_000_000);
            drop(guard);
            assert_eq!(settings().0, 30_000_000);

            // The class's settings go back; the nice value cannot.
            Qos::Default.enter_for_exec();
            assert_eq!(settings().0, 50_000);
            assert_eq!(nice(), 19);
        })
        .join()
        .unwrap();
    }
}
