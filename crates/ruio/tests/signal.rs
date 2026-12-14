//! Signals delivered to tasks.
//!
//! Handlers are process-wide and the tests run in parallel, so each test
//! that counts arrivals listens for a kind of its own, and the kinds the
//! tests share are only ever asked "has it arrived at all".

#![cfg(all(any(ruio_io, ruio_epoll), unix))]

mod support;

use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use libc::c_int;
use ruio::signal::{Signal, SignalKind, ctrl_c, signal};
use ruio::time::timeout;

use support::within;

/// Sends `kind` to the process, as `kill(1)` would.
fn send(kind: SignalKind) {
    // SAFETY: `getpid` touches nothing.
    let pid = unsafe { libc::getpid() };
    // SAFETY: `kill` of the process itself, with a signal the test has a
    // handler for.
    let sent = unsafe { libc::kill(pid, kind.as_raw_value()) };
    assert_eq!(sent, 0);
}

/// Lets the dispatcher run and hand on what has arrived: a receive that
/// completes within this is one that was delivered.
const SOON: Duration = Duration::from_millis(500);

/// Waits for `signal` to receive, failing if it does not soon.
async fn receives(signal: &mut Signal) {
    within(timeout(SOON, signal.recv()))
        .await
        .expect("the signal is delivered")
        .expect("the listener is open");
}

#[cfg(ruio_uring)]
/// Whether `signal` receives within `wait`.
async fn receives_within(signal: &mut Signal, wait: Duration) -> bool {
    timeout(wait, signal.recv()).await.is_ok()
}

#[test]
fn a_signal_sent_to_the_process_is_received() {
    ruio::Runtime::new().unwrap().block_on(async {
        let mut usr1 = signal(SignalKind::user_defined1()).unwrap();
        assert_eq!(usr1.kind(), SignalKind::user_defined1());
        send(SignalKind::user_defined1());
        receives(&mut usr1).await;
    });
}

#[cfg(ruio_uring)]
#[test]
fn signals_that_arrive_together_coalesce_into_one_receive() {
    ruio::Runtime::new().unwrap().block_on(async {
        let mut winch = signal(SignalKind::window_change()).unwrap();
        for _ in 0..5 {
            send(SignalKind::window_change());
        }
        receives(&mut winch).await;
        // Everything that arrived is in the one receive; what the
        // dispatcher may still be handing on arrives within the wait.
        thread::sleep(Duration::from_millis(50));
        let _ = receives_within(&mut winch, Duration::from_millis(50)).await;
        assert!(
            !receives_within(&mut winch, Duration::from_millis(50)).await,
            "nothing more arrives"
        );
        send(SignalKind::window_change());
        receives(&mut winch).await;
    });
}

#[test]
fn listeners_on_several_runtimes_all_receive() {
    const THREADS: usize = 4;
    let ready = Arc::new(Barrier::new(THREADS + 1));
    let received = Arc::new(AtomicUsize::new(0));
    let listeners: Vec<_> = (0..THREADS)
        .map(|_| {
            let (ready, received) = (ready.clone(), received.clone());
            thread::spawn(move || {
                ruio::Runtime::new().unwrap().block_on(async {
                    let mut usr2 = signal(SignalKind::user_defined2()).unwrap();
                    ready.wait();
                    receives(&mut usr2).await;
                    received.fetch_add(1, Ordering::Relaxed);
                });
            })
        })
        .collect();
    ready.wait();
    send(SignalKind::user_defined2());
    for listener in listeners {
        listener.join().unwrap();
    }
    assert_eq!(received.load(Ordering::Relaxed), THREADS);
}

#[test]
fn several_listeners_for_one_kind_on_one_runtime_all_receive() {
    ruio::Runtime::new().unwrap().block_on(async {
        let mut listeners: Vec<_> = (0..3).map(|_| signal(SignalKind::io()).unwrap()).collect();
        send(SignalKind::io());
        for listener in &mut listeners {
            receives(listener).await;
        }
    });
}

#[test]
fn ctrl_c_waits_for_sigint() {
    ruio::Runtime::new().unwrap().block_on(async {
        // Installed by the first poll, before the signal is sent.
        let waiting = ruio::spawn(async { ctrl_c().await });
        for _ in 0..3 {
            ruio::yield_now().await;
        }
        send(SignalKind::interrupt());
        within(timeout(SOON, waiting))
            .await
            .expect("the interrupt is delivered")
            .unwrap()
            .unwrap();
    });
}

#[test]
fn the_handler_a_library_installed_is_still_called() {
    static CALLED: AtomicBool = AtomicBool::new(false);
    extern "C" fn library_handler(_: c_int) {
        CALLED.store(true, Ordering::Relaxed);
    }
    // SAFETY: a zeroed `sigaction` is a valid one, filled in below.
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    action.sa_sigaction = library_handler as extern "C" fn(c_int) as usize;
    action.sa_flags = libc::SA_RESTART;
    // SAFETY: `action` is a valid action, and the old one is not asked for.
    let installed = unsafe { libc::sigaction(libc::SIGHUP, &action, std::ptr::null_mut()) };
    assert_eq!(installed, 0);
    ruio::Runtime::new().unwrap().block_on(async {
        let mut hup = signal(SignalKind::hangup()).unwrap();
        send(SignalKind::hangup());
        receives(&mut hup).await;
    });
    assert!(
        CALLED.load(Ordering::Relaxed),
        "the library's handler ran too"
    );
}

#[test]
fn kinds_that_cannot_be_listened_for_are_refused() {
    ruio::Runtime::new().unwrap().block_on(async {
        for signum in [
            libc::SIGKILL,
            libc::SIGSTOP,
            libc::SIGSEGV,
            libc::SIGBUS,
            0,
            65,
            -1,
        ] {
            let err = signal(SignalKind::from_raw(signum)).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidInput, "signal {signum}");
        }
    });
}

#[test]
fn a_listener_dropped_and_made_again_receives() {
    ruio::Runtime::new().unwrap().block_on(async {
        let alarm = signal(SignalKind::alarm()).unwrap();
        drop(alarm);
        let mut alarm = signal(SignalKind::alarm()).unwrap();
        send(SignalKind::alarm());
        receives(&mut alarm).await;
    });
}

#[test]
fn a_runtime_made_after_another_on_the_thread_dispatches_too() {
    for round in 0..3 {
        ruio::Runtime::new().unwrap().block_on(async {
            let mut chld = signal(SignalKind::child()).unwrap();
            send(SignalKind::child());
            receives(&mut chld).await;
        });
        let _ = round;
    }
}

#[test]
fn a_listener_is_send_and_sync_and_the_kind_converts() {
    fn is_send_sync<T: Send + Sync>() {}
    is_send_sync::<Signal>();
    assert_eq!(c_int::from(SignalKind::terminate()), libc::SIGTERM);
    assert_eq!(SignalKind::from(libc::SIGQUIT), SignalKind::quit());
    assert_eq!(SignalKind::pipe().as_raw_value(), libc::SIGPIPE);
    assert!(format!("{:?}", SignalKind::interrupt()).contains("SignalKind"));
}

/// What Linux's rule allows on either of its builds, and Darwin's does
/// not: a stop from the terminal, which a program may tidy up before, and
/// the highest of its signals, 64, whose bit is the last of the word a
/// handler notes its kind in.
#[cfg(any(ruio_uring, ruio_epoll))]
#[test]
fn linux_listens_for_a_stop_and_for_its_highest_signal() {
    ruio::Runtime::new().unwrap().block_on(async {
        let _stop = signal(SignalKind::from_raw(libc::SIGTSTP)).unwrap();
        let highest = SignalKind::from_raw(libc::SIGRTMAX());
        assert_eq!(highest.as_raw_value(), 64);
        let mut listener = signal(highest).unwrap();
        send(highest);
        receives(&mut listener).await;
    });
}

#[cfg(any(ruio_epoll, ruio_kqueue))]
#[test]
fn bursts_coalesce_but_are_not_replayed() {
    use std::task::{Context, Waker};

    let kind = SignalKind::window_change();
    let mut original = signal(kind).unwrap();
    let runtime = ruio::Runtime::new().unwrap();
    // Deliver to this very thread, so the handler has returned before
    // constructing the late subscriber, independent of dispatcher timing.
    let deliver = || {
        // SAFETY: the signal is valid and its handler is installed.
        assert_eq!(unsafe { libc::raise(kind.as_raw_value()) }, 0);
    };
    runtime.block_on(async {
        for _ in 0..8 {
            deliver();
        }
        let mut late = signal(kind).unwrap();
        receives(&mut original).await;
        let cx = &mut Context::from_waker(Waker::noop());
        assert!(original.poll_recv(cx).is_pending());
        assert!(late.poll_recv(cx).is_pending());
        deliver();
        receives(&mut original).await;
        receives(&mut late).await;
    });

    drop(original);
    deliver();
    let mut recreated = signal(kind).unwrap();
    runtime.block_on(async {
        assert!(
            recreated
                .poll_recv(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        deliver();
        receives(&mut recreated).await;
    });
}

#[cfg(any(ruio_epoll, ruio_kqueue))]
#[test]
fn siginfo_is_forwarded_with_the_previous_mask() {
    static CALLED: AtomicBool = AtomicBool::new(false);
    extern "C" fn handler(signum: c_int, info: *mut libc::siginfo_t, _: *mut libc::c_void) {
        if signum == libc::SIGPROF && !info.is_null() {
            CALLED.store(true, Ordering::Release);
        }
    }
    /// Which of the signals every Unix has `mask` holds.
    fn members(mask: &libc::sigset_t) -> Vec<c_int> {
        // SAFETY: the mask is an initialized set, and each number a signal's.
        let holds = |signum: &c_int| unsafe { libc::sigismember(mask, *signum) } == 1;
        (1..32).filter(holds).collect()
    }

    let kind = SignalKind::from_raw(libc::SIGPROF);
    // SAFETY: a zeroed `sigaction` is a valid one, filled in below.
    let mut custom: libc::sigaction = unsafe { std::mem::zeroed() };
    custom.sa_sigaction =
        handler as extern "C" fn(c_int, *mut libc::siginfo_t, *mut libc::c_void) as usize;
    custom.sa_flags = libc::SA_SIGINFO | libc::SA_RESTART;
    // SAFETY: sa_mask is valid storage for a set.
    let emptied = unsafe { libc::sigemptyset(&mut custom.sa_mask) };
    assert_eq!(emptied, 0);
    // SAFETY: sa_mask is valid storage and SIGTERM is a valid signal.
    let added = unsafe { libc::sigaddset(&mut custom.sa_mask, libc::SIGTERM) };
    assert_eq!(added, 0);
    let previous = action(kind, Some(&custom));
    let installed = action(kind, None);
    assert_eq!(members(&installed.sa_mask), [libc::SIGTERM]);
    let mut listener = signal(kind).unwrap();
    let current = action(kind, None);
    assert_eq!(current.sa_flags & libc::SA_SIGINFO, libc::SA_SIGINFO);
    assert_eq!(members(&current.sa_mask), members(&installed.sa_mask));

    send(kind);
    ruio::Runtime::new().unwrap().block_on(async {
        receives(&mut listener).await;
        within(async {
            while !CALLED.load(Ordering::Acquire) {
                ruio::yield_now().await;
            }
        })
        .await;
    });
    drop(listener);
    action(kind, Some(&previous));
}

#[cfg(any(ruio_epoll, ruio_kqueue))]
fn action(kind: SignalKind, new: Option<&libc::sigaction>) -> libc::sigaction {
    use std::{mem, ptr};

    // SAFETY: an all-zero sigaction is valid storage for the result.
    let mut old = unsafe { mem::zeroed() };
    let new = new.map_or(ptr::null(), ptr::from_ref);
    // SAFETY: the non-null arguments point to valid sigaction storage.
    let changed = unsafe { libc::sigaction(kind.as_raw_value(), new, &mut old) };
    assert_eq!(changed, 0);
    old
}

#[cfg(ruio_kqueue)]
#[test]
fn macos_rejects_nsig_and_faults_without_a_runtime() {
    for signum in [
        -1,
        0,
        32, // Darwin NSIG.
        libc::SIGILL,
        libc::SIGTRAP,
        libc::SIGABRT,
        libc::SIGEMT,
        libc::SIGFPE,
        libc::SIGSYS,
    ] {
        let err = signal(SignalKind::from_raw(signum)).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput, "signal {signum}");
    }
}
