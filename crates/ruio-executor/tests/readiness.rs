//! Descriptor readiness and executor timers on the engines whose
//! descriptors are waited for to be ready: kqueue's and epoll's.
#![cfg(any(ruio_kqueue, ruio_epoll))]

use std::io::{Read, Write};
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

#[cfg(ruio_epoll)]
use ruio_epoll::Handle;
use ruio_executor::{Builder, Runtime, spawn, time::sleep};
#[cfg(ruio_kqueue)]
use ruio_kqueue::Handle;

#[test]
fn timer_driven_write_wakes_readable_socket() {
    // Bound the test independently of the engine and timer under test.
    let (done, finished) = mpsc::channel();
    let worker = thread::spawn(move || {
        let runtime = Runtime::new().unwrap();
        runtime.block_on(async {
            let (mut reader, mut writer) = UnixStream::pair().unwrap();
            reader.set_nonblocking(true).unwrap();
            writer.set_nonblocking(true).unwrap();
            let reg = Handle::current().unwrap().register(reader.as_fd()).unwrap();
            let task = spawn(async move {
                sleep(Duration::from_millis(10)).await;
                writer.write_all(b"x").unwrap();
            });
            reg.readable().await.unwrap();
            let mut byte = [0];
            reader.read_exact(&mut byte).unwrap();
            assert_eq!(&byte, b"x");
            task.await.unwrap();
        });
        assert!(Handle::current().is_none());
        drop(runtime);
        done.send(()).unwrap();
    });
    finished.recv_timeout(Duration::from_secs(5)).unwrap();
    worker.join().unwrap();
}

/// The time the calling thread has run.
fn thread_cpu() -> Duration {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: the clock is the calling thread's, and `now` is writable.
    let read = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut now) };
    assert_eq!(read, 0);
    Duration::new(
        now.tv_sec.try_into().unwrap(),
        now.tv_nsec.try_into().unwrap(),
    )
}

/// How long a runtime built with a spin budget of a second ran, and how
/// long it took, to sleep twenty times for 2 ms.
fn sleeps_with_a_spin_budget() -> (Duration, Duration) {
    let runtime = Builder::new().spin(Duration::from_secs(1)).build().unwrap();
    runtime.block_on(async {
        let (cpu, wall) = (thread_cpu(), Instant::now());
        for _ in 0..20 {
            sleep(Duration::from_millis(2)).await;
        }
        (thread_cpu() - cpu, wall.elapsed())
    })
}

/// Each look for work on kqueue is a system call, so a runtime parks at
/// once, whatever spin budget it was built with.
#[cfg(ruio_kqueue)]
#[test]
fn a_spin_budget_does_not_keep_the_thread_polling() {
    let (cpu, wall) = sleeps_with_a_spin_budget();
    assert!(cpu < wall / 10, "{cpu:?} of CPU in {wall:?}");
}

/// Each look for work on epoll is a system call too, but one that costs
/// less than the wake it saves, so a runtime spins as it was built to.
#[cfg(ruio_epoll)]
#[test]
fn a_spin_budget_keeps_the_thread_polling() {
    let (cpu, wall) = sleeps_with_a_spin_budget();
    assert!(cpu > wall / 4, "{cpu:?} of CPU in {wall:?}");
}
