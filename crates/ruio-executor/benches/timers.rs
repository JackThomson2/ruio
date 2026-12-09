//! Timer management costs, not timer precision. Run with
//! `cargo bench -p ruio-executor --bench timers` on any executor engine.

use std::future::{Future, poll_fn};
use std::hint::black_box;
use std::pin::Pin;
use std::sync::mpsc;
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use ruio_executor::sync::oneshot;
use ruio_executor::{Handle, Runtime, time, yield_now};

const BATCH: usize = 128;
const BATCHES: usize = 1024;

fn measure(label: &str, mut run: impl FnMut()) {
    run();
    let mut samples = [Duration::ZERO; 7];
    for sample in &mut samples {
        let start = Instant::now();
        run();
        *sample = start.elapsed();
    }
    samples.sort_unstable();
    let ns = samples[samples.len() / 2].as_secs_f64() * 1e9;
    println!("{label}: {:.1} ns/op", ns / (BATCH * BATCHES) as f64);
}

fn deadlines() -> [Instant; 2] {
    let first = Instant::now() + Duration::from_secs(3600);
    [first, first + Duration::from_secs(60)]
}

fn local(owner: &Runtime) {
    owner.block_on(async {
        let due = deadlines();
        let mut timers = Vec::from_iter((0..BATCH).map(|_| time::sleep_until(due[0])));
        for batch in 0..BATCHES {
            poll_fn(|cx| {
                for sleep in &mut timers {
                    sleep.reset(due[batch % 2]);
                    assert!(black_box(Pin::new(sleep).poll(cx)).is_pending());
                }
                Poll::Ready(())
            })
            .await;
            yield_now().await;
        }
    });
}

/// One externally polled sleep reset and re-armed repeatedly. The fence
/// includes owner turns, so this does not just time filling an unbounded queue.
fn reset_batches(handle: &Handle, mut fence: impl FnMut()) {
    let due = deadlines();
    let mut cx = Context::from_waker(Waker::noop());
    let mut sleep = handle.sleep_until(due[0]);
    for _ in 0..BATCHES {
        for i in 0..BATCH {
            sleep.reset(due[i % 2]);
            assert!(black_box(Pin::new(&mut sleep).poll(&mut cx)).is_pending());
        }
        fence();
    }
    drop(sleep);
    fence();
}

/// Distinct sleeps, all installed before cancellation. Reusing one sleep's
/// registration must not hide regressions for one-shot callers.
fn fresh_batches(owner: &Runtime, handle: &Handle) {
    let due = deadlines();
    let mut timers = Vec::with_capacity(BATCH);
    let mut cx = Context::from_waker(Waker::noop());
    for batch in 0..BATCHES {
        for _ in 0..BATCH {
            let mut sleep = handle.sleep_until(due[batch % 2]);
            assert!(black_box(Pin::new(&mut sleep).poll(&mut cx)).is_pending());
            timers.push(sleep);
        }
        owner.block_on(handle.spawn(async {})).unwrap();
        timers.clear();
        owner.block_on(handle.spawn(async {})).unwrap();
    }
}

/// No runnable peer or I/O in the measured part: a ring entry here is a
/// wait for the postponed sleep. An obsolete arm costs another wait.
#[cfg(ruio_uring)]
fn idle_after_reset() {
    const NAPS: usize = 16;
    let owner = Runtime::new().expect("create idle runtime");
    let waits = owner.block_on(async {
        let mut waits = 0;
        for _ in 0..NAPS {
            let mut nap = time::sleep(Duration::from_millis(10));
            poll_fn(|cx| {
                assert!(Pin::new(&mut nap).poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            // Let the engine see the first arm before the next event
            // extends the connection's idle timeout.
            yield_now().await;
            nap.reset(Instant::now() + Duration::from_millis(25));
            let before = owner.driver().stats().enters;
            nap.await;
            waits += owner.driver().stats().enters - before;
        }
        waits
    });
    println!("idle after reset: {waits} ring waits for {NAPS} sleeps");
}

fn main() {
    if !std::env::args().any(|arg| arg == "--bench") {
        return;
    }
    let owner = Runtime::new().expect("create timer runtime");
    let handle = owner.handle();
    println!("Median of 7 runs, {BATCH} operations per batch; lower is better.");
    measure("local reset + poll", || local(&owner));
    measure("remote fresh arm + retire", || {
        fresh_batches(&owner, &handle)
    });
    measure("remote reset + poll, batched owner", || {
        reset_batches(&handle, || owner.block_on(handle.spawn(async {})).unwrap())
    });

    thread::scope(|scope| {
        let (send, receive) = mpsc::sync_channel(1);
        let (stop, stopped) = oneshot::channel::<()>();
        scope.spawn(move || {
            let runtime = Runtime::new().expect("create remote timer runtime");
            send.send(runtime.handle()).unwrap();
            let _ = runtime.block_on(stopped);
        });
        let handle = receive.recv().unwrap();
        let (ack, fence) = mpsc::sync_channel(1);
        measure("remote reset + poll, concurrent owner", || {
            reset_batches(&handle, || {
                let ack = ack.clone();
                let _detached = handle.spawn(async move { ack.send(()).unwrap() });
                fence.recv().unwrap();
            });
        });
        drop(stop);
    });
    #[cfg(ruio_uring)]
    idle_after_reset();
}
