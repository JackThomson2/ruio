//! Both legs of a `Handle::spawn` round trip. On Linux, select two physical
//! cores with `taskset -c 2,4 cargo bench -p ruio-executor --bench cross_worker`.

use std::hint;
use std::io;
use std::time::{Duration, Instant};

use ruio_executor::{Cores, Handle, handle_of, spawn, yield_now};

const WARMUP: usize = 1_024;
const SAMPLES: usize = 32_768;

/// One other runnable task, with a little work between yields. It stays
/// runnable until the worker shuts down; the default idle worker can park.
async fn background() {
    loop {
        for _ in 0..16 {
            hint::spin_loop();
        }
        yield_now().await;
    }
}

async fn sample(target: Handle) -> [Vec<Duration>; 2] {
    let mut submit = Vec::with_capacity(SAMPLES);
    let mut join = Vec::with_capacity(SAMPLES);
    for i in 0..WARMUP + SAMPLES {
        let start = Instant::now();
        // With no work in the future, its first poll is also its last.
        let mut task = target.spawn(async { Instant::now() });
        let polled = (&mut task).await.expect("remote task ran");
        let joined = Instant::now();
        if i >= WARMUP {
            submit.push(polled - start);
            join.push(joined - polled);
        }
    }
    [submit, join]
}

fn report(label: &str, leg: &str, mut samples: Vec<Duration>) {
    samples.sort_unstable();
    println!(
        "{label:12} {leg:16} {:6} ns p50  {:6} ns p99",
        samples[SAMPLES / 2].as_nanos(),
        samples[SAMPLES * 99 / 100].as_nanos(),
    );
}

fn main() -> io::Result<()> {
    if !std::env::args().any(|arg| arg == "--bench") {
        return Ok(());
    }
    let cores = Cores::first(2)?;
    println!(
        "Workers {:?}, {SAMPLES} handoffs per case",
        cores.cpu_list()
    );
    for (label, busy) in [
        ("idle", [false, false]),
        ("busy target", [false, true]),
        ("busy waiter", [true, false]),
        ("both busy", [true, true]),
    ] {
        cores.run(|core| async move {
            if busy[core.index()] {
                drop(spawn(background()));
            }
            if core.index() == 0 {
                // Await in an ordinary scheduled task, not the block_on root.
                let [submit, join] = spawn(sample(handle_of(1))).await.expect("waiter ran");
                report(label, "submit -> poll", submit);
                report(label, "poll -> joined", join);
            }
        })?;
    }
    Ok(())
}
