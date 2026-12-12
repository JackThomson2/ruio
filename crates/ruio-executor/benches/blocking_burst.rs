//! Dispatch to a warm blocking pool after a quiet interval, and at sustained
//! load. Run with `cargo bench -p ruio-executor --bench blocking_burst`.

use std::error::Error;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use ruio_executor::{JoinError, Runtime, blocking::Pool, spawn};

const WARMUP: usize = 32;
const SAMPLES: usize = 1024;
const QUIET: Duration = Duration::from_micros(250);
const JOBS: usize = 128 * SAMPLES;

async fn burst(pool: &Pool, width: usize, gate: &Arc<Barrier>) -> Result<[Duration; 2], JoinError> {
    let before = Instant::now();
    let jobs = pool.spawn_batch((0..width).map(|_| {
        let gate = Arc::clone(gate);
        move || {
            let started = Instant::now();
            // Every job needs a distinct worker. A worker draining several
            // no-ops would not measure how long it takes its peers to wake.
            gate.wait();
            started
        }
    }));
    let issued = before.elapsed();
    let mut last = before;
    for job in jobs {
        last = last.max(job.await?);
    }
    Ok([issued, last - before])
}

fn percentiles(mut times: Vec<Duration>) -> [u128; 2] {
    times.sort_unstable();
    [times[times.len() / 2], times[times.len() * 99 / 100]].map(|t| t.as_nanos())
}

async fn measure(pool: &Pool, workers: usize, width: usize) -> Result<(), JoinError> {
    let gate = Arc::new(Barrier::new(width));
    let [mut submit, mut start] = std::array::from_fn(|_| Vec::with_capacity(SAMPLES));
    for i in 0..WARMUP + SAMPLES {
        // Outside both timers: let the previous burst's workers park.
        thread::sleep(QUIET);
        let [issued, last] = burst(pool, width, &gate).await?;
        if i >= WARMUP {
            submit.push(issued);
            start.push(last);
        }
    }
    let [s50, s99] = percentiles(submit);
    let [w50, w99] = percentiles(start);
    println!("{workers} workers, burst of {width}: submit {s50}/{s99}, last start {w50}/{w99} ns");
    Ok(())
}

/// No quiet interval or barrier: any worker can run as many jobs as it takes.
async fn batches(pool: &Pool, count: usize, size: usize) -> Result<(), JoinError> {
    for _ in 0..count {
        for job in pool.spawn_batch(std::iter::repeat_n(|| (), size)) {
            job.await?;
        }
    }
    Ok(())
}

async fn run() -> Result<(), JoinError> {
    println!("{SAMPLES} bursts per case after {QUIET:?} quiet, p50/p99");
    for workers in [4, 16] {
        let pool = Pool::builder().threads(workers).build();
        burst(&pool, workers, &Arc::new(Barrier::new(workers))).await?;
        for width in [1, workers / 2, workers] {
            measure(&pool, workers, width).await?;
        }
        // Join after one submission chunk or after many, keeping the
        // total number of timed jobs the same.
        for size in [128, 4096] {
            let count = JOBS / size;
            batches(&pool, WARMUP, size).await?;
            let start = Instant::now();
            batches(&pool, count, size).await?;
            let rate = (count * size) as f64 / start.elapsed().as_secs_f64();
            println!("{workers} workers, back-to-back batches of {size}: {rate:.0} jobs/s");
        }
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    if std::env::args().any(|arg| arg == "--bench") {
        Runtime::new()?.block_on(async { spawn(run()).await })??;
    }
    Ok(())
}
