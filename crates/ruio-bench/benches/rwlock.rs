//! Throughput and acquisition latency under task contention. One task per
//! Tokio worker; both implementations spend Tokio's cooperative budget.
//! Limit the CPUs, e.g. `taskset -c 0-3 cargo bench -p ruio-bench --bench rwlock`,
//! to change the worker count (at most 16). No I/O engine is involved.

use std::future::Future;
use std::hint::black_box;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::runtime::{Builder, Runtime};
use tokio::sync::Barrier;
use tokio::task::JoinSet;

const STEPS: usize = 100_000;
const RUNS: usize = 5;
// Coprime with the period of the mixed workload.
const SAMPLE_EVERY: usize = 127;

#[derive(Clone, Copy)]
struct Load {
    workers: usize,
    write_every: usize, // zero for reads only
    yield_in_write: bool,
}

struct Worker {
    start: Instant,
    end: Instant,
    waits: Vec<Duration>,
}

#[derive(Clone, Copy, Default)]
struct Sample {
    rate: f64,
    p99_us: f64,
    max_us: f64,
}

async fn measure<F: Future<Output = Worker> + Send + 'static>(
    workers: usize,
    task: impl Fn(usize, Arc<Barrier>) -> F,
) -> Sample {
    let gate = Arc::new(Barrier::new(workers));
    let mut tasks = JoinSet::new();
    for id in 0..workers {
        tasks.spawn(task(id, gate.clone()));
    }
    let mut runs = tasks.join_all().await.into_iter();
    let Worker {
        mut start,
        mut end,
        mut waits,
    } = runs.next().expect("at least one worker");
    for run in runs {
        start = start.min(run.start);
        end = end.max(run.end);
        waits.extend(run.waits);
    }
    waits.sort_unstable();
    let us = |d: Duration| d.as_secs_f64() * 1e6;
    Sample {
        rate: (workers * STEPS) as f64 / (end - start).as_secs_f64(),
        p99_us: us(waits[(99 * waits.len()).div_ceil(100) - 1]),
        max_us: us(*waits.last().expect("each worker sampled acquisitions")),
    }
}

// No dynamic dispatch in the hot loop. Only construction and the concrete
// guard types differ between the three runs.
macro_rules! bench {
    ($lock:expr) => {
        |rt, load| {
            let lock = Arc::new($lock);
            let sample = rt.block_on(measure(load.workers, |id, gate| {
                let lock = lock.clone();
                async move {
                    let mut waits = Vec::with_capacity(STEPS.div_ceil(SAMPLE_EVERY));
                    gate.wait().await;
                    let start = Instant::now();
                    for step in id..id + STEPS {
                        let timer = step.is_multiple_of(SAMPLE_EVERY).then(Instant::now);
                        let wait = if load.write_every != 0 && step.is_multiple_of(load.write_every)
                        {
                            let mut guard = lock.write().await;
                            let wait = timer.map(|t| t.elapsed());
                            *guard += 1;
                            if load.yield_in_write {
                                tokio::task::yield_now().await;
                            }
                            wait
                        } else {
                            let guard = lock.read().await;
                            let wait = timer.map(|t| t.elapsed());
                            black_box(*guard);
                            wait
                        };
                        if let Some(wait) = wait {
                            waits.push(wait);
                        }
                    }
                    Worker {
                        start,
                        end: Instant::now(),
                        waits,
                    }
                }
            }));
            // Each nonzero write period divides STEPS exactly.
            assert_eq!(
                *lock.try_read().unwrap(),
                load.workers * STEPS.checked_div(load.write_every).unwrap_or(0)
            );
            sample
        }
    };
}

type Bench = fn(&Runtime, Load) -> Sample;
const LOCKS: [(&str, Bench); 3] = [
    ("Tokio", bench!(tokio::sync::RwLock::new(0))),
    ("ruio FIFO", bench!(ruio_sync::RwLock::new(0))),
    (
        "ruio adaptive",
        bench!(ruio_sync::RwLock::new(0).with_adaptive_handoff()),
    ),
];

fn main() -> io::Result<()> {
    if !std::env::args().any(|arg| arg == "--bench") {
        return Ok(());
    }
    let workers = std::thread::available_parallelism()?.get().min(16);
    let rt = Builder::new_multi_thread()
        .worker_threads(workers)
        .build()?;
    println!(
        "{workers} workers; medians of {RUNS} runs; acquisition waits sampled 1/{SAMPLE_EVERY}"
    );
    println!(
        "{:20} {:14} {:>10} {:>10} {:>12}",
        "workload", "lock", "M ops/s", "p99 us", "max us"
    );
    for (name, write_every, yield_in_write) in [
        ("reads", 0, false),
        ("10% writes", 10, false),
        ("writes", 1, false),
        ("writes across yield", 1, true),
    ] {
        let load = Load {
            workers,
            write_every,
            yield_in_write,
        };
        let mut samples = [[Sample::default(); RUNS]; LOCKS.len()];
        // Discard one warmup per implementation and rotate measurement order.
        for round in 0..=RUNS {
            for offset in 0..LOCKS.len() {
                let i = (round + offset) % LOCKS.len();
                let sample = LOCKS[i].1(&rt, load);
                if round != 0 {
                    samples[i][round - 1] = sample;
                }
            }
        }
        for ((label, _), runs) in LOCKS.into_iter().zip(samples) {
            let median = |field: fn(Sample) -> f64| {
                let mut values = runs.map(field);
                values.sort_unstable_by(f64::total_cmp);
                values[RUNS / 2]
            };
            println!(
                "{name:20} {label:14} {:10.2} {:10.2} {:12.2}",
                median(|s| s.rate) / 1e6,
                median(|s| s.p99_us),
                median(|s| s.max_us)
            );
        }
    }
    Ok(())
}
