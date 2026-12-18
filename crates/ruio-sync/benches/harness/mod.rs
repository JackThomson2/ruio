//! What the lock benchmarks share: how a workload is timed, and how the
//! three implementations take turns at it.

use std::hint::spin_loop;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

pub(crate) const SAMPLES: usize = 9;
/// Times each implementation runs a workload: the samples and a warmup.
pub(crate) const RUNS: usize = SAMPLES + 1;

// Keep each counter and its lock off the other locks' cache lines.
#[repr(align(128))]
pub(crate) struct Isolated<T>(pub(crate) T);

/// Wall time per operation across all workers, each of which calls
/// `operation` with the index of the call for an equal share of
/// `operations` and pauses `spaced` times after each.
fn sample(
    threads: usize,
    operations: usize,
    spaced: usize,
    operation: impl Fn(usize) + Sync,
) -> f64 {
    let start = Barrier::new(threads);
    let worker = || {
        start.wait();
        let begin = Instant::now();
        for index in 0..operations / threads {
            operation(index);
            for _ in 0..spaced {
                spin_loop();
            }
        }
        (begin, Instant::now())
    };

    // Include the slowest worker, but not thread creation or joining.
    thread::scope(|scope| {
        let peers: Vec<_> = (1..threads).map(|_| scope.spawn(worker)).collect();
        let (mut first, mut last) = worker();
        for peer in peers {
            let (begin, end) = peer.join().unwrap();
            first = first.min(begin);
            last = last.max(end);
        }
        (last - first).as_nanos() as f64 / operations as f64
    })
}

/// Median ns per operation of each implementation's `RUNS` at a workload,
/// in the order given.
pub(crate) fn medians(
    threads: usize,
    operations: usize,
    spaced: usize,
    ruio: impl Fn(usize) + Sync,
    std: impl Fn(usize) + Sync,
    lot: impl Fn(usize) + Sync,
) -> [f64; 3] {
    assert!(operations.is_multiple_of(threads));

    // Discard one warmup per lock and rotate which implementation goes first.
    let mut times = [[0.0; SAMPLES]; 3];
    for round in 0..RUNS {
        for offset in 0..3 {
            let index = (round + offset) % 3;
            let ns = match index {
                0 => sample(threads, operations, spaced, &ruio),
                1 => sample(threads, operations, spaced, &std),
                _ => sample(threads, operations, spaced, &lot),
            };
            if round != 0 {
                times[index][round - 1] = ns;
            }
        }
    }
    times.map(|mut values| {
        values.sort_unstable_by(f64::total_cmp);
        values[SAMPLES / 2]
    })
}
