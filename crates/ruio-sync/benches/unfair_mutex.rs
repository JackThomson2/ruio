//! Run `cargo bench -p ruio-sync --bench unfair_mutex` on an idle machine.
//! Each worker does an equal share of a fixed number of increments. The
//! metric is wall time per increment across all workers, not wait latency.
//! `held` and `spaced` put the same pauses inside and outside the guard.

fn main() {
    #[cfg(not(target_family = "wasm"))]
    native::run();
}

#[cfg(not(target_family = "wasm"))]
mod native {
    use std::hint::spin_loop;
    use std::sync::{Barrier, Mutex};
    use std::thread;
    use std::time::Instant;

    use ruio_sync::UnfairMutex;

    const SAMPLES: usize = 9;

    // Keep each counter and its lock off the other locks' cache lines.
    #[repr(align(128))]
    struct Isolated<T>(T);

    fn sample(
        threads: usize,
        operations: usize,
        spaced: usize,
        increment: impl Fn() + Sync,
    ) -> f64 {
        let start = Barrier::new(threads);
        let worker = || {
            start.wait();
            let begin = Instant::now();
            for _ in 0..operations / threads {
                increment();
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

    fn compare(name: &str, threads: usize, operations: usize, held: usize, spaced: usize) {
        assert!(operations.is_multiple_of(threads));
        let ruio = Isolated(UnfairMutex::new(0));
        let std = Isolated(Mutex::new(0));
        let lot = Isolated(parking_lot::Mutex::new(0));
        let update = |count: &mut usize| {
            *count += 1;
            for _ in 0..held {
                spin_loop();
            }
        };

        // Discard one warmup per lock and rotate which implementation goes first.
        let mut times = [[0.0; SAMPLES]; 3];
        for round in 0..=SAMPLES {
            for offset in 0..3 {
                let index = (round + offset) % 3;
                let ns = match index {
                    0 => sample(threads, operations, spaced, || update(&mut ruio.0.lock())),
                    1 => sample(threads, operations, spaced, || {
                        update(&mut std.0.lock().unwrap())
                    }),
                    _ => sample(threads, operations, spaced, || update(&mut lot.0.lock())),
                };
                if round != 0 {
                    times[index][round - 1] = ns;
                }
            }
        }
        let expected = operations * (SAMPLES + 1);
        assert_eq!(ruio.0.into_inner(), expected);
        assert_eq!(std.0.into_inner().unwrap(), expected);
        assert_eq!(lot.0.into_inner(), expected);

        let [ruio, std, lot] = times.map(|mut values| {
            values.sort_unstable_by(f64::total_cmp);
            values[SAMPLES / 2]
        });
        println!("{name:<10} {threads:>7} {ruio:>10.2} {std:>10.2} {lot:>12.2}");
    }

    pub(super) fn run() {
        println!("Median ns/op over {SAMPLES} samples, lower is better");
        println!("workload   threads       ruio        std  parking_lot");
        for threads in [1, 2, 4, 8, 16] {
            compare("counter", threads, 1_000_000, 0, 0);
            if threads > 1 {
                compare("held", threads, 100_000, 8, 0);
                compare("spaced", threads, 100_000, 0, 8);
                compare("long", threads, 4_000, 256, 0);
            }
        }
    }
}
