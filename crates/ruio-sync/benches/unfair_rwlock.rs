//! Run `cargo bench -p ruio-sync --bench unfair_rwlock` on an idle machine.
//! Each worker does an equal share of a fixed number of operations: all
//! reads, all writes, or `mixed`, one write in sixteen. The metric is wall
//! time per operation across all workers, not wait latency. `held` and
//! `long` are the mixed workload with pauses inside either guard, a few
//! and many.

#[cfg(not(target_family = "wasm"))]
mod harness;

fn main() {
    #[cfg(not(target_family = "wasm"))]
    native::run();
}

#[cfg(not(target_family = "wasm"))]
mod native {
    use std::hint::{black_box, spin_loop};
    use std::sync::RwLock;

    use ruio_sync::UnfairRwLock;

    use crate::harness::{Isolated, RUNS, SAMPLES, medians};

    /// `write_every` is the period of the writes among a worker's
    /// operations, or zero for none.
    fn compare(name: &str, threads: usize, operations: usize, write_every: usize, held: usize) {
        let ruio = Isolated(UnfairRwLock::new(0));
        let std = Isolated(RwLock::new(0));
        let lot = Isolated(parking_lot::RwLock::new(0));
        let writes = |index: usize| write_every != 0 && index.is_multiple_of(write_every);
        let hold = || {
            for _ in 0..held {
                spin_loop();
            }
        };
        let read = |count: &usize| {
            black_box(*count);
            hold();
        };
        let write = |count: &mut usize| {
            *count += 1;
            hold();
        };

        let [ruio_ns, std_ns, lot_ns] = medians(
            threads,
            operations,
            0,
            |index| {
                if writes(index) {
                    write(&mut ruio.0.write());
                } else {
                    read(&ruio.0.read());
                }
            },
            |index| {
                if writes(index) {
                    write(&mut std.0.write().unwrap());
                } else {
                    read(&std.0.read().unwrap());
                }
            },
            |index| {
                if writes(index) {
                    write(&mut lot.0.write());
                } else {
                    read(&lot.0.read());
                }
            },
        );
        let written = (0..operations / threads)
            .filter(|&index| writes(index))
            .count();
        let expected = written * threads * RUNS;
        assert_eq!(ruio.0.into_inner(), expected);
        assert_eq!(std.0.into_inner().unwrap(), expected);
        assert_eq!(lot.0.into_inner(), expected);

        println!("{name:<10} {threads:>7} {ruio_ns:>10.2} {std_ns:>10.2} {lot_ns:>12.2}");
    }

    pub(super) fn run() {
        println!("Median ns/op over {SAMPLES} samples, lower is better");
        println!("workload   threads       ruio        std  parking_lot");
        for threads in [1, 2, 4, 8, 16] {
            compare("read", threads, 1_000_000, 0, 0);
            compare("write", threads, 1_000_000, 1, 0);
            compare("mixed", threads, 1_000_000, 16, 0);
            if threads > 1 {
                compare("held", threads, 100_000, 16, 8);
                compare("long", threads, 4_000, 16, 256);
            }
        }
    }
}
