//! Run `cargo bench -p ruio-sync --bench unfair_mutex` on an idle machine.
//! Each worker does an equal share of a fixed number of increments. The
//! metric is wall time per increment across all workers, not wait latency.
//! `held` and `spaced` put the same pauses inside and outside the guard.

#[cfg(not(target_family = "wasm"))]
mod harness;

fn main() {
    #[cfg(not(target_family = "wasm"))]
    native::run();
}

#[cfg(not(target_family = "wasm"))]
mod native {
    use std::hint::spin_loop;
    use std::sync::Mutex;

    use ruio_sync::UnfairMutex;

    use crate::harness::{Isolated, RUNS, SAMPLES, medians};

    fn compare(name: &str, threads: usize, operations: usize, held: usize, spaced: usize) {
        let ruio = Isolated(UnfairMutex::new(0));
        let std = Isolated(Mutex::new(0));
        let lot = Isolated(parking_lot::Mutex::new(0));
        let update = |count: &mut usize| {
            *count += 1;
            for _ in 0..held {
                spin_loop();
            }
        };

        let [ruio_ns, std_ns, lot_ns] = medians(
            threads,
            operations,
            spaced,
            |_| update(&mut ruio.0.lock()),
            |_| update(&mut std.0.lock().unwrap()),
            |_| update(&mut lot.0.lock()),
        );
        let expected = operations * RUNS;
        assert_eq!(ruio.0.into_inner(), expected);
        assert_eq!(std.0.into_inner().unwrap(), expected);
        assert_eq!(lot.0.into_inner(), expected);

        println!("{name:<10} {threads:>7} {ruio_ns:>10.2} {std_ns:>10.2} {lot_ns:>12.2}");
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
