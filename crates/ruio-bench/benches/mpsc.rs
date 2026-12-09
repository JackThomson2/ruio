//! Lossless MPSC fan-in, including draining the queue. Each producer drives
//! its sends on its own OS thread; the caller drives the one receiver. Both
//! channels use Tokio's cooperative budget and the same thread wakers.
//! Use e.g. `taskset -c 0-4 cargo bench --locked -p ruio-bench --bench mpsc`.

use std::future::Future;
use std::io;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

use ruio_sync::mpsc as ruio_mpsc;
use tokio::runtime::{Builder, Handle};
use tokio::sync::mpsc as tokio_mpsc;

const ITEMS: u32 = 262_144;
const BATCH: usize = 64;
const RUNS: usize = 5;
type Message = (u32, u32);

async fn drain(producers: usize, mut receive: impl AsyncFnMut(&mut Vec<Message>) -> usize) {
    let mut next = vec![0; producers];
    let mut buffer = Vec::with_capacity(BATCH);
    while receive(&mut buffer).await != 0 {
        for (id, seq) in buffer.drain(..) {
            let expected = &mut next[id as usize];
            assert_eq!(seq, *expected, "producer's messages out of order");
            *expected += 1;
        }
    }
    assert!(next.iter().all(|&count| count == ITEMS), "missing messages");
}

// Time from the first participant through the gate to the receiver observing
// EOF. Thread creation, channel allocation and joins are outside the interval.
fn fan_in<T: Clone + Send, F: Future<Output = ()>>(
    runtime: &Handle,
    producers: usize,
    tx: T,
    send: impl Fn(T, usize) -> F + Sync,
    receive: impl Future<Output = ()>,
) -> f64 {
    let gate = Barrier::new(producers + 1);
    thread::scope(|scope| {
        let writers: Vec<_> = (0..producers)
            .map(|id| {
                let (tx, gate, send) = (tx.clone(), &gate, &send);
                scope.spawn(move || {
                    gate.wait();
                    let start = Instant::now();
                    runtime.block_on(send(tx, id));
                    start
                })
            })
            .collect();
        drop(tx);
        gate.wait();
        let mut start = Instant::now();
        runtime.block_on(receive);
        let end = Instant::now();
        for writer in writers {
            start = start.min(writer.join().expect("producer panicked"));
        }
        producers as f64 * f64::from(ITEMS) / (end - start).as_secs_f64()
    })
}

macro_rules! workload {
    ($channel:expr, |$tx:ident, $item:ident| $send:expr) => {
        |runtime, producers| {
            let (tx, mut rx) = $channel;
            fan_in(
                runtime,
                producers,
                tx,
                |$tx, id| async move {
                    for seq in 0..ITEMS {
                        let $item = (id as u32, seq);
                        $send.unwrap();
                    }
                },
                drain(producers, async move |buf| rx.recv_many(buf, BATCH).await),
            )
        }
    };
}

type Bench = fn(&Handle, usize) -> f64;
const CASES: [(&str, [Bench; 2]); 2] = [
    (
        "bounded 64",
        [
            workload!(tokio_mpsc::channel(64), |tx, item| tx.send(item).await),
            workload!(ruio_mpsc::channel(64), |tx, item| tx.send(item).await),
        ],
    ),
    (
        "unbounded",
        [
            workload!(tokio_mpsc::unbounded_channel(), |tx, item| tx.send(item)),
            workload!(ruio_mpsc::unbounded_channel(), |tx, item| tx.send(item)),
        ],
    ),
];

fn main() -> io::Result<()> {
    if !std::env::args().any(|arg| arg == "--bench") {
        return Ok(());
    }
    let rt = Builder::new_current_thread().build()?;
    println!("M messages received/s; median of {RUNS} runs; {ITEMS} per producer");
    println!("channel     producers     tokio      ruio");
    for producers in [1, 4] {
        for (name, run) in CASES {
            let mut samples = [[0.0; RUNS]; 2];
            for round in 0..=RUNS {
                for offset in 0..2 {
                    let i = (round + offset) % 2;
                    let rate = run[i](rt.handle(), producers);
                    if round != 0 {
                        samples[i][round - 1] = rate;
                    }
                }
            }
            let [tokio, ruio] = samples.map(|mut rates| {
                rates.sort_unstable_by(f64::total_cmp);
                rates[RUNS / 2] / 1e6
            });
            println!("{name:10} {producers:10} {tokio:9.2} {ruio:9.2}");
        }
    }
    Ok(())
}
