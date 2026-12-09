//! A short blocking job on an idle pool or alongside an in-memory scan.
//! Only the background scan varies its newline counter; the probe always
//! uses the slice iterator.
//! Run with `cargo bench -p ruio-executor --bench blocking_queue`.

use std::error::Error;
use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use ruio_executor::{JoinError, Runtime, blocking::Pool, spawn};

const WORKERS: usize = 2;
const SCAN_BYTES: usize = 8 * 1024 * 1024;
const PROBE_BYTES: usize = 1024;
const WARMUP: usize = 32;
const SAMPLES: usize = 1024;

type Counter = fn(&[u8]) -> usize;

fn iter_count(bytes: &[u8]) -> usize {
    bytes.iter().filter(|&&byte| byte == b'\n').count()
}

fn memchr_count(bytes: &[u8]) -> usize {
    memchr::memchr_iter(b'\n', bytes).count()
}

fn scan(bytes: &[u8], count: Counter) -> (Instant, Instant) {
    let start = Instant::now();
    black_box(count(bytes));
    (start, Instant::now())
}

fn report(leg: &str, mut times: Vec<Duration>) {
    if times.is_empty() {
        return;
    }
    times.sort_unstable();
    println!(
        "  {leg:18} {:8} ns p50  {:8} ns p99",
        times[times.len() / 2].as_nanos(),
        times[times.len() * 99 / 100].as_nanos(),
    );
}

async fn sample(
    label: &str,
    pool: &Pool,
    data: &Arc<[u8]>,
    shards: usize,
    count: Counter,
) -> Result<(), JoinError> {
    let gate = Arc::new(Barrier::new(shards + 1));
    let mut jobs = Vec::with_capacity(shards);
    let mut spans = Vec::with_capacity(shards);
    let [mut wait, mut service, mut resume, mut whole_scan] =
        std::array::from_fn(|_| Vec::with_capacity(SAMPLES));

    for i in 0..WARMUP + SAMPLES {
        for shard in 0..shards {
            let bytes = Arc::clone(data);
            let range = bytes.len() * shard / shards..bytes.len() * (shard + 1) / shards;
            let gate = Arc::clone(&gate);
            jobs.push(pool.spawn(move || {
                gate.wait();
                scan(&bytes[range], count)
            }));
        }
        // Each shard owns a worker before the probe is submitted. Neither
        // the scan nor the probe has to wait for the sampler after this.
        let bytes = Arc::clone(data);
        gate.wait();
        let submitted = Instant::now();
        let (start, finish) = pool
            .spawn(move || scan(&bytes[..PROBE_BYTES], iter_count))
            .await?;
        let resumed = Instant::now();

        // No scan work carries over to the next sample.
        spans.clear();
        for job in jobs.drain(..) {
            spans.push(job.await?);
        }
        // A descheduled submitter can miss the scan. That probe did not
        // arrive under the intended load.
        if i < WARMUP || spans.iter().any(|&(_, end)| end <= submitted) {
            continue;
        }
        wait.push(start - submitted);
        service.push(finish - start);
        resume.push(resumed - finish);
        if let Some((first, last)) = spans
            .iter()
            .copied()
            .reduce(|(first, last), (start, end)| (first.min(start), last.max(end)))
        {
            whole_scan.push(last - first);
        }
    }
    println!("{label}: {}/{SAMPLES} probes", wait.len());
    report("submit -> start", wait);
    report("probe body", service);
    report("finish -> resume", resume);
    report("whole scan", whole_scan);
    Ok(())
}

async fn run() -> Result<(), Box<dyn Error>> {
    let data: Arc<[u8]> = b"let value = 42;\n"
        .iter()
        .copied()
        .cycle()
        .take(SCAN_BYTES)
        .collect();
    if memchr_count(&data) != iter_count(&data) {
        return Err("newline counts disagree on the scan input".into());
    }
    let pool = Pool::builder().threads(WORKERS).build();
    println!(
        "{WORKERS} pool threads, {SCAN_BYTES} scan bytes, {PROBE_BYTES} probe bytes, \
         {WARMUP} warmups per case"
    );
    for (label, shards, count) in [
        ("idle", 0, iter_count as Counter),
        ("scan on both workers", WORKERS, iter_count),
        ("one worker left free", 1, iter_count),
        ("memchr on both workers", WORKERS, memchr_count),
        ("memchr, one worker left free", 1, memchr_count),
    ] {
        sample(label, &pool, &data, shards, count).await?;
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    if std::env::args().any(|arg| arg == "--bench") {
        // Resume a scheduled task, not the block_on root.
        Runtime::new()?.block_on(async { spawn(run()).await })??;
    }
    Ok(())
}
