//! The I/O part of a source-tree scan: one reading thread with its own
//! ring, up to eight files at once, with a 64 KiB first read. The walk,
//! page eviction and regex matching are not part of the measurement.

use std::cell::Cell;
use std::io;
use std::mem;
use std::path::{Path, PathBuf};
use std::time::Instant;

use futures_util::future::try_join_all;
use ruio::uring::ops::{OpenAt, OpenPath, Read};
use ruio::uring::{Descriptor, DirectFd, Driver};

use super::{Device, Load, MIB, SECTOR, Tree};
use crate::median;

const BATCH: usize = 8;
const CHUNK: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Slots {
    Fresh,
    Reuse,
}

#[derive(Clone, Copy, Debug)]
enum Window {
    Batch,
    Rolling,
}

/// One read buffer per concurrent file, optionally also a pathname buffer.
/// Both slot policies use the same buffers.
struct Lane {
    buf: Vec<u8>,
    names: Option<OpenPath>,
    slot: Option<DirectFd>,
}

impl Lane {
    /// Claim a path before awaiting any I/O. Only these lanes draw from
    /// `pending`, on one thread, and each finishes its file before claiming
    /// another.
    async fn drain(
        &mut self,
        driver: &Driver,
        slots: Slots,
        pending: &Cell<&[(PathBuf, u64)]>,
    ) -> Result<(), String> {
        while let Some(((path, size), rest)) = pending.get().split_first() {
            pending.set(rest);
            let bytes = self
                .read(driver, slots, path)
                .await
                .map_err(|err| format!("reading {}: {err}", path.display()))?;
            if bytes != *size {
                return Err(format!(
                    "{}: expected {size} bytes, read {bytes}",
                    path.display()
                ));
            }
        }
        Ok(())
    }

    async fn read(&mut self, driver: &Driver, slots: Slots, path: &Path) -> io::Result<u64> {
        let open = match &mut self.names {
            Some(names) => names.open(path),
            None => OpenAt::new(path),
        }?;
        let buf = mem::take(&mut self.buf);
        let (result, mut buf) = if let Some(slot) = self.slot.take() {
            open.replace_and_read(slot, buf).await
        } else {
            let Descriptor::Direct(slot) = driver.op(open.direct(driver)).await? else {
                return Err(io::Error::other("direct open returned a plain descriptor"));
            };
            let (read, buf) = driver.op(Read::at(slot.fd(), buf, 0)).await;
            (read.map(|n| (slot, n)), buf)
        };
        let (slot, mut n) = result?;
        let mut bytes = n as u64;
        while n == buf.capacity() {
            let (read, back) = driver.op(Read::at(slot.fd(), buf, bytes)).await;
            buf = back;
            n = read?;
            bytes += n as u64;
        }
        self.buf = buf;
        if slots == Slots::Reuse {
            self.slot = Some(slot);
        }
        Ok(bytes)
    }
}

/// Reads every file on a prewalked, immutable regular-file tree. Flush
/// the last batch's closes before stopping the clock or sampling the ring.
fn measure(
    runtime: &ruio::Runtime,
    tree: &Tree,
    device: &Device,
    slots: Slots,
    window: Window,
    reuse_paths: bool,
) -> Result<Sample, String> {
    let mut lanes = [(); BATCH].map(|()| Lane {
        buf: Vec::with_capacity(CHUNK),
        names: reuse_paths.then(OpenPath::new),
        slot: None,
    });
    let driver = runtime.driver();
    let sectors = device.counters()?.sectors;
    let before = driver.stats();
    let start = Instant::now();
    runtime.block_on(async {
        let group = match window {
            Window::Batch => BATCH,
            Window::Rolling => tree.files.len(),
        };
        for paths in tree.files.chunks(group) {
            let pending = Cell::new(paths);
            let reads = lanes
                .iter_mut()
                .take(paths.len())
                .map(|lane| lane.drain(driver, slots, &pending));
            try_join_all(reads).await?;
        }
        Ok::<_, String>(())
    })?;
    drop(lanes);
    driver
        .submit()
        .map_err(|err| format!("submitting closes: {err}"))?;
    let ms = start.elapsed().as_secs_f64() * 1e3;
    let after = driver.stats();
    let files = tree.files.len() as f64;
    Ok(Sample {
        ms,
        ops: (after.operations - before.operations) as f64 / files,
        sqes: (after.submitted - before.submitted) as f64 / files,
        enters: (after.enters - before.enters) as f64 / files,
        device_mib: device.counters()?.sectors.wrapping_sub(sectors) as f64 * SECTOR / MIB,
    })
}

struct Sample {
    ms: f64,
    ops: f64,
    sqes: f64,
    enters: f64,
    device_mib: f64,
}

impl Sample {
    fn median(samples: &[Self]) -> Self {
        let of = |f: fn(&Self) -> f64| median(samples.iter().map(f));
        Self {
            ms: of(|s| s.ms),
            ops: of(|s| s.ops),
            sqes: of(|s| s.sqes),
            enters: of(|s| s.enters),
            device_mib: of(|s| s.device_mib),
        }
    }

    fn print(&self, run: &str, slots: Slots, window: Window, cache: &str, files: usize) {
        println!(
            "| {run} | {slots:?} | {window:?} | {cache} | {:.3} | {:.3} | {:.3} | {:.2} | {:.3} | {:.0} |",
            self.ops,
            self.sqes,
            self.enters,
            self.device_mib,
            self.ms,
            files as f64 * 1e3 / self.ms
        );
    }
}

pub(crate) fn run(load: &Load, reuse_paths: bool) -> Result<(), String> {
    let (tree, device) = load.prepare()?;
    let runtime = ruio::Runtime::builder()
        .files(BATCH as u32)
        .build()
        .map_err(|err| format!("starting the runtime: {err}"))?;
    let files = tree.files.len();
    let names = if reuse_paths { "per lane" } else { "per file" };
    println!(
        "{files} files under {}, {:.2} MiB on {}, CPU {}, up to {BATCH} concurrent files, {} KiB reads, \
         pathname storage {names}. \
         Cold evicts file data (not metadata); warm immediately repeats the scan. \
         Device MiB includes other traffic.",
        load.dir.display(),
        tree.bytes as f64 / MIB,
        device.name,
        load.cpu,
        CHUNK / 1024
    );
    println!(
        "| run | slots | window | cache | open+read ops/file | SQEs/file | enters/file | device MiB | ms | files/s |"
    );
    println!("|---:|---|---|---|---:|---:|---:|---:|---:|---:|");
    let mut readers = [
        (Slots::Fresh, Window::Batch),
        (Slots::Reuse, Window::Batch),
        (Slots::Fresh, Window::Rolling),
        (Slots::Reuse, Window::Rolling),
    ]
    .map(|(slots, window)| (slots, window, [Vec::new(), Vec::new()]));
    let caches = ["cold", "warm"];
    for round in 1..=load.runs {
        let round = round.to_string();
        for (slots, window, pair) in &mut readers {
            tree.evict()?;
            for (cache, runs) in caches.into_iter().zip(pair) {
                let sample = measure(&runtime, &tree, &device, *slots, *window, reuse_paths)?;
                sample.print(&round, *slots, *window, cache, files);
                runs.push(sample);
            }
        }
        readers.rotate_left(1);
    }
    for (slots, window, pair) in readers {
        for (cache, runs) in caches.into_iter().zip(pair) {
            Sample::median(&runs).print("median", slots, window, cache, files);
        }
    }
    Ok(())
}
