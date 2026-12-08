//! Compares sequential reads of a cached regular file on native macOS.
//! Run with `cargo run --release --locked -p ruio --example scan_speed`.

#[cfg(ruio_kqueue)]
#[path = "speed/cpu.rs"]
mod cpu;

#[cfg(ruio_kqueue)]
mod timed {
    use std::fs;
    use std::future::Future;
    use std::io::{self, Write as _};
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    use ruio::buf::BufPool;
    use ruio::fs::{File, ReadStream};

    use super::cpu;

    const KIB: usize = 1024;
    const MIB: usize = 1024 * KIB;
    // Leave a short final read at either buffer size.
    const FILE_BYTES: usize = 128 * MIB + 13;
    const WARMUPS: usize = 2;
    const RUNS: usize = 4;

    struct Fixture(PathBuf);

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }

    #[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
    struct Scan {
        bytes: usize,
        checksum: u64,
    }

    impl Scan {
        fn consume(&mut self, data: &[u8]) -> io::Result<()> {
            self.bytes += data.len();
            if self.bytes > FILE_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "scan exceeded file size",
                ));
            }
            // A sum of bytes is independent of short-read boundaries. At most
            // 1 MiB is passed at a time, so the chunk-local sum fits in u32.
            self.checksum += u64::from(data.iter().map(|&byte| u32::from(byte)).sum::<u32>());
            Ok(())
        }
    }

    fn fixture() -> io::Result<(Fixture, Scan)> {
        let path = std::env::temp_dir().join(format!("ruio-scan-speed-{}", std::process::id()));
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let fixture = Fixture(path);
        let mut expected = Scan::default();
        let mut block = vec![0; MIB];
        let mut state = 0x6eed_0e9d_a4d9_4a4f_u64;
        while expected.bytes < FILE_BYTES {
            // Write every byte, with a reproducible pattern that varies
            // within and between blocks.
            for word in block.as_chunks_mut::<8>().0 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *word = state.to_le_bytes();
            }
            let len = block.len().min(FILE_BYTES - expected.bytes);
            let data = &block[..len];
            file.write_all(data)?;
            expected.consume(data)?;
        }
        Ok((fixture, expected))
    }

    async fn staged(file: &File, mut buf: Box<[u8]>) -> io::Result<(Scan, Box<[u8]>)> {
        let mut scan = Scan::default();
        loop {
            let (read, back) = file.read(buf).await;
            buf = back;
            match read {
                Ok(0) => return Ok((scan, buf)),
                Ok(n) => scan.consume(&buf[..n])?,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
    }

    async fn pooled(stream: &mut ReadStream<'_>) -> io::Result<Scan> {
        let mut scan = Scan::default();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            scan.consume(&chunk)?;
            // Return the lease before waiting for the next one.
            drop(chunk);
        }
        Ok(scan)
    }

    #[derive(Default)]
    struct Timing {
        wall: Duration,
        cpu: f64,
    }

    async fn time<T>(scan: impl Future<Output = io::Result<T>>) -> io::Result<(T, Timing)> {
        let started = cpu::seconds()?;
        let start = Instant::now();
        let result = scan.await?;
        let wall = start.elapsed();
        let cpu = cpu::seconds()? - started;
        Ok((result, Timing { wall, cpu }))
    }

    #[derive(Clone, Copy, Debug)]
    enum Method {
        Staged,
        Pooled,
    }

    async fn measure(
        method: Method,
        path: &Path,
        pool: &BufPool,
        expected: Scan,
    ) -> io::Result<Timing> {
        // Every pass starts from a separately opened cursor. Opening and
        // setting up the caller buffer or stream are outside the clocks.
        let file = File::open(path).await?;
        let size = pool.buffer_size();
        let (scan, timing) = match method {
            Method::Staged => {
                let buf = vec![0; size].into_boxed_slice();
                let ((scan, _buf), timing) = time(staged(&file, buf)).await?;
                (scan, timing)
            }
            Method::Pooled => {
                let mut stream = file.read_stream(pool);
                time(pooled(&mut stream)).await?
            }
        };
        if scan != expected {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{method:?} ({size} bytes per read): got {scan:?}, expected {expected:?}"),
            ));
        }
        Ok(timing)
    }

    pub(super) async fn run() -> io::Result<()> {
        let (fixture, expected) = fixture()?;
        println!(
            "Warm-cache file: {} bytes, checksum {}, {RUNS} timed scans per row",
            expected.bytes, expected.checksum,
        );
        for size in [64 * KIB, MIB] {
            // Keep the pool slot allocated by the untimed passes.
            let pool = BufPool::new(1, size as u32)?;
            let mut results = [
                (Method::Staged, Timing::default()),
                (Method::Pooled, Timing::default()),
            ];
            for round in 0..WARMUPS + RUNS {
                for (method, total) in &mut results {
                    let timing = measure(*method, &fixture.0, &pool, expected).await?;
                    if round >= WARMUPS {
                        total.wall += timing.wall;
                        total.cpu += timing.cpu;
                    }
                }
                results.reverse();
            }
            let mib = (RUNS * expected.bytes) as f64 / MIB as f64;
            for (method, total) in results {
                let throughput = mib / total.wall.as_secs_f64();
                let cpu_per_gib = total.cpu / (mib / KIB as f64);
                println!(
                    "{method:?} {:4} KiB: {throughput:8.1} MiB/s, {cpu_per_gib:.3} CPU s/GiB",
                    size / KIB,
                );
            }
        }
        Ok(())
    }
}

#[cfg(ruio_kqueue)]
#[ruio::main]
async fn main() -> std::io::Result<()> {
    timed::run().await
}

#[cfg(not(ruio_kqueue))]
fn main() {
    println!("scan_speed needs ruio's macOS kqueue backend");
}
