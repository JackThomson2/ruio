//! Child stdio as used through the poll-based I/O traits: `PortableCompat`
//! on native ruio, the native child pipes on current-thread Tokio.
//!
//! * **First output:** from just before spawning `/bin/sh` to the first
//!   nonempty read from either output pipe. The shell writes a byte to each
//!   and waits for stdin to close, so reaping is never on the clock.
//! * **Round trip:** write 64 bytes to a warmed `/bin/cat`, then read the
//!   whole reply. One request in flight; no spawn or protocol parsing.
//! * **Bulk:** after a producer signals it has started, release it to write
//!   interleaved blocks to stdout and stderr. Time through the last byte
//!   read, not the exit wait. Each pipe has its own 8 KiB read buffer.

use std::env;
use std::ffi::OsStr;
use std::io::{self, Read, Write};
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use futures_util::future::try_join;
use ruio_compat::PortableCompat;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{Options, median, sys};

pub(super) const PRODUCER: &str = "child-pipe-producer";
const BUFFER: usize = 8 << 10;
const BULK_PER_PIPE: usize = 32 << 20;
const STARTS: usize = 512;
const EXCHANGES: usize = 16_384;

pub(super) fn produce() -> io::Result<()> {
    let (mut out, mut err) = (io::stdout().lock(), io::stderr().lock());
    out.write_all(b"R")?;
    out.flush()?;
    let mut go = [0];
    io::stdin().lock().read_exact(&mut go)?;
    if go != *b"G" {
        return Err(io::Error::other("missing start byte"));
    }
    let block = [0; BUFFER];
    for _ in 0..BULK_PER_PIPE / BUFFER {
        out.write_all(&block)?;
        err.write_all(&block)?;
    }
    out.flush()?;
    err.flush()
}

fn command(program: impl AsRef<OsStr>, args: &[&str]) -> Command {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

struct Pipes<I, O, E, F> {
    input: I,
    output: O,
    error: E,
    exit: F,
}

impl<I, O, E, F> Pipes<I, O, E, F>
where
    O: AsyncRead + Unpin,
    E: AsyncRead + Unpin,
    F: Future<Output = io::Result<ExitStatus>>,
{
    /// Close stdin, verify both byte counts and reap, outside the sample.
    async fn finish(self) -> io::Result<()> {
        async fn eof(mut pipe: impl AsyncRead + Unpin) -> io::Result<()> {
            if pipe.read(&mut [0]).await? != 0 {
                return Err(io::Error::other("unexpected trailing child output"));
            }
            Ok(())
        }
        drop(self.input);
        try_join(eof(self.output), eof(self.error)).await?;
        let status = self.exit.await?;
        if !status.success() {
            return Err(io::Error::other(format!("child exited with {status}")));
        }
        Ok(())
    }
}

/// When the parent observed the last of the expected bytes. A zero-sized
/// read is EOF, not first output or a successful short bulk transfer.
async fn receive(pipe: &mut (impl AsyncRead + Unpin), mut left: usize) -> io::Result<Instant> {
    let mut buf = [0; BUFFER];
    while left != 0 {
        let n = pipe.read(&mut buf).await?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        left = left
            .checked_sub(n)
            .ok_or_else(|| io::Error::other("child wrote more bytes than requested"))?;
    }
    Ok(Instant::now())
}

/// Nearest-rank p50 and p99 in microseconds, of individual operations.
async fn latencies(
    warmup: usize,
    count: usize,
    mut step: impl AsyncFnMut() -> io::Result<Duration>,
) -> io::Result<[f64; 2]> {
    for _ in 0..warmup {
        step().await?;
    }
    let mut times = Vec::with_capacity(count);
    for _ in 0..count {
        times.push(step().await?);
    }
    times.sort_unstable();
    Ok([50, 99].map(|p| times[(p * count).div_ceil(100) - 1].as_secs_f64() * 1e6))
}

struct Sample {
    first: [f64; 2],
    rtt: [f64; 2],
    mib_s: f64,
}

async fn measure<I, O, E, F>(
    exe: &Path,
    spawn: impl Fn(Command) -> io::Result<Pipes<I, O, E, F>>,
) -> io::Result<Sample>
where
    I: AsyncWrite + Unpin,
    O: AsyncRead + Unpin,
    E: AsyncRead + Unpin,
    F: Future<Output = io::Result<ExitStatus>>,
{
    let first = latencies(8, STARTS, async || {
        let cmd = command(
            "/bin/sh",
            &["-c", "printf x; printf y >&2; read -r line || :"],
        );
        let start = Instant::now();
        let mut child = spawn(cmd)?;
        let (out, err) =
            try_join(receive(&mut child.output, 1), receive(&mut child.error, 1)).await?;
        let elapsed = out.min(err) - start;
        child.finish().await?;
        Ok(elapsed)
    })
    .await?;

    let mut cat = spawn(command("/bin/cat", &[]))?;
    let request = [7; 64];
    let mut reply = [0; 64];
    let rtt = latencies(256, EXCHANGES, async || {
        let start = Instant::now();
        cat.input.write_all(&request).await?;
        cat.output.read_exact(&mut reply).await?;
        let elapsed = start.elapsed();
        if reply != request {
            return Err(io::Error::other("incorrect child reply"));
        }
        Ok(elapsed)
    })
    .await?;
    cat.finish().await?;

    let mut bulk = spawn(command(exe, &[PRODUCER]))?;
    let mut ready = [0];
    bulk.output.read_exact(&mut ready).await?;
    if ready != *b"R" {
        return Err(io::Error::other("producer did not report ready"));
    }
    let start = Instant::now();
    bulk.input.write_all(b"G").await?;
    let (out, err) = try_join(
        receive(&mut bulk.output, BULK_PER_PIPE),
        receive(&mut bulk.error, BULK_PER_PIPE),
    )
    .await?;
    let seconds = (out.max(err) - start).as_secs_f64();
    bulk.finish().await?;
    Ok(Sample {
        first,
        rtt,
        mib_s: (2 * BULK_PER_PIPE) as f64 / (1 << 20) as f64 / seconds,
    })
}

fn ruio(exe: &Path) -> io::Result<Sample> {
    ruio::Runtime::new()?.block_on(measure(exe, |cmd| {
        let mut child = ruio::process::Command::from(cmd)
            .kill_on_drop(true)
            .spawn()?;
        Ok(Pipes {
            input: PortableCompat::new(child.stdin.take().expect("piped stdin")),
            output: PortableCompat::new(child.stdout.take().expect("piped stdout")),
            error: PortableCompat::new(child.stderr.take().expect("piped stderr")),
            exit: async move { child.wait().await },
        })
    }))
}

fn tokio(exe: &Path) -> io::Result<Sample> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(measure(exe, |cmd| {
            let mut child = tokio::process::Command::from(cmd)
                .kill_on_drop(true)
                .spawn()?;
            Ok(Pipes {
                input: child.stdin.take().expect("piped stdin"),
                output: child.stdout.take().expect("piped stdout"),
                error: child.stderr.take().expect("piped stderr"),
                exit: async move { child.wait().await },
            })
        }))
}

pub(super) fn run(options: &Options) -> Result<(), String> {
    let runs: usize = options.get("runs", 5)?;
    if runs == 0 {
        return Err("--runs must be at least 1".into());
    }
    let cpu: usize = options.get("cpu", 0)?;
    sys::pin(&[cpu]).map_err(|e| format!("pinning to CPU {cpu}: {e}"))?;
    let exe = env::current_exe().map_err(|e| format!("locating the bulk producer: {e}"))?;
    let engines = [
        ("ruio", ruio as fn(&Path) -> io::Result<Sample>),
        ("tokio", tokio),
    ];
    let mut samples = [Vec::new(), Vec::new()];
    for round in 0..runs {
        for i in [round % 2, 1 - round % 2] {
            let (name, bench) = engines[i];
            let s = bench(&exe).map_err(|e| format!("{name}: {e}"))?;
            eprintln!(
                "{name}, run {}: first {:.1}/{:.1} µs, RTT {:.2}/{:.2} µs (p50/p99), bulk {:.0} MiB/s",
                round + 1,
                s.first[0],
                s.first[1],
                s.rtt[0],
                s.rtt[1],
                s.mib_s
            );
            samples[i].push(s);
        }
    }
    println!(
        "CPU {cpu}, medians of {runs} runs. Per run: {STARTS} launches, {EXCHANGES} 64-byte exchanges, {} MiB per output pipe.",
        BULK_PER_PIPE >> 20
    );
    println!(
        "| runtime | first output p50 µs | p99 µs | round trip p50 µs | p99 µs | bulk MiB/s |"
    );
    println!("|---|---:|---:|---:|---:|---:|");
    for ((name, _), samples) in engines.into_iter().zip(samples) {
        let mid = |f: fn(&Sample) -> f64| median(samples.iter().map(f));
        println!(
            "| {name} | {:.1} | {:.1} | {:.2} | {:.2} | {:.0} |",
            mid(|s| s.first[0]),
            mid(|s| s.first[1]),
            mid(|s| s.rtt[0]),
            mid(|s| s.rtt[1]),
            mid(|s| s.mib_s)
        );
    }
    Ok(())
}
