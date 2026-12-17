//! Server cost, not client wall time, per verified echo. The load
//! generator runs here so we can sample our child while it is idle at
//! both ends of a run, without an extra protocol on the server.

use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tokio::net::TcpStream;

use crate::{Options, Run, Server, client, median, sys};

mod perf;

struct Sample {
    rate: f64,
    p99: f64,
    cpu_ns: f64,
    idle_bytes: Option<f64>,
    cycles: Option<f64>,
    instructions: Option<f64>,
    syscalls: Option<f64>,
}

pub(crate) fn run(options: &Options) -> Result<(), String> {
    let runs: usize = options.get("runs", 3)?;
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    // Compare ordinary file descriptors on all three servers.
    let servers = [Server::Epoll, Server::Ruio, Server::Tokio];
    let load = Run {
        exe: &exe,
        benchmark: "echo",
        server: servers[0].name(),
        server_cpu: options.get("server-cpu", 0)?,
        client_cpus: &options.get("client-cpus", "2-25".to_owned())?,
        connections: options.get("connections", 256)?,
        size: options.get("size", 64)?,
        streams: 0,
        seconds: options.duration("seconds", 3.0)?,
        warmup: options.duration("warmup", 1.0)?,
        spin: 0,
    };
    if runs == 0 || load.connections == 0 || load.size == 0 || load.seconds.is_zero() {
        return Err("--connections, --size, --seconds and --runs must be positive".into());
    }
    let cpus = sys::parse_cpus(load.client_cpus)?;
    if cpus.contains(&load.server_cpu) {
        return Err("choose separate CPUs for the server and client".into());
    }
    sys::pin(&cpus).map_err(|e| format!("pinning client: {e}"))?;
    sys::raise_file_limit().map_err(|e| e.to_string())?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cpus.len().min(load.connections))
        .enable_io()
        .build()
        .map_err(|e| e.to_string())?;

    let mut rows = servers.map(|_| Vec::new());
    for round in 0..runs {
        // Rotate who goes first, while keeping the baseline first in the report.
        for offset in 0..servers.len() {
            let index = (round + offset) % servers.len();
            let load = Run {
                server: servers[index].name(),
                ..load
            };
            eprintln!("{}: run {}", load.server, round + 1);
            let sample = load.with_server(|addr, pid| {
                runtime
                    .block_on(measure(&load, addr, pid))
                    .map_err(|e| e.to_string())
            })?;
            rows[index].push(sample);
        }
    }
    let engine = if cfg!(ruio_uring) {
        "io_uring"
    } else {
        "epoll"
    };
    println!(
        "ruio/{engine}, {} connections, {} B, median of {runs} runs; server CPU {}, client CPUs {}.",
        load.connections, load.size, load.server_cpu, load.client_cpus
    );
    println!("Server counters per echo; - means unavailable.");
    println!(
        "| server | echoes/s | p99 RTT µs | CPU ns/echo | CPU vs epoll | cycles | user instructions | syscalls | idle Δ anon B/conn |"
    );
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|");
    let baseline = median(rows[0].iter().map(|s| s.cpu_ns));
    for (server, samples) in servers.iter().zip(rows) {
        let rate = median(samples.iter().map(|s| s.rate));
        let p99 = median(samples.iter().map(|s| s.p99));
        let cpu = median(samples.iter().map(|s| s.cpu_ns));
        let delta = (cpu / baseline - 1.0) * 100.0;
        let idle = optional_median(samples.iter().map(|s| s.idle_bytes), 0);
        let cycles = optional_median(samples.iter().map(|s| s.cycles), 0);
        let instructions = optional_median(samples.iter().map(|s| s.instructions), 0);
        let syscalls = optional_median(samples.iter().map(|s| s.syscalls), 3);
        println!(
            "| {server} | {rate:.0} | {p99:.1} | {cpu:.1} | {delta:+.1}% | {cycles} | {instructions} | {syscalls} | {idle} |"
        );
    }
    Ok(())
}

fn optional_median(values: impl Iterator<Item = Option<f64>>, precision: usize) -> String {
    match values.collect::<Option<Vec<_>>>() {
        Some(values) => format!("{:.*}", precision, median(values.into_iter())),
        None => "-".into(),
    }
}

/// A pair of buffers for the life of a connection, across both phases.
struct Peer {
    stream: TcpStream,
    message: Vec<u8>,
    reply: Vec<u8>,
}

/// Exchange echoes for `duration`, returning round-trip times in nanoseconds
/// if `record` is set. Every connection exchanges at least one message, even at zero warmup.
/// Joining all the tasks drains the last replies without closing sockets.
async fn phase(peers: &mut Vec<Peer>, duration: Duration, record: bool) -> io::Result<Vec<u32>> {
    let until = Instant::now()
        .checked_add(duration)
        .ok_or_else(|| io::Error::other("duration too long"))?;
    let tasks: Vec<_> = peers
        .drain(..)
        .map(|mut peer| {
            tokio::spawn(async move {
                let mut times = Vec::new();
                for number in 0.. {
                    let sent = Instant::now();
                    client::echo(&mut peer.stream, &mut peer.message, &mut peer.reply, number)
                        .await?;
                    let now = Instant::now();
                    if record {
                        times.push(u32::try_from((now - sent).as_nanos()).unwrap_or(u32::MAX));
                    }
                    if now >= until {
                        break;
                    }
                }
                io::Result::Ok((peer, times))
            })
        })
        .collect();
    let mut latencies = Vec::new();
    for task in tasks {
        let (peer, mut times) = task.await.map_err(io::Error::other)??;
        peers.push(peer);
        latencies.append(&mut times);
    }
    Ok(latencies)
}

async fn measure(load: &Run<'_>, addr: SocketAddr, pid: u32) -> io::Result<Sample> {
    let before = anonymous_bytes(pid);
    let mut peers = client::connect(addr, load.connections)
        .await?
        .into_iter()
        .map(|stream| Peer {
            stream,
            message: vec![0x5a; load.size],
            reply: vec![0; load.size],
        })
        .collect();
    phase(&mut peers, load.warmup, false).await?;
    let idle_bytes = before
        .zip(anonymous_bytes(pid))
        .map(|(before, after)| (after as f64 - before as f64) / load.connections as f64);

    let counters = perf::start(pid);
    let cpu = cpu_time(pid)?;
    let start = Instant::now();
    let mut latencies = phase(&mut peers, load.seconds, true).await?;
    let elapsed = start.elapsed();
    let used = cpu_time(pid)?.saturating_sub(cpu);
    if used.is_zero() {
        return Err(io::Error::other("no measurable work; increase --seconds"));
    }
    let count = latencies.len() as f64;
    let per_echo = |counter: Option<perf::Counter>| Some(counter?.read()? / count);
    let index = ((count - 1.0) * 0.99).round() as usize;
    let (_, p99, _) = latencies.select_nth_unstable(index);
    Ok(Sample {
        rate: count / elapsed.as_secs_f64(),
        p99: f64::from(*p99) / 1000.0,
        cpu_ns: used.as_nanos() as f64 / count,
        idle_bytes,
        cycles: per_echo(counters.cycles),
        instructions: per_echo(counters.instructions),
        syscalls: per_echo(counters.syscalls),
    })
}

fn cpu_time(pid: u32) -> io::Result<Duration> {
    let mut clock = 0;
    // SAFETY: the output is a writable clockid_t; pid is our live child.
    let err = unsafe { libc::clock_getcpuclockid(pid as libc::pid_t, &mut clock) };
    if err != 0 {
        return Err(io::Error::from_raw_os_error(err));
    }
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes one timespec on success.
    sys::check(unsafe { libc::clock_gettime(clock, &mut time) })?;
    Ok(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
}

fn anonymous_bytes(pid: u32) -> Option<u64> {
    let rollup = std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).ok()?;
    let kb = rollup.lines().find_map(|l| l.strip_prefix("Anonymous:"))?;
    kb.split_whitespace()
        .next()?
        .parse::<u64>()
        .ok()?
        .checked_mul(1024)
}

#[test]
fn a_missing_counter_is_not_a_zero_or_a_smaller_sample() {
    assert_eq!(optional_median([Some(0.0)].into_iter(), 3), "0.000");
    assert_eq!(optional_median([Some(1.0), None].into_iter(), 3), "-");
}
