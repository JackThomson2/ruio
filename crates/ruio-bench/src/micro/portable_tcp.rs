//! Costs on the receive side of a portable connection. The setup rows use
//! the system's lookup of `localhost` (no resolver cache flush or external
//! DNS traffic required) and a fresh connection to a literal loopback
//! address. Neither operation is in the warm read rows.
//!
//! One peer writes one 64-byte chunk per sample, with no framing, TLS or
//! echo. A prequeued read starts *after* all the bytes are in the receive
//! queue. A waiting read releases the writer only on its first `Pending`,
//! so its time includes the peer write, delivery and wake. The two modes
//! use the same socket options and leave no bytes for the next sample.

use std::future::poll_fn;
use std::io::{self, Write};
use std::mem;
use std::net;
use std::pin::pin;
use std::time::{Duration, Instant};

use ruio::net::{lookup_host, portable::TcpStream};
use ruio_compat::PortableCompat;
use tokio::io::AsyncReadExt;

use super::{ForeignEngine, TokioReactor, ruio_runtime, tokio_runtime};
use crate::sys;

const CHUNK: [u8; 64] = [7; 64];

/// What the build's engine waits on, as the rows name it.
#[cfg(ruio_uring)]
const ENGINE: &str = "ring";
#[cfg(ruio_epoll)]
const ENGINE: &str = "epoll";

struct Sample {
    elapsed: Duration,
    pending: bool,
}

/// Return the first Pending to the executor, even if releasing the peer
/// made the socket readable. Only the original wait should wake the read.
async fn timed<T>(
    operation: impl Future<Output = io::Result<T>>,
    on_pending: impl FnOnce() -> io::Result<()>,
) -> io::Result<(T, Sample)> {
    // Do not mistake a cooperative yield for an I/O wait.
    let _ = poll_fn(ruio::coop::poll_proceed).await;
    let mut operation = pin!(operation);
    let mut release = Some(on_pending);
    let start = Instant::now();
    let output = poll_fn(|cx| {
        let polled = operation.as_mut().poll(cx);
        if polled.is_pending()
            && let Some(release) = release.take()
        {
            release()?;
        }
        polled
    })
    .await?;
    Ok((
        output,
        Sample {
            elapsed: start.elapsed(),
            pending: release.is_none(),
        },
    ))
}

async fn row(
    place: &str,
    name: &str,
    samples: usize,
    mut step: impl AsyncFnMut() -> io::Result<Sample>,
) -> io::Result<()> {
    for _ in 0..32 {
        step().await?;
    }
    let mut times = Vec::with_capacity(samples);
    let mut pending = 0;
    for _ in 0..samples {
        let sample = step().await?;
        times.push(sample.elapsed);
        pending += usize::from(sample.pending);
    }
    times.sort_unstable();
    let us = |percent: usize| times[(samples * percent).div_ceil(100) - 1].as_secs_f64() * 1e6;
    println!(
        "| {place} | {name} | {:.3} | {:.3} | {:.1}% |",
        us(50),
        us(99),
        100.0 * pending as f64 / samples as f64
    );
    Ok(())
}

enum Reader {
    Owned(TcpStream),
    Compat(PortableCompat<TcpStream>),
}

impl Reader {
    /// Both paths give each read the whole buffer, not just the chunk size.
    /// TCP may split the one chunk in flight across more than one read.
    async fn receive(&mut self, buf: &mut Vec<u8>) -> io::Result<()> {
        let mut received = 0;
        while received < CHUNK.len() {
            buf.clear();
            let n = match self {
                Self::Owned(stream) => {
                    let (read, back) = stream.read(mem::take(buf)).await;
                    *buf = back;
                    read?
                }
                Self::Compat(stream) => stream.read_buf(buf).await?,
            };
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            received += n;
        }
        if received != CHUNK.len() {
            return Err(io::Error::other("received more than the outstanding chunk"));
        }
        Ok(())
    }
}

/// A completed send need not have reached the client yet. Peek without
/// consuming data or driving the executor; this is outside the timed read.
fn queued(observer: &net::TcpStream) -> io::Result<()> {
    let start = Instant::now();
    loop {
        match observer.peek(&mut [0; CHUNK.len()]) {
            Ok(n) if n == CHUNK.len() => return Ok(()),
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(e),
        }
        if start.elapsed() > Duration::from_secs(5) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        std::thread::yield_now();
    }
}

async fn measure(place: &str, samples: usize) -> io::Result<()> {
    let listener = net::TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    row(place, "lookup localhost", samples, async || {
        let (mut addrs, sample) = timed(lookup_host(("localhost", addr.port())), || Ok(())).await?;
        addrs.next().ok_or(io::ErrorKind::AddrNotAvailable)?;
        Ok(sample)
    })
    .await?;
    row(place, "connect literal", samples, async || {
        let (_client, sample) = timed(TcpStream::connect(addr), || Ok(())).await?;
        drop(listener.accept()?);
        Ok(sample)
    })
    .await?;

    for (api, wrap) in [
        ("portable", Reader::Owned as fn(TcpStream) -> Reader),
        ("PortableCompat", |s| Reader::Compat(PortableCompat::new(s))),
    ] {
        let client = net::TcpStream::connect(addr)?;
        let observer = client.try_clone()?;
        let mut reader = wrap(TcpStream::from_std(client)?);
        let (mut peer, _) = listener.accept()?;
        peer.set_nodelay(true)?;
        let mut buf = Vec::with_capacity(8192);
        // The prequeued control uses a connection that has really waited,
        // including its foreign registration if the poller needed one.
        for (delivery, wait) in [("wait", true), ("prequeued", false)] {
            row(place, &format!("{api} {delivery}"), samples, async || {
                if !wait {
                    peer.write_all(&CHUNK)?;
                    queued(&observer)?;
                }
                let ((), sample) = timed(reader.receive(&mut buf), || {
                    if wait {
                        peer.write_all(&CHUNK)?;
                    }
                    Ok(())
                })
                .await?;
                if wait && !sample.pending {
                    return Err(io::Error::other("read completed before the peer wrote"));
                }
                Ok(sample)
            })
            .await?;
        }
    }
    Ok(())
}

pub(crate) fn run(cpu: usize, samples: usize) -> io::Result<()> {
    if !(1..=1_000_000).contains(&samples) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--samples must be in 1..=1000000",
        ));
    }
    sys::pin(&[cpu])?;
    println!("Loopback, CPU {cpu}, {samples} samples per row; 64-byte chunks into 8 KiB.");
    println!("| poller / wait target | operation | p50 (µs) | p99 (µs) | first poll pending |");
    println!("|---|---|---:|---:|---:|");
    ruio_runtime()?.block_on(measure(&format!("worker / {ENGINE}"), samples))?;
    let tokio = tokio_runtime()?;
    {
        let _foreign = ForeignEngine::start(cpu + 2)?;
        tokio.block_on(measure(&format!("off-worker / foreign {ENGINE}"), samples))?;
    }
    let _reactor = TokioReactor::set();
    tokio.block_on(measure("off-worker / Tokio reactor", samples))
}
