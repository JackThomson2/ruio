//! One 64-byte request and one echoed reply at a time over loopback.
//! Both ends run on the measuring thread. The ready case sends the reply
//! before polling the read; the waiting case sends only after it is armed.
//!
//! CPU is user plus system time charged to the process, including the extra
//! yielder in the busy case. Wall p99 is from starting the request write to
//! completing the reply read. The prequeued row includes its `FIONREAD`
//! check and any retries: compare the same row across revisions, rather
//! than subtracting rows to estimate the cost of a wake.
//!
//! For syscall counts on native macOS, run the release binary under
//! `sudo dtruss -c target/release/examples/speed tcp-wait` and compare
//! `tcp-ready`. Look at `fcntl` (which can duplicate a descriptor), `dup*`,
//! `close*`, and `kevent*`; each case includes warmup and setup.

use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::io;
use std::mem::take;
use std::os::fd::AsRawFd;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Poll, ready};
use std::time::{Duration, Instant};

use futures_util::future::try_join;
use ruio::buf::BufResult;
use ruio::net::portable::{TcpListener, TcpStream};

use super::{cpu, timed::while_busy};

const LEN: usize = 64;
const WARMUP: usize = 256;
const EXCHANGES: usize = 10_000;

type Frame = Box<[u8]>;

#[derive(Clone, Copy)]
enum Reply {
    Prequeued,
    Waiting,
    Busy,
}

async fn wait_until_queued(client: &TcpStream) -> io::Result<()> {
    loop {
        let mut bytes: libc::c_int = 0;
        // SAFETY: FIONREAD writes one c_int and the socket is still open.
        if unsafe { libc::ioctl(client.as_raw_fd(), libc::FIONREAD, &raw mut bytes) } == 0 {
            if bytes >= LEN as libc::c_int {
                return Ok(());
            }
        } else {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
        // Send completion does not guarantee delivery to the receive queue.
        // The batch watchdog bounds this loop without opening an I/O wait.
        ruio::yield_now().await;
    }
}

async fn first_poll<F: Future>(mut read: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|cx| {
        // A spent budget can return Pending without trying the socket.
        // Check it without spending a step; the read accounts for progress.
        let _ = ready!(ruio::coop::poll_proceed(cx));
        Poll::Ready(read.as_mut().poll(cx))
    })
    .await
}

fn completed(result: BufResult<(), Frame>) -> io::Result<Frame> {
    result.0.map(|()| result.1)
}

async fn echo(
    client: &TcpStream,
    server: &TcpStream,
    client_buf: Frame,
    server_buf: Frame,
    mode: Reply,
) -> io::Result<(Frame, Frame)> {
    let mut read = pin!(client.read_exact(client_buf));
    let send = async { completed(server.write_all(server_buf).await) };
    match mode {
        Reply::Prequeued => {
            let sent = send.await?;
            wait_until_queued(client).await?;
            let Poll::Ready(result) = first_poll(read.as_mut()).await else {
                return Err(io::Error::other("prequeued reply did not read immediately"));
            };
            Ok((completed(result)?, sent))
        }
        Reply::Waiting | Reply::Busy => {
            // The request was drained, the previous reply was consumed, and
            // no one can write this reply until this check has succeeded.
            if let Poll::Ready(result) = first_poll(read.as_mut()).await {
                completed(result)?;
                return Err(io::Error::other(
                    "reply read completed before the reply was sent",
                ));
            }
            let mut first = true;
            let receive = poll_fn(|cx| {
                // Return Pending to the executor even if the send completes
                // inline. Keep the same armed read and do not self-wake.
                if take(&mut first) {
                    return Poll::Pending;
                }
                read.as_mut().poll(cx).map(completed)
            });
            try_join(receive, send).await
        }
    }
}

async fn exchange(
    client: &TcpStream,
    server: &TcpStream,
    mut client_buf: Frame,
    server_buf: Frame,
    mode: Reply,
    seq: usize,
) -> io::Result<(Frame, Frame, Duration)> {
    let mut expected = [7; LEN];
    expected[..size_of::<usize>()].copy_from_slice(&seq.to_le_bytes());
    client_buf.copy_from_slice(&expected);

    let started = Instant::now();
    let mut client_buf = completed(client.write_all(client_buf).await)?;
    let server_buf = completed(server.read_exact(server_buf).await)?;
    // Do not leave the expected reply in the receive buffer.
    client_buf.fill(0);
    let (received, sent) = echo(client, server, client_buf, server_buf, mode).await?;
    let elapsed = started.elapsed();
    if *received != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "wrong TCP reply payload",
        ));
    }
    Ok((received, sent, elapsed))
}

async fn sample(
    mode: Reply,
    exchanges: usize,
    progress: Rc<Cell<usize>>,
) -> io::Result<(f64, Duration)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let client = TcpStream::connect(listener.local_addr()?).await?;
    let (server, _) = listener.accept().await?;
    client.set_nodelay(true)?;
    server.set_nodelay(true)?;

    let mut client_buf: Frame = Box::new([0; LEN]);
    let mut server_buf: Frame = Box::new([0; LEN]);
    for seq in 0..WARMUP {
        (client_buf, server_buf, _) =
            exchange(&client, &server, client_buf, server_buf, mode, seq).await?;
        progress.set(seq + 1);
    }

    let mut latencies = vec![Duration::ZERO; exchanges];
    let started = cpu::seconds()?;
    for (i, latency) in latencies.iter_mut().enumerate() {
        (client_buf, server_buf, *latency) =
            exchange(&client, &server, client_buf, server_buf, mode, WARMUP + i).await?;
        progress.set(WARMUP + i + 1);
    }
    let cpu_ns = (cpu::seconds()? - started) * 1e9 / exchanges as f64;
    latencies.sort_unstable();
    let p99 = latencies[(exchanges * 99).div_ceil(100) - 1];
    Ok((cpu_ns, p99))
}

async fn measure(mode: Reply, exchanges: usize) -> io::Result<(f64, Duration)> {
    let progress = Rc::new(Cell::new(0));
    let mut task = ruio::spawn(sample(mode, exchanges, progress.clone()));
    // Time out the join, not the read: a timer must not repoll the read
    // and make up for a missing I/O wake. A slow but progressing sample is
    // still a valid measurement.
    loop {
        let before = progress.get();
        match ruio::time::timeout(Duration::from_secs(15), &mut task).await {
            Ok(result) => return result.map_err(io::Error::other)?,
            Err(_) if progress.get() != before => continue,
            Err(_) => {
                task.abort();
                let _ = task.await;
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "no TCP progress after {before} of {} exchanges (including warmup)",
                        WARMUP + exchanges
                    ),
                ));
            }
        }
    }
}

async fn row(mode: Reply, exchanges: usize) -> io::Result<()> {
    let work = measure(mode, exchanges);
    let (name, (cpu, p99)) = match mode {
        Reply::Prequeued => ("with a prequeued reply", work.await?),
        Reply::Waiting => ("with a pending reply read", work.await?),
        Reply::Busy => (
            "with a pending reply read while a task yields",
            while_busy(work).await?,
        ),
    };
    let us = p99.as_secs_f64() * 1e6;
    println!(
        "portable TCP 64-byte exchanges {name}: {cpu:.0} ns process CPU/exchange, {us:.2} us p99"
    );
    Ok(())
}

pub(super) async fn run() -> io::Result<()> {
    for mode in [Reply::Prequeued, Reply::Waiting, Reply::Busy] {
        row(mode, EXCHANGES).await?;
    }
    Ok(())
}

pub(super) async fn run_selected() -> io::Result<()> {
    let usage = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: speed [tcp-ready|tcp-wait|tcp-busy [exchanges: 1..=1000000]]",
        )
    };
    let mut args = std::env::args_os().skip(1);
    let mode = match args.next().as_deref().and_then(|arg| arg.to_str()) {
        Some("tcp-ready") => Reply::Prequeued,
        Some("tcp-wait") => Reply::Waiting,
        Some("tcp-busy") => Reply::Busy,
        _ => return Err(usage()),
    };
    let count = match args.next() {
        None => EXCHANGES,
        Some(arg) => arg
            .to_str()
            .and_then(|s| s.parse().ok())
            .filter(|n| (1..=1_000_000).contains(n))
            .ok_or_else(usage)?,
    };
    if args.next().is_some() {
        return Err(usage());
    }
    row(mode, count).await
}
