//! Local one-shot read waits on independent nonblocking Unix sockets.
//!
//! Each burst arms all readers in one task poll before sending a byte to
//! each. Wall latency starts just before the first arm and ends when the
//! waiting task observes its first completion, including batching delay.
//! Process CPU covers the steady-state loop: arming, sends, wakes and the
//! one-byte reads that verify and empty the sockets for the next burst.
//! Socket setup, warmup, teardown and p99 calculation are outside the
//! sample. Syscall counts for `speed arms 128` include setup, teardown
//! and warmup; each width does the same total number of arms.

use std::cell::Cell;
use std::future::poll_fn;
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use ruio_kqueue::{Handle, Readiness};
use socket2::SockRef;

use super::cpu;

// Each width divides both counts, so the rows do the same number of arms.
const WIDTHS: [usize; 3] = [1, 16, 128];
const ARMS: usize = 16_384;
const WARMUP_ARMS: usize = 1024;

/// A wake for one fd must not let the task repoll any of its siblings.
struct Notified {
    task: Waker,
    ready: AtomicBool,
}

impl Wake for Notified {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.ready.store(true, Ordering::Relaxed);
        self.task.wake_by_ref();
    }
}

struct Arm {
    wait: Option<Readiness>,
    notified: Arc<Notified>,
    waker: Waker,
}

impl Arm {
    fn new(task: &Waker) -> Self {
        let notified = Arc::new(Notified {
            task: task.clone(),
            ready: AtomicBool::new(false),
        });
        Self {
            wait: None,
            waker: Waker::from(notified.clone()),
            notified,
        }
    }

    fn start(&mut self, wait: Readiness) -> io::Result<()> {
        match Pin::new(self.wait.insert(wait)).poll(&mut Context::from_waker(&self.waker)) {
            Poll::Pending => Ok(()),
            Poll::Ready(result) => {
                result?;
                Err(io::Error::other("readiness completed before the send"))
            }
        }
    }

    fn poll_woken(&mut self) -> Poll<io::Result<()>> {
        if !self.notified.ready.load(Ordering::Relaxed) {
            return Poll::Pending;
        }
        // The local engine invokes these wakers on this same thread.
        self.notified.ready.store(false, Ordering::Relaxed);
        let wait = self
            .wait
            .as_mut()
            .ok_or_else(|| io::Error::other("wake for a completed arm"))?;
        let result = Pin::new(wait).poll(&mut Context::from_waker(&self.waker));
        if result.is_ready() {
            self.wait = None;
        }
        result
    }
}

async fn sample(width: usize, progress: Rc<Cell<usize>>) -> io::Result<(f64, Duration)> {
    let handle = Handle::current().ok_or_else(|| io::Error::other("no current kqueue"))?;
    // Both ends can be readers: the peer of index i is i ^ 1. This tests
    // 128 independent fds without exceeding a 256-fd process limit.
    let mut sockets = Vec::with_capacity(width.next_multiple_of(2));
    for _ in 0..width.div_ceil(2) {
        let (a, b) = UnixStream::pair()?;
        for socket in [a, b] {
            socket.set_nonblocking(true)?;
            sockets.push(handle.register_owned(socket.into())?);
        }
    }
    let readers = &sockets[..width];
    // This sample runs in one spawned task; its waker stays valid throughout.
    let task = poll_fn(|cx| Poll::Ready(cx.waker().clone())).await;
    let mut arms: Vec<_> = (0..width).map(|_| Arm::new(&task)).collect();
    let mut batches = async |bursts, latencies: &mut Vec<Duration>| {
        for seq in 0..bursts {
            let started = Instant::now();
            for (reader, arm) in readers.iter().zip(&mut arms) {
                arm.start(reader.readable())?;
            }
            for i in 0..width {
                (&*SockRef::from(&sockets[i ^ 1])).write_all(&[(seq + i) as u8])?;
            }
            let mut remaining = width;
            poll_fn(|_| {
                for arm in &mut arms {
                    if let Poll::Ready(result) = arm.poll_woken() {
                        result?;
                        if remaining == width {
                            latencies.push(started.elapsed());
                        }
                        remaining -= 1;
                    }
                }
                if remaining == 0 {
                    Poll::Ready(Ok::<_, io::Error>(()))
                } else {
                    Poll::Pending
                }
            })
            .await?;
            for (i, reader) in readers.iter().enumerate() {
                let mut byte = [0];
                (&*SockRef::from(reader)).read_exact(&mut byte)?;
                if byte != [(seq + i) as u8] {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "wrong arm payload",
                    ));
                }
            }
            progress.set(progress.get() + width);
        }
        Ok(())
    };

    let mut latencies = Vec::with_capacity(ARMS / width);
    batches(WARMUP_ARMS / width, &mut latencies).await?;
    latencies.clear();
    let started = cpu::seconds()?;
    batches(ARMS / width, &mut latencies).await?;
    let cpu_ns = (cpu::seconds()? - started) * 1e9 / ARMS as f64;
    latencies.sort_unstable();
    Ok((cpu_ns, latencies[(latencies.len() * 99).div_ceil(100) - 1]))
}

async fn row(width: usize) -> io::Result<()> {
    let (cpu, p99) = super::watchdog::run("local kqueue arms", WARMUP_ARMS + ARMS, |progress| {
        sample(width, progress)
    })
    .await?;
    let us = p99.as_secs_f64() * 1e6;
    println!(
        "local kqueue {width}-fd readiness bursts: {cpu:.0} ns process CPU/arm, \
         {us:.2} us p99 to first observed readiness"
    );
    Ok(())
}

pub(super) async fn run() -> io::Result<()> {
    for width in WIDTHS {
        row(width).await?;
    }
    Ok(())
}

pub(super) async fn run_selected() -> io::Result<()> {
    let mut args = std::env::args_os().skip(2);
    let width = args
        .next()
        .and_then(|arg| arg.to_str()?.parse().ok())
        .filter(|n| WIDTHS.contains(n));
    match width {
        Some(width) if args.next().is_none() => row(width).await,
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: speed arms 1|16|128",
        )),
    }
}
