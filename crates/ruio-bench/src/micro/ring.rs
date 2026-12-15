//! The rows that only a ring can run: its no-ops, its direct descriptors,
//! the file operations and the splice that no other engine has a call for,
//! a poll that stays armed, and the ring of another thread's that takes
//! the operations polled where no runtime runs.

use std::cell::Cell;
use std::future::Future;
use std::io;
use std::os::fd::AsRawFd;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::thread;
use std::time::Instant;

use ruio::uring::PortableOp;
use ruio::uring::ops::Nop;

use super::{
    ForeignEngine, Load, Named, drain_eventfd, eventfd, foreign_cpu, rate, remote_cpu, ruio_relay,
    ruio_runtime, ruio_toggle_nodelay, signal_eventfd, tokio_pair, tokio_runtime,
};
use crate::sys;

/// `depth` tasks each awaiting no-ops one at a time, for `load.measure`.
pub(super) fn ruio_nop(load: &Load, depth: usize) -> io::Result<f64> {
    let measure = load.measure;
    ruio_runtime()?.block_on(async move {
        let driver = ruio::driver();
        let stop = Rc::new(Cell::new(false));
        let tasks: Vec<_> = (0..depth)
            .map(|_| {
                let (driver, stop) = (driver.clone(), Rc::clone(&stop));
                ruio::spawn(async move {
                    let mut count = 0;
                    while !stop.get() {
                        driver.op(Nop).await?;
                        count += 1;
                    }
                    Ok::<u64, io::Error>(count)
                })
            })
            .collect();
        let start = Instant::now();
        ruio::time::sleep(measure).await;
        stop.set(true);
        let mut total = 0;
        for task in tasks {
            total += task.await.map_err(io::Error::other)??;
        }
        Ok(total as f64 / start.elapsed().as_secs_f64())
    })
}

/// `depth` tasks each awaiting portable no-ops one at a time: `ruio_nop`'s
/// loop, each no-op a `PortableOp`.
pub(super) fn ruio_portable_nop(load: &Load, depth: usize) -> io::Result<f64> {
    let measure = load.measure;
    ruio_runtime()?.block_on(async move {
        let stop = Rc::new(Cell::new(false));
        let tasks: Vec<_> = (0..depth)
            .map(|_| {
                let stop = Rc::clone(&stop);
                ruio::spawn(async move {
                    let mut count = 0;
                    while !stop.get() {
                        PortableOp::new(Nop).await?;
                        count += 1;
                    }
                    Ok::<u64, io::Error>(count)
                })
            })
            .collect();
        let start = Instant::now();
        ruio::time::sleep(measure).await;
        stop.set(true);
        let mut total = 0;
        for task in tasks {
            total += task.await.map_err(io::Error::other)??;
        }
        Ok(total as f64 / start.elapsed().as_secs_f64())
    })
}

/// 4 KiB of a file allocated and the hole punched back: two operations
/// through the ring, each in an io-wq worker.
pub(super) fn ruio_fallocate(load: &Load) -> io::Result<f64> {
    let measure = load.measure;
    let named = Named::new("fallocate")?;
    ruio_runtime()?.block_on(async move {
        let file = ruio::fs::File::options()
            .read(true)
            .write(true)
            .open(&named.file)
            .await?;
        let hole = libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;
        Ok(rate(measure, async || {
            file.allocate(0, 4096).await.expect("the range allocates");
            file.fallocate(0, 4096, hole)
                .await
                .expect("the hole is punched");
        })
        .await)
    })
}

/// Advice that sets a mode on the file, which completes on the ring without
/// a worker: a round trip of the ring and nothing else.
pub(super) fn ruio_advise(load: &Load) -> io::Result<f64> {
    let measure = load.measure;
    let named = Named::new("advise")?;
    ruio_runtime()?.block_on(async move {
        let file = ruio::fs::File::open(&named.file).await?;
        Ok(rate(measure, async || {
            file.advise(0, 0, ruio::fs::Advice::Sequential)
                .await
                .expect("the advice is taken");
        })
        .await)
    })
}

/// How large the file `sendfile` sends is.
const SENT_FILE: usize = 1 << 20;

/// Chunks relayed from one connection to another through `io::splice`.
pub(super) fn ruio_splice(load: &Load) -> io::Result<f64> {
    ruio_relay(load, |relay_in, relay_out| {
        ruio::spawn(async move { ruio::io::splice(&relay_in, &relay_out).await })
    })
}

/// A file of [`SENT_FILE`] bytes, removed when dropped.
struct Served(std::path::PathBuf);

impl Served {
    fn new() -> io::Result<Self> {
        let path = std::env::temp_dir().join(format!("ruio-bench-sendfile-{}", std::process::id()));
        std::fs::write(&path, vec![9; SENT_FILE])?;
        Ok(Self(path))
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// A thread on another CPU that reads everything `sink` has, until it
/// closes; what a client of the file server would do elsewhere.
fn drain_on_thread(sink: std::net::TcpStream, cpu: usize) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        use std::io::Read;

        let _ = sys::pin(&[cpu]);
        let mut sink = sink;
        let mut buf = vec![0; SENT_FILE];
        while sink.read(&mut buf).map(|read| read > 0).unwrap_or(false) {}
    })
}

/// A cached file spliced into a connection, whole, as a server sends it.
pub(super) fn ruio_sendfile(load: &Load) -> io::Result<f64> {
    let (measure, cpu) = (load.measure, remote_cpu(load));
    let served = Served::new()?;
    ruio_runtime()?.block_on(async move {
        let file = ruio::fs::File::open(&served.0).await?;
        let listener = ruio::net::TcpListener::bind("127.0.0.1:0")?;
        let sink = std::net::TcpStream::connect(listener.local_addr()?)?;
        let (sender, _) = listener.accept().await?;
        let drain = drain_on_thread(sink, cpu);
        let rate = rate(measure, async || {
            let sent = ruio::io::splice(&file, &sender)
                .offset_in(0)
                .limit(SENT_FILE as u64)
                .await
                .expect("the file splices");
            assert_eq!(sent, SENT_FILE as u64);
        })
        .await;
        // The socket closes through the ring, which runs only while this
        // task waits; the shutdown's end-of-file lets the thread go first.
        sender.shutdown(std::net::Shutdown::Write).await?;
        drain
            .join()
            .map_err(|_| io::Error::other("the thread panicked"))?;
        Ok(rate)
    })
}

pub(super) fn tokio_sendfile(load: &Load) -> io::Result<f64> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};

    let (measure, cpu) = (load.measure, remote_cpu(load));
    let served = Served::new()?;
    tokio_runtime()?.block_on(async move {
        let mut file = tokio::fs::File::open(&served.0).await?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let sink = std::net::TcpStream::connect(listener.local_addr()?)?;
        let (mut sender, _) = listener.accept().await?;
        let drain = drain_on_thread(sink, cpu);
        let rate = rate(measure, async || {
            file.seek(io::SeekFrom::Start(0))
                .await
                .expect("the file seeks");
            let sent = tokio::io::copy(&mut (&mut file).take(SENT_FILE as u64), &mut sender)
                .await
                .expect("the file copies");
            assert_eq!(sent, SENT_FILE as u64);
        })
        .await;
        drop(sender);
        drain
            .join()
            .map_err(|_| io::Error::other("the thread panicked"))?;
        Ok(rate)
    })
}

/// The same, the waits on one multishot poll kept armed.
pub(super) fn ruio_readiness_stream(load: &Load) -> io::Result<f64> {
    let measure = load.measure;
    let event = ruio::io::AsyncFd::new(eventfd()?);
    ruio_runtime()?.block_on(async move {
        let fd = event.as_raw_fd();
        let mut readiness = event.readiness(libc::POLLIN as u32);
        Ok(rate(measure, async || {
            signal_eventfd(fd);
            readiness.next().await.expect("the eventfd is polled");
            drain_eventfd(fd);
        })
        .await)
    })
}

/// A connected pair of ruio TCP streams, the accepted one a direct
/// descriptor.
pub(super) async fn ruio_direct_pair() -> io::Result<(ruio::net::TcpStream, ruio::net::TcpStream)> {
    let listener = ruio::net::TcpListener::bind("127.0.0.1:0")?;
    listener.set_direct(true);
    let addr = listener.local_addr()?;
    let client = ruio::spawn(ruio::net::TcpStream::connect(addr));
    let (server, _) = listener.accept().await?;
    Ok((server, client.await.map_err(io::Error::other)??))
}

/// The same on a direct descriptor.
pub(super) fn ruio_sockopt_direct(load: &Load) -> io::Result<f64> {
    let measure = load.measure;
    ruio_runtime()?.block_on(async move {
        let (stream, _peer) = ruio_direct_pair().await?;
        assert!(stream.is_direct());
        Ok(ruio_toggle_nodelay(measure, &stream).await)
    })
}

/// The option set on the direct stream, a byte written and read from the
/// peer, each awaited before the next.
pub(super) fn ruio_sockopt_in_turn(load: &Load) -> io::Result<f64> {
    let measure = load.measure;
    ruio_runtime()?.block_on(async move {
        let (a, b) = ruio_direct_pair().await?;
        let mut on = false;
        let mut buf = Some(Vec::with_capacity(1));
        Ok(rate(measure, async || {
            on = !on;
            a.set_nodelay(on).await.expect("the option is set");
            a.write("x").await.0.expect("the byte is written");
            let (read, taken) = b.read(buf.take().expect("the buffer is back")).await;
            assert_eq!(read.expect("the byte is read"), 1);
            buf = Some(taken);
        })
        .await)
    })
}

/// The option and the write polled together, so that one submission takes
/// both to the kernel, then the byte read from the peer.
pub(super) fn ruio_sockopt_batched(load: &Load) -> io::Result<f64> {
    use futures_util::future::join;

    let measure = load.measure;
    ruio_runtime()?.block_on(async move {
        let (a, b) = ruio_direct_pair().await?;
        let mut on = false;
        let mut buf = Some(Vec::with_capacity(1));
        Ok(rate(measure, async || {
            on = !on;
            let (set, (written, _)) = join(a.set_nodelay(on), a.write("x")).await;
            set.expect("the option is set");
            written.expect("the byte is written");
            let (read, taken) = b.read(buf.take().expect("the buffer is back")).await;
            assert_eq!(read.expect("the byte is read"), 1);
            buf = Some(taken);
        })
        .await)
    })
}

pub(super) fn tokio_sockopt_in_turn(load: &Load) -> io::Result<f64> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let measure = load.measure;
    tokio_runtime()?.block_on(async move {
        let (mut a, mut b) = tokio_pair().await?;
        let mut on = false;
        let mut byte = [0u8; 1];
        Ok(rate(measure, async || {
            on = !on;
            a.set_nodelay(on).expect("the option is set");
            a.write_all(b"x").await.expect("the byte is written");
            b.read_exact(&mut byte).await.expect("the byte is read");
        })
        .await)
    })
}

/// Wakes the thread that waits for a future, as
/// `futures::executor::block_on`'s waker does.
struct Unpark(thread::Thread);

impl std::task::Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// Runs `future` to completion on this thread, which runs no runtime,
/// parking between polls until it is woken, as
/// `futures::executor::block_on` does.
fn block_on_plain<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let waker = std::task::Waker::from(Arc::new(Unpark(thread::current())));
    let mut cx = std::task::Context::from_waker(&waker);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        thread::park();
    }
}

/// Portable no-ops polled one at a time on this thread, which runs no
/// runtime, through the foreign ring of a runtime on another core.
pub(super) fn foreign_nop(load: &Load) -> io::Result<f64> {
    let measure = load.measure;
    let foreign = ForeignEngine::start(foreign_cpu(load))?;
    let rate = block_on_plain(rate(measure, async || {
        PortableOp::new(Nop).await.expect("the no-op completes");
    }));
    drop(foreign);
    Ok(rate)
}
