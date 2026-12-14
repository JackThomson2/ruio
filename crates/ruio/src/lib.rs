//! A thread-per-core async runtime.
//!
//! On the Linux io_uring build each thread runs its own [`Runtime`] around its own ring. Tasks
//! spawned with [`spawn`] stay on their thread, so their futures need not be
//! `Send`, and the I/O they start reaches the kernel in batches: one system
//! call per turn of the runtime's loop, however many operations are queued.
//! Timers ([`time`]) cost the kernel nothing but the timeout of that call.
//!
//! ```
//! use std::time::Duration;
//!
//! let runtime = ruio::Runtime::new()?;
//! let greeting = runtime.block_on(async {
//!     let task = ruio::spawn(async {
//!         ruio::time::sleep(Duration::from_millis(1)).await;
//!         "hello"
//!     });
//!     task.await.unwrap()
//! });
//! assert_eq!(greeting, "hello");
//! # Ok::<(), std::io::Error>(())
//! ```
//!
#![cfg_attr(
    ruio_uring,
    doc = r#"[`net`] has sockets, which read and write with owned buffers and can
receive into a pool of buffers that the kernel picks from, and [`fs`] has
files, which read and write the same way; [`io`] has the traits both
implement, `copy` and `splice` over them, and `AsyncFd`, which brings a
descriptor of any other kind onto the ring; [`signal`] delivers signals
to tasks; [`process`] spawns child processes, with pipes to their
standard streams, and waits for them on the ring. Their operations, like
all others, run on the thread's ring, which [`driver`] returns; [`uring`]
has the operations and the types for writing new ones. Libraries that
take their I/O through the poll-based traits of `tokio::io` or
futures-io, such as hyper and rustls, run over ruio's streams through the
adapters of the `ruio-compat` crate.

A file or socket belongs to its thread's ring, and a future that holds
one is not `Send`. The functions of [`fs`] that take a path, and
everything in [`process`], run their operations on the ring of the
thread that polls them instead, so their futures are `Send`, for code
whose futures must be, such as `async_trait`'s, at the cost of a
comparison per poll; so are the directory reader `read_dir` makes and its
entries.
"#
)]
//!
//! Thread per core: [`Cores`] starts a runtime thread for each CPU selection,
//! as `#[ruio::main(cores = "all")]` runs `main`. Linux and Windows pin
//! workers; macOS offers opt-in cache-locality hints instead.
//! [`spawn_on`] spawns a `Send` future from one core onto another, and the
//! channels of [`sync`] carry values between cores.
#![cfg_attr(
    ruio_uring,
    doc = r#"A server has a listener on each core, all bound to one address, and
the kernel spreads the connections among them:

```no_run
use ruio::net::TcpListener;

#[ruio::main(cores = "all")]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind_reuseport("127.0.0.1:7878")?;
    let mut incoming = listener.incoming();
    while let Some(stream) = incoming.next().await {
        let stream = stream?;
        ruio::spawn(async move {
            let (read, buf) = stream.read(Vec::with_capacity(4096)).await;
            if read.is_ok() {
                let _ = stream.write_all(buf).await;
            }
        });
    }
    Ok(())
}
```

With the `futures` feature, the streams here, of connections, of data, of
datagrams, of directory entries, of readiness and of signals, and the
channels' receivers and intervals of the executor, implement the `Stream`
and `FusedStream` of futures-core, each as one call to its own
`poll_next`, so they compose with futures-util's combinators: a server's
connections merge with its shutdown signal through `select`."#
)]
#![cfg_attr(
    ruio_iocp,
    doc = r#"
Built for Windows, ruio runs on the I/O completion port engine of
`ruio-iocp`, and has part of its I/O there, a proof of concept. [`net`]
has TCP and UDP sockets, which read and write with owned buffers as they
do on io_uring; a stream also receives into a pool, writes several
buffers as one, and leaves a write behind it. [`fs`] has files, which
read and write the same way, with what Windows has no overlapped form
of, opening a file, syncing it and the functions that take a path, on
the blocking pool. [`io`] has the traits both implement, and `copy` over
them, and [`buf`] has the engine's pool of buffers beside the buffer
traits that every engine shares. What is `Send` on io_uring is so here
too: the sockets of `net::portable`, the file of `fs::portable`, and
[`process`], whose children are waited for, and whose pipes are read and
written, on whichever thread polls them. Off-runtime sockets can wait
on a [foreign reactor](io::set_foreign_reactor) or, like portable files,
child pipes and child exit, on a [designated port](io::set_foreign_handle_port).
[`signal`] delivers the console's control events, Ctrl+C among them, to
tasks wherever they run. All of these are under the names and with the
signatures they have on io_uring, so that code written to them builds
for both. Beside them is the executor's API: runtimes, tasks, timers,
the channels and locks of [`sync`], the blocking pool and [`Cores`],
whose threads are pinned to their CPUs. The rest of the I/O and
io_uring's own API, the rest of `io`, the registered buffers of `buf`,
`uring` and `driver`, come with io_uring alone so far. Libraries that
take their I/O through the poll-based traits of `tokio::io` or
futures-io, such as hyper and rustls, run over the streams and files
through the adapter of the `ruio-compat` crate. With the `futures`
feature, a listener's connections, what arrives on a connection, a
file's data, a directory's entries, a signal's arrivals and the
channels' receivers and intervals implement the `Stream` and
`FusedStream` of futures-core."#
)]
#![cfg_attr(
    ruio_kqueue,
    doc = r#"On macOS, iOS and watchOS, [`net::TcpListener`] resolves addresses on
the calling thread; [`net::TcpStream::connect`] resolves hostnames through
mDNSResponder on the runtime's kqueue. [`net::TcpListener::bind_reuseport`]
shares an accept queue across runtimes in the same process.
[`net::UdpSocket::bind_reuseport`] routes unicast packets
from a sender to one member while group membership and peers are unchanged.
Each member sends from its own socket. Local sockets use kqueue to retry
nonblocking operations. To hand a local TCP connection to another core,
[`net::TcpStream::send_to`] finishes any admitted write and returns a
[`net::SentTcpStream`]. Its [`receive`](net::SentTcpStream::receive)
method attaches the socket to the receiving runtime.
[`net::portable::TcpStream`], [`net::portable::TcpListener`],
[`net::portable::UnixStream`] and [`net::portable::UnixListener`] are
`Send` and `Sync`. A pending read, write or accept can be repolled on
another ruio runtime without driving the original kqueue. Off-runtime
these sockets can wait on a [`Reactor`](io::Reactor) installed with
[`io::set_foreign_reactor`], such as `ruio_compat::TokioReactor`. With
no applicable reactor they can wait on a live ruio kqueue designated with
[`io::set_foreign_kqueue`]. Without either, a new wait returns `Unsupported`.
[`net::UnixListener`] and [`net::UnixStream`] offer pathname connections
and connected pairs with the same owned-buffer I/O and half-close as TCP.
Accepts, reads, writes and whole-buffer transfers can have deadlines.
[`net::TcpStream::write_all_vectored`] returns the buffers after sending
them; [`net::TcpStream::write_behind`] lets the runtime finish the send.
[`net::UdpSocket`] sends and receives individual datagrams with owned buffers
through `send_to` and `recv_from`, or `send` and `recv` after selecting a
peer with [`connect`](net::UdpSocket::connect). [`net::UnixDatagram`] supports
the same operations with pathnames and connected pairs, including empty messages.
Local listeners yield [`net::Incoming`] connections. With a thread-local
[`buf::BufPool`], [`net::RecvStream`] yields data from streams and datagram
sockets; [`net::RecvFromStream`] also reports the sender and truncation on UDP.
Dropping the leases returns their buffers. Socket streams hold none while
waiting for readiness.
[`io::AsyncFd`] offers readiness waits and owned-buffer I/O for nonblocking
sockets, anonymous pipes and supported character devices. [`io::portable::AsyncFd`]
offers read and write readiness guards for tasks that move between ruio runtimes.
[`fs::File`] and [`fs::OpenOptions`] use the blocking pool, as do file
resizing, metadata and path operations such as [`fs::rename`]. Reads and
writes stage bytes and dropping the future does not cancel a submitted job.
[`fs::File`] implements [`io::AsyncRead`] and [`io::AsyncWrite`].
[`fs::File::allocate`] reserves space on regular files where the filesystem
can verify backing; callers must serialize changes to size and extents.
[`fs::portable::File`] offers the same owned-buffer operations across threads,
including [`read_exact_at`](fs::File::read_exact_at) and
[`write_all_at`](fs::File::write_all_at). Untimed calls need no ruio runtime.
It also reads, writes and seeks through poll methods, as Tokio's file does.
[`poll_flush`](fs::File::poll_flush) waits for writes; it does not sync to disk.
[`fs::read_dir`] reads entries in batches; dropping a pending wait on a
reader does not skip entries. [`fs::File::read_stream`] yields pooled data
at the shared file position, with at most one blocking read in flight.
The connection, receive and file streams implement futures-core's `Stream`
and `FusedStream` with the `futures` feature.
For example, read a prefix without changing the file position:

```no_run
#[ruio::main]
async fn main() -> std::io::Result<()> {
    let file = ruio::fs::File::open("input.txt").await?;
    let (n, buf) = file.read_at(Vec::with_capacity(256), 0).await;
    println!("{:?}", &buf[..n?]);
    Ok(())
}
```

[`process::Command`] spawns children with nonblocking pipes; [`process::Child::wait`]
retains the exit status across cancelled waits. [`signal::signal`] subscribes
to a Unix signal and [`signal::ctrl_c`] waits for an interrupt.
`ruio-compat` adapts local TCP and Unix streams to Tokio, futures-io and Hyper I/O.
Its `PortableCompat` adapts portable TCP and Unix streams, child pipes and files, including
seeking on files. Datagrams remain thread-local. The socket streams use
nonblocking system calls and readiness, not kernel multishot operations.
Building with `--cfg ruio_engine="park"` disables
the kqueue I/O modules."#
)]
#![cfg_attr(
    ruio_epoll,
    doc = r#"
With `--cfg ruio_engine="epoll"` on Linux, [`io::AsyncFd`] waits for
nonblocking descriptors and reads and writes owned buffers. Its operations
run on the registering thread. [`io::portable::AsyncFd`] instead lets a
task wait on any runtime thread and make its own nonblocking calls.
[`io`] also has the buffered readers and writers and [`io::copy`], and
[`buf::BufPool`] holds local buffers. [`net`] offers TCP, UDP and Unix
sockets. [`net::portable`] has the streams and listeners that move between
threads, and [`net::portable::UdpSocket`], which waits for a socket's
readiness around its owner's own calls. On threads without a runtime
their waits use a [foreign reactor](io::set_foreign_reactor) or the engine
set with [`io::set_foreign_epoll`]. [`net::UdpSocket`] sends and receives
datagrams one at a time or several in a call, with the metadata of their
packets where it is asked for, and receives them into a pool;
[`net::UdpSocket::bind_reuseport`] has the kernel spread senders among the
sockets of a port. [`fs`] runs on the blocking pool, as an epoll instance
watches no regular file: [`fs::File`] and [`fs::OpenOptions`], file
syncing, resizing and metadata, the path functions such as [`fs::rename`],
and [`fs::read_dir`]. A read of what the page cache holds is made at once,
with no job; other reads, and writes, stage bytes, and dropping a future
does not cancel a submitted job. [`fs::File`] is `Send` and `Sync` and is
[`fs::portable::File`], which also reads, writes and seeks through poll
methods; [`fs::File::read_stream`] yields pooled data at the file's
position, and [`fs::File::allocate`] is `fallocate(2)`. [`process`] spawns
children as the standard library does, with nonblocking pipes to their
standard streams, and a thread of the process reaps them as they exit,
whether or not a runtime is running. [`signal`] delivers Unix signals to
tasks, with [`signal::ctrl_c`] for an interrupt, through a thread of the
process too, so that a listener needs no runtime either. This build does
not use io_uring.

```
# #[ruio::main]
# async fn main() -> std::io::Result<()> {
use std::os::unix::net::UnixStream;
use ruio::io::{AsyncFd, AsyncRead, AsyncWrite};

let (a, b) = UnixStream::pair()?;
a.set_nonblocking(true)?;
b.set_nonblocking(true)?;
let reader = AsyncFd::new(a)?;
let writer = AsyncFd::new(b)?;
writer.write_all("hello").await.0?;
let (result, buf) = reader.read_exact(vec![0; 5]).await;
result?;
assert_eq!(buf, b"hello");
# Ok(())
# }
```"#
)]
#![cfg_attr(
    ruio_park,
    doc = r#"
Built for the park engine of `ruio-engine`, where a system has no other
or `--cfg ruio_engine="park"` chooses it, ruio has the executor's API alone:
runtimes, tasks, timers, the channels and locks of [`sync`], the blocking
pool, [`Cores`] with the same platform-specific placement as on the I/O
engines, and the shared buffer traits of [`buf`]. This build has no `net`,
`fs`, `io`, `process`, `signal`, buffer pools, registered buffers, `uring`
or `driver`. With the `futures` feature, the channels' receivers and
intervals implement the `Stream` and `FusedStream` of futures-core."#
)]

pub use ruio_executor::{
    AbortHandle, Builder, Core, Cores, Handle, JoinError, JoinHandle, JoinSet, Qos, QosGuard,
    RemoteAbortHandle, RemoteJoinHandle, Runtime, ThreadInfo, core, core_count, handle, handle_of,
    join, pin, poll, select, spawn, spawn_on, try_handle, try_join, yield_now,
};
#[cfg(not(ruio_single_threaded))]
pub use ruio_executor::{blocking, spawn_blocking};
pub use ruio_executor::{coop, sync, task_local, time};
pub use ruio_macros::{main, test};

pub mod buf;
#[cfg(any(ruio_io, ruio_epoll))]
mod facade;

// The io_uring driver's own API.
#[cfg(ruio_uring)]
pub use ruio_executor::driver;

// Each engine has its part of the I/O API in a directory of its own, where
// a module is in the file that its path in the crate names, and `shared`
// has what more than one engine compiles, which each names by `#[path]`.
// A module's engine is chosen here and nowhere else.
#[cfg(any(ruio_io, ruio_epoll, ruio_wasip1, ruio_wasip2))]
#[cfg_attr(ruio_uring, path = "uring/fs/mod.rs")]
#[cfg_attr(ruio_iocp, path = "iocp/fs/mod.rs")]
#[cfg_attr(any(ruio_epoll, ruio_kqueue), path = "shared/fs/pool.rs")]
#[cfg_attr(ruio_wasip1, path = "wasip1/fs/mod.rs")]
#[cfg_attr(ruio_wasip2, path = "wasip2/fs/mod.rs")]
pub mod fs;
#[cfg(all(feature = "futures", any(ruio_uring, ruio_epoll, ruio_kqueue)))]
#[path = "shared/futures_impls.rs"]
mod futures_impls;
#[cfg(any(ruio_io, ruio_epoll, ruio_wasip1, ruio_wasip2, ruio_wasm_js))]
#[cfg_attr(ruio_uring, path = "uring/io/mod.rs")]
#[cfg_attr(ruio_epoll, path = "epoll/io/mod.rs")]
#[cfg_attr(ruio_iocp, path = "iocp/io/mod.rs")]
#[cfg_attr(ruio_kqueue, path = "kqueue/io/mod.rs")]
#[cfg_attr(ruio_wasip1, path = "wasip1/io/mod.rs")]
#[cfg_attr(ruio_wasip2, path = "wasip2/io/mod.rs")]
#[cfg_attr(ruio_wasm_js, path = "wasm_js/io/mod.rs")]
pub mod io;
#[cfg(any(ruio_io, ruio_epoll, ruio_wasip1, ruio_wasip2))]
#[cfg_attr(ruio_uring, path = "uring/net/mod.rs")]
#[cfg_attr(ruio_iocp, path = "iocp/net/mod.rs")]
#[cfg_attr(any(ruio_epoll, ruio_kqueue), path = "shared/net/readiness/mod.rs")]
#[cfg_attr(ruio_wasip1, path = "wasip1/net/mod.rs")]
#[cfg_attr(ruio_wasip2, path = "wasip2/net/mod.rs")]
pub mod net;
#[cfg(any(ruio_io, ruio_epoll))]
#[path = "shared/net/portable/udp.rs"]
mod portable_udp;
#[cfg(any(ruio_io, ruio_epoll))]
#[cfg_attr(ruio_uring, path = "uring/process/mod.rs")]
#[cfg_attr(ruio_iocp, path = "iocp/process/mod.rs")]
#[cfg_attr(any(ruio_epoll, ruio_kqueue), path = "shared/process/readiness.rs")]
pub mod process;
#[cfg(any(ruio_io, ruio_epoll))]
#[cfg_attr(ruio_uring, path = "uring/signal/mod.rs")]
#[cfg_attr(ruio_iocp, path = "iocp/signal/mod.rs")]
#[cfg_attr(any(ruio_epoll, ruio_kqueue), path = "shared/signal/thread.rs")]
pub mod signal;
#[cfg(ruio_wasm_js)]
#[path = "wasm_js/mod.rs"]
pub mod wasm;

/// The io_uring driver: operations, the futures that run them, and the types
/// for writing new ones, down to the kernel's own structures in
/// [`sys`](uring::sys). A [`PortableOp`](uring::PortableOp), unlike an
/// [`Op`](uring::Op), is `Send`: it runs on the ring of the thread that
/// first polls it, and a [`PortableFd`](uring::PortableFd) is a plain
/// descriptor whose operations are portable ones, and which a
/// [`ReadyWait`](uring::ReadyWait) waits on to be ready.
///
/// Portable operations first polled where no runtime runs, on a thread of
/// another executor's, such as tokio's, or of `futures::executor::block_on`,
/// go to the foreign ring, which [`set_foreign_ring`](uring::set_foreign_ring)
/// sets: that of one of the program's runtimes, through its
/// [`Handle::ring`](crate::Handle::ring), say. So the portable sockets,
/// a child's pipes and its wait, and the path functions of [`fs`]
/// work from such a thread too. With no foreign ring set they fail with
/// `ENOSYS`, whose kind is [`std::io::ErrorKind::Unsupported`], so that the
/// caller can do its I/O another way. The waits of the portable sockets and
/// a child's pipes go to the foreign reactor instead where one is set and
/// the thread is one of its executor's
/// ([`set_foreign_reactor`](crate::io::set_foreign_reactor)): tokio's, say,
/// whose reactor then wakes the task as for its own sockets.
///
/// ```no_run
/// # fn main() -> std::io::Result<()> {
/// // A runtime on a thread of its own, whose ring other threads' portable
/// // operations run on.
/// let (ring, ready) = std::sync::mpsc::channel();
/// std::thread::spawn(move || {
///     ruio::Runtime::new()?.block_on(async {
///         ring.send(ruio::handle().ring().clone()).unwrap();
///         std::future::pending::<()>().await
///     });
///     std::io::Result::Ok(())
/// });
/// ruio::uring::set_foreign_ring(&ready.recv().unwrap());
/// // A thread with no runtime of its own reads a file through it.
/// let data = futures_executor::block_on(ruio::fs::read("/etc/hostname"))?;
/// # drop(data);
/// # Ok(())
/// # }
/// ```
#[cfg(ruio_uring)]
pub mod uring {
    pub use ruio_sys as sys;
    pub use ruio_uring::{
        BaselineError, Chain, Completion, Descriptor, DirectFd, Driver, Entered, Fd,
        FixedBufResolver, Link, MultiOp, Multishot, NapiConfig, Op, Operation, PortableFd,
        PortableOp, Probe, ReadyWait, RecvZcStream, RemoteRing, SentFd, SockAddr, Stats, Unparker,
        ZcRxChunk, ZcRxConfig, clear_foreign_ring, foreign_ring, ops, set_foreign_ring,
    };
}

/// What the expansions of `#[ruio::main]` and `#[ruio::test]` call.
#[doc(hidden)]
pub mod __private {
    use std::future::Future;

    use crate::{Builder, Core, Cores};

    /// Runs `future` on a new runtime.
    ///
    /// # Panics
    ///
    /// If the runtime cannot start, or `future` panics.
    pub fn block_on<F: Future>(future: F) -> F::Output {
        run(&Builder::new(), future)
    }

    /// Runs `future` on a new runtime whose clock starts paused; see
    /// [`Builder::start_paused`].
    ///
    /// # Panics
    ///
    /// If the runtime cannot start, or `future` panics.
    pub fn block_on_paused<F: Future>(future: F) -> F::Output {
        run(&Builder::new().start_paused(true), future)
    }

    fn run<F: Future>(builder: &Builder, future: F) -> F::Output {
        builder
            .build()
            .unwrap_or_else(|err| panic!("cannot start the ruio runtime: {err}"))
            .block_on(future)
    }

    /// Runs `main` on the first `count` CPUs the process may run on, or on
    /// every one, a runtime on each, and merges the outputs; see
    /// [`Cores::run`].
    ///
    /// # Panics
    ///
    /// If there are fewer CPUs, a runtime cannot start, or a `main` panics.
    pub fn block_on_cores<F, Fut>(count: Option<usize>, main: F) -> Fut::Output
    where
        F: Fn(Core) -> Fut + Sync,
        Fut: Future,
        Fut::Output: Outputs + Send,
    {
        let cores = match count {
            Some(count) => Cores::first(count),
            None => Cores::all(),
        };
        let outputs = cores
            .and_then(|cores| cores.run(main))
            .unwrap_or_else(|err| panic!("cannot start the ruio runtimes: {err}"));
        Outputs::merge(outputs)
    }

    /// What a function run on several cores can return: what the cores'
    /// outputs make together.
    #[diagnostic::on_unimplemented(
        message = "a function run on several cores returns `()` or `Result<(), E>`, not `{Self}`"
    )]
    pub trait Outputs: Sized {
        /// The cores' outputs, in core order, as one.
        fn merge(outputs: Vec<Self>) -> Self;
    }

    impl Outputs for () {
        fn merge(_: Vec<Self>) {}
    }

    /// The first error, in core order.
    impl<E> Outputs for Result<(), E> {
        fn merge(outputs: Vec<Self>) -> Self {
            outputs.into_iter().collect()
        }
    }
}

/// The attributes reject what they cannot run:
///
/// ```compile_fail
/// #[ruio::main]
/// fn main() {}
/// ```
///
/// ```compile_fail
/// #[ruio::main(threads = 4)]
/// async fn main() {}
/// ```
///
/// ```compile_fail
/// #[ruio::main(cores = 0)]
/// async fn main() {}
/// ```
///
/// ```compile_fail
/// #[ruio::main(cores = "most")]
/// async fn main() {}
/// ```
///
/// ```compile_fail
/// #[ruio::test(start_paused = 1)]
/// async fn paused() {}
/// ```
///
/// A clock is paused for one runtime, not for those of several cores:
///
/// ```compile_fail
/// #[ruio::main(cores = 2, start_paused = true)]
/// async fn main() {}
/// ```
///
/// A function run on several cores returns what their outputs can make
/// together:
///
/// ```compile_fail
/// #[ruio::main(cores = 1)]
/// async fn answer() -> u32 {
///     42
/// }
/// ```
///
/// ```compile_fail
/// #[ruio::test]
/// struct NotAFunction;
/// ```
#[cfg(doctest)]
struct AttributeErrors;
