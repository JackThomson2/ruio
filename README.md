# ruio

An async I/O runtime for Linux, built directly on io_uring: thread per
core, owned-buffer I/O, multishot operations as streams, and kernel-chosen
buffers for receives, with an API that reads like ordinary async Rust.

```rust
use ruio::buf::BufPool;
use ruio::net::TcpListener;

#[ruio::main(cores = "all")]
async fn main() -> std::io::Result<()> {
    // A listener on each core, all bound to one address.
    let listener = TcpListener::bind_reuseport("127.0.0.1:7878")?;
    let pool = BufPool::new(1024, 4096)?;
    let mut incoming = listener.incoming(); // one multishot accept
    while let Some(stream) = incoming.next().await {
        let stream = stream?;
        let pool = pool.clone();
        let _echo = ruio::spawn(async move {
            // One multishot receive, into buffers the kernel picks.
            let mut received = stream.recv_stream(&pool);
            while let Some(Ok(data)) = received.next().await {
                // Sent without waiting for the kernel to finish.
                if stream.write_behind(data).await.is_err() {
                    break;
                }
            }
        });
    }
    Ok(())
}
```

## Status

The milestones of [DESIGN.md](DESIGN.md), M0 to M7, are done: the driver,
the executor, buffers, networking, files, thread per core, and adapters
for the ecosystem's I/O traits. The crates are not published yet, as no
license has been chosen.

The io_uring build needs Linux 6.10 or later, which it checks by capability rather than
by version, and the Rust toolchain that `rust-toolchain.toml` pins
(1.97.1). On Windows ruio runs on an I/O completion port, a proof of
concept: `ruio::net` has TCP and UDP sockets, with the futures'
timeouts, the sockets taken from the standard library, and streams of
data and of datagrams received into a pool, `ruio::fs` has files,
`ruio::buf` the pool, and `ruio::io` the traits both implement there;
the portable sockets and file, which are `Send`, `ruio::process`, which
spawns children and waits for them, and `ruio::signal`, which delivers
the console's Ctrl+C and its other control events, are there too, all
under the names and with the signatures they have on Linux; `Cores`
pins its threads there as on Linux, a stream moves from one core to
another, and sockets on different cores share a local address with
`TcpListener::bind_reuseport` or `UdpSocket::bind_reuseport`.
`net::portable::TcpListener::bind_reuseport` joins the same Windows TCP
accept queue as thread-local listeners in the process. Bind `:0` once,
then give each peer the assigned address. A shared listener exported
with `into_std()` stays nonblocking so other acceptors can keep polling.
`ruio-compat` adapts the streams and files, its portable adapter, client
and tokio's reactor included, so that hyper and rustls run there.
To wait for portable socket readiness, file I/O, child pipes or child exit
from another thread, call `ruio::io::set_foreign_handle_port()` inside a
ruio runtime that will keep driving its port. Sockets still prefer an
applicable foreign reactor (such as Tokio's on its workers). A plain
thread can use the selected port without entering either runtime; ruio
starts no dedicated waiter thread. With no live backend, a new wait
returns `Unsupported`.
For protocols that make their own UDP message calls, use
`net::portable::UdpSocket::from_std` on Windows, Linux, macOS, iOS or watchOS.
It keeps the original socket and its options. `poll_recv_ready` and
`writable().await` report readiness; `try_io` runs the caller's nonblocking call
and clears only its direction on `WouldBlock`. The socket implements `AsSocket`
on Windows and `AsFd` on Unix. No packet or metadata is copied by the adapter.

For native packet I/O, adopt the same bound socket with
`net::UdpSocket::from_std_with_messages(socket, options)`. Use the returned
socket capabilities, not the OS name, to choose a batch size. `send_msg`
accepts an owned buffer and per-send source IP, ECN and segment size. It
never retries a failed segmented send as one datagram. `recv_msg_stream`
yields one pool lease plus `UdpRecvMeta`; size each slot for
`caps.receive_payload_capacity(largest_datagram)` plus headroom
(256 extra bytes covers the current backends).
`message.stride()` is
`Some(0)` for one empty datagram and `None` when payload or control data
was cut short. Do not use a peer-only receive on a GRO-enabled socket.

On native Windows, `send_msg` uses a per-message Winsock segmentation
control when supported; it never sets a socket-wide send size. A nonzero
inherited send size is rejected rather than silently splitting an ordinary
datagram. Set `UdpRecvOptions::gro` at setup to allow receive coalescing.
RUIO requests at most 65,527 aggregate bytes, or preserves an already-set
limit. Size a pool slot for that byte limit and the largest single
datagram you accept: Windows limits bytes, not the number of packets.
Only metadata-aware receives may consume from a coalescing socket,
including through duplicates. Do not race socket-option changes through
another handle with I/O. On Wine, batching stays off.

[`udp_message_owner`](crates/ruio/examples/udp_message_owner.rs) shows the
ownership boundary for a QUIC adapter. Keep the socket and leases on their
I/O runtime; clone a `UdpSender` per foreign sender. `poll_send` copies
only after reserving capacity. `Ready(Ok(()))` is acceptance, **not** a
kernel completion: the owner processes that queue item even if its sender
is never polled again. On receive, wait for one lease and drain ready leases
into the supplied slots; count slots, not bytes or GRO segments. If the
protocol's receive poll runs on another thread, `message.into_owned()`
releases the local lease and gives you a `Send + Sync` `OwnedUdpMessage`
for a bounded channel, not a pointer into a protocol buffer. The readiness
adapter remains available for callers that prefer to do borrowed I/O
synchronously.

On `fs::portable::File`, `read`, `write`, `read_at` and `write_at` accept
`.timeout(duration)`. If Windows cancels the transfer at its deadline,
it returns `TimedOut` with the original buffer. A timed-out write is not
a guarantee that no bytes were written.
Both Windows file types reserve storage with `allocate(offset, len)` on
ordinary writable local files. They return `Unsupported` rather than
treating a sparse hole or an unavailable reservation as allocated space.
Serialize allocation with changes to size or backing, including after a
blocking-pool call times out.

TCP connects, local and portable, race the addresses a host name resolves
to as Happy Eyeballs does (RFC 8305): IPv6 and IPv4 take turns, and the
next address starts once the latest has gone unanswered for 250 ms, so an
address that never answers holds a connect up a quarter of a second
rather than over a minute. On macOS, iOS and watchOS the first attempt
starts on the first address the lookup finds, an IPv6 one or, once IPv6
has been waited for 50 ms, an IPv4 one, and the addresses found later
join the race.

On macOS, iOS and watchOS the default engine is kqueue. TCP connects
resolve hostnames through mDNSResponder, waited on by the runtime's kqueue
with no thread; listener binds resolve synchronously and
try addresses in order. `TcpListener::bind_reuseport` lets runtime threads
in one process accept from a single listening socket. An idle runtime does
not strand connections in a private queue.

On Android the engine is epoll, as Android's SELinux policy refuses
io_uring to apps. An app's seccomp filter kills the process for a system
call that bionic does not list rather than failing it, so ruio needs
Android 11 (API level 30) or later, whose list has `pidfd_open`, which a
child process is waited for with. Before Android 15, whose list is the
first with `epoll_pwait2`, the engine parks with `epoll_wait`, to the
millisecond. `Builder::qos` sets a thread's timer slack as on Linux, and
its disk priority on 64-bit Android alone, as 32-bit Android does not
list `ioprio_set`; Android's kernel refuses an unprivileged thread the
utilization clamps.

On macOS, `Cores::all()?.affinity_hints(true)` asks the scheduler for
cache locality. Workers with the same selected CPU number request the same
tag; the number does **not** identify a physical CPU. This is opt-in because
changing Mach thread policy can clear a worker's requested QoS class.
If the kernel does not support affinity sets, as on current Apple Silicon,
workers still run normally. `spawn_on` always selects a runtime, not a CPU.

On macOS, iOS and watchOS, `Builder::qos` puts a runtime's thread, or each of a
`Cores` run's, in a quality-of-service class, after any affinity hint. A
thread the program starts runs at the default class, which waits longer
for a core under load: on a busy M2 Pro, a 1 ms kqueue timeout averaged
2.1 ms and once took 17 ms, and at `Qos::UserInteractive` 1.13 ms at most
1.18. A higher class costs energy, so it is the program's choice. At
`Qos::Utility` and `Qos::Background` a runtime's timers fire as late as
the system lets those classes' own, so that the runtime wakes less often:
a 1 ms sleep takes about 4 ms and 30 ms, and a thousand tasks sleeping 1
to 50 ms woke the runtime 60% and 97% less often than at the default
class.

On Windows, `Builder::qos` sets the same classes as Windows has them: the
two the user waits on raise the thread's priority and keep Windows from
throttling it, `Qos::Utility` has Windows run it at EcoQoS, on efficient
cores at an efficient speed, and `Qos::Background` puts it in background
mode too, at the lowest priority for the processor, the disk and memory.
At those two the runtime's timers come at the ticks of Windows' timer,
some 16 ms apart, as the thread's own waits do: a hundred tasks sleeping
50 to 250 ms at a time woke one runtime 87% less often than at the default
class, and eight at 88% fewer moments, the ticks.

On Linux, `Builder::qos` sets what an unprivileged thread may set and set
back: the utilization the scheduler reckons it to need, clamped up for
the classes the user waits on and down for `Qos::Utility` and
`Qos::Background`, where the kernel has the clamps, so that the thread
runs on a fast core or an efficient one; at those two, a lower priority
for the disk; and timer slack, 4 ms and 30 ms at those two, by which the
ring's timer comes late as the thread's own sleeps do. The same hundred
tasks woke one runtime 50% and 88% less often than at the default class.
A setting the kernel lacks or refuses is left out. A child process spawned
with `process::Command::qos` runs in a class as well, and at those two at
a nice value of 10 and 19, which it has no need to take back.

A sleep or interval given a tolerance with `set_tolerance` may end that
much late, so that the runtime wakes once for the timers due within each
other's tolerance, and, on macOS and iOS, the system wakes the thread
together with other programs' work. A hundred tasks sleeping 50 to 250 ms
at a time woke the process 79% less often with a tenth of each sleep as
its tolerance, and 90% less with a quarter, the sleeps ending 6 and 12 ms
late on average. Elsewhere a runtime wakes at the roundest time within
the tolerances, which a process's other runtimes share where theirs
overlap: on Linux the same tasks woke one runtime 72% and 85% less often,
the sleeps ending 4.6 and 8.7 ms late, and spread over eight runtimes,
woke them at 75% and 88% fewer moments. On Windows tolerances that leave
room for a tick of the system's timer, some 16 ms, end the wait at a tick,
when Windows ends the other waits due by then, rather than at a moment of
the runtime's own; the same tasks woke one runtime 73% and 86% less often.

iOS has the same engine and the same `net`, `io`, `fs`, `process` and
`signal`, built for `aarch64-apple-ios` or, for the simulator,
`aarch64-apple-ios-sim`. The affinity hints are macOS's alone. An app's
sandbox does not let it start other processes, so `process::Command`
fails on a device; the simulator allows it.

watchOS has them too, built for `aarch64-apple-watchos` or, for the
simulator, `aarch64-apple-watchos-sim`. `arm64_32-apple-watchos`, which
watches ran before watchOS 26 and models before the Series 9 and the
Ultra 2 still do, has no standard library from rustup; it builds with
nightly's `-Zbuild-std`. As on iOS, `process::Command` fails on a device,
and as watchOS has no `fork`, a command that needs one, with `pre_exec`, a
user, a group or a `PATH` of its own for a bare program name, fails with
`Unsupported` on the simulator too.
On a watch, watchOS keeps BSD sockets, `net`'s TCP and UDP among them,
off the network, though the simulator does not: a watch app reaches the
network through URLSession or the Network framework
([TN3135](https://developer.apple.com/documentation/technotes/tn3135-low-level-networking-on-watchos)).

[`ruio-watch`](crates/ruio-watch) is a separate, opt-in app adapter. Its
[`companion` feature](crates/ruio-watch/Companion.md) exchanges snapshots,
ordered transfers, files and immediate messages with the paired device's app.
Its [`refresh` feature](crates/ruio-watch/README.md) runs one complication
update per watchOS grant; [`motion`](crates/ruio-watch/Motion.md) delivers
whole accelerometer batches during a workout. None of them replaces kqueue
or keeps a suspended app running.

Local TCP and Unix streams offer `read_exact`, `write_all` and
`write_all_vectored`. Accepts and owned-buffer transfers support `.timeout()`;
a timed-out transfer returns its buffer, including any prefix already read.
`write_behind` admits one ordered write at a time on the socket's runtime.
Later writes, `flush` and `shutdown` wait for it and report a send failure.

`ruio::net` also offers both unconnected and connected UDP.
Use `send_to` and `recv_from` for individual addresses, or `connect` to
select a peer for `send` and `recv`. Each operation transfers one datagram
and returns the supplied buffer, including on error or timeout.
For a multi-runtime server, call `UdpSocket::bind_reuseport` on each
runtime with the same local address. If the first bind uses port zero,
pass its `local_addr()` to the others. While membership and peers are
unchanged, unicast packets from one sender go to the same member. Each
member has its own sending socket, connected peer and bounded receive
queue. This is routing within one process, not CPU pinning or a guarantee
of equal load. Ordinary `bind` uses no routing thread or queue.

`UnixListener` and `UnixStream` support pathname connections and connected
pairs, with owned-buffer reads, writes and half-close. `UnixDatagram`
supports connected pairs and pathname-addressed messages. An empty packet
is one message, not EOF; dropping a pending receive leaves the packet queued.
`ruio::io::AsyncFd` waits for readiness and implements owned-buffer reads
and writes on nonblocking sockets, anonymous pipes and character devices
that honor nonblocking I/O. Its `async_io` runs the owner's own
nonblocking call, waiting only after one would block, on readiness kept
without a change to the queue for each wait, which `readable()` makes.
`io::portable::AsyncFd` instead gives a movable task a readiness guard for
its own syscall. Read and write interests can be combined; priority and
error interests return `Unsupported`. It can also observe a caller-owned
kqueue for `READABLE` alone. Its guards use native kqueue filters, not the
foreign socket reactor.

`ruio::fs::File` implements the same `AsyncRead` and `AsyncWrite` traits
on blocking workers, so it can be used with `ruio::io::copy`.
`File::allocate(offset, len)` reserves space on regular files where the
filesystem can verify the extents. It does not fill existing holes.
Serialize it with file growth or truncation; a dropped or timed-out call
may still extend the file. Paths can be read, written, renamed, copied,
linked and removed. Use `fs::read_dir` and `next_entry` to list a directory in batches,
or consume it as a `Stream` with the `futures` feature. On macOS, iOS and
watchOS, use `fs::read_dir_with_file_type` when you also need types. Each result
carries the ordinary `entry` and its non-following `file_type` snapshot (or its
lookup error), collected in the same refill job. A type error does not
stop iteration, and `entry.metadata().await` still makes a fresh lookup.

`fs::portable::File` supports owned-buffer I/O across threads, including
`read_exact_at` and `write_all_at`, without a ruio runtime. Dropping a
future does not cancel a submitted job. For poll-based reads, writes and seeks, use
`ruio_compat::PortableCompat::new(file)` with Tokio or futures-io. Flush
waits for an accepted write; use `sync_all` after flushing for durability.
`ruio_compat::Compat` provides Tokio, futures-io and Hyper I/O for local
TCP and Unix streams. To hand a local TCP connection to another `Cores`
worker, call `stream.send_to(index).await`. It finishes any accepted
write-behind and returns a `Send` token, or the error and original stream.
Pass the token to `handle_of(index).spawn_with` and call `sent.receive()`
inside the destination task. Further I/O waits on that runtime's kqueue;
dropping the token instead closes the connection.

For a task that can move **while I/O is pending**, use the
`TcpStream`/`TcpListener` or `UnixStream`/`UnixListener` in `ruio::net::portable`.
Portable Unix streams can connect by pathname or be created as a pair.
Use `ruio_compat::PortableCompat::new(stream)` for poll-based traits.
Inside ruio, portable reads, writes and accepts use the polling runtime's
kqueue. To use those sockets on Tokio threads, enable `ruio-compat`'s
`tokio-reactor` feature and install the reactor once:

```rust
ruio::io::set_foreign_reactor(&ruio_compat::TokioReactor);
```

The socket registers on its first wait on an I/O-enabled Tokio runtime,
not on construction. For threads with no reactor, call
`ruio::io::set_foreign_kqueue()?` **inside a ruio runtime that you keep
driving**. This designates its kqueue process-wide; it does not start a
thread. Portable sockets and child pipes use it when no reactor takes a new
wait. Portable `AsyncFd` uses it directly off-runtime, including on Tokio.
`clear_foreign_kqueue()` removes the setting for new waits; it does not
cancel existing ones. Without a live target, immediate I/O still works but
a wait returns `Unsupported`. Local sockets and datagrams remain thread-local.

For a Hyper client **on ruio**, enable the independent `client` feature.
`ruio_compat::client` provides the TCP `Connector` and a `builder()`
with ruio's executor and timer. Neither needs Tokio's reactor.

`ruio::process::Command` spawns children, captures stdout and stderr, and
waits without blocking a runtime thread. Dropping a pending wait preserves
the exit status. Dropping the child leaves it running and arranges to reap
it; `kill_on_drop(true)` kills just that child, not its process group.
The parent's pipe ends support owned-buffer I/O and `PortableCompat`.
`ruio::signal::ctrl_c()` waits for the next interrupt, and
`signal(SignalKind::terminate())` subscribes to SIGTERM. Listeners can
move between runtimes; repeated arrivals of the same kind can coalesce.

Local TCP and Unix listeners offer `incoming()`. On streams and datagram
sockets, `recv_stream(&pool)` yields bundles of leased buffers; UDP's
`recv_from_stream(&pool)` also reports the sender and whether the packet
was truncated. Idle sockets hold no buffer. If every buffer is leased,
the next receive waits for one to return. `File::read_stream(&pool)`
yields one lease per blocking-pool read at the file's shared position.
These streams support `next()` directly and futures-core's `Stream` and
`FusedStream` with the `futures` feature. They do not require kernel
multishot operations.

On any target, building with `RUSTFLAGS='--cfg ruio_engine="park"'` selects
the executor and shared buffer types, but no `ruio::net`, `io` or `fs`.

On Linux, `RUSTFLAGS='--cfg ruio_engine="epoll"'` builds for an engine on
epoll in place of io_uring, for the kernels and sandboxes that cannot run a
ring. `ruio::io::AsyncFd` waits for nonblocking descriptors and reads and
writes owned buffers. `ruio::io::portable::AsyncFd` lets a task wait on
any runtime thread and make its own nonblocking calls. `ruio::net` offers
TCP and Unix streams and listeners, their `net::portable` counterparts,
UDP sockets and Unix datagrams. A UDP socket sends and receives datagrams
one at a time or several in a call (`sendmmsg`, `recvmmsg`), with the
packet metadata, segmentation and coalescing that the io_uring build
has. `net::portable::UdpSocket` waits for an adopted socket's readiness
around its owner's own calls. The I/O traits, buffered readers and
writers, `copy` and local buffer pools are available. `ruio::fs` runs on
the blocking pool, as it does on macOS, since epoll watches no regular
file: `File`, which is `Send` and `Sync` and is `fs::portable::File` too,
its pooled `read_stream`, the functions that take a path, and `read_dir`
with `read_dir_with_file_type`. A read of what the page cache holds needs
no job: it is made where it is polled, with `preadv2` and `RWF_NOWAIT`.
`File::allocate` is `fallocate(2)` there, which fills holes. Direct and
polled files, registered buffers, vectored and linked operations stay
with io_uring. `ruio::process` spawns children through the standard
library, with nonblocking pipes, and a thread of the process reaps them:
it is told of each exit through a pidfd where the kernel has them (Linux
5.3), and looks for it on a timer where it has none. Signalling a child
or its group through a pidfd of its own, and the sessions that ruio
spawns a child into itself, stay with io_uring. `ruio::signal` delivers
Unix signals to tasks through a thread of the process, as on macOS, and
listens for the kinds the io_uring build does. `ruio-compat` adapts the
build's streams as it does on macOS: `Compat` a local TCP or Unix stream,
and `PortableCompat` the portable streams, a child's pipes and the
portable file; its `client` feature runs hyper-util's client on the
portable streams, and `tokio-reactor` has them wait on tokio's threads.
Its examples receive into a pool, which that `Compat` does not, and are
for the io_uring build. Neither build compiles the other's engine.

On macOS, iOS and watchOS, to echo one TCP connection until EOF, reusing the
received buffers:

```rust
use ruio::buf::BufPool;
use ruio::net::TcpListener;

#[ruio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:7878")?;
    let (stream, _) = listener.accept().await?;
    let pool = BufPool::new(4, 4096)?;
    let mut received = stream.recv_stream(&pool);
    while let Some(chunk) = received.next().await {
        stream.write_all_vectored(chunk?).await.0?;
    }
    Ok(())
}
```

## Buffered I/O

`ruio::io::{BufReader, BufWriter, BufStream}` wrap owned-buffer I/O.
They default to 8 KiB per direction. Use `fill_buf` and `consume` to parse
bytes in place, `read_until` for binary records, or `read_line` to append
a UTF-8 line to a reusable string. `read_line_ref` borrows a line, including
the newline, until the next mutable access. Only lines crossing a buffer
boundary need scratch space. `lines().next_line()` returns an owned string
without the LF or CRLF.

```rust
use ruio::io::{AsyncRead, AsyncWrite, BufStream};

async fn reply<S: AsyncRead + AsyncWrite>(stream: S) -> std::io::Result<()> {
    let mut stream = BufStream::new(stream);
    if stream.read_line_ref().await? == "ping\n" {
        stream.write_bytes(b"pong\n").await?;
        stream.flush().await?;
    }
    Ok(())
}
```

For a stream of records, `read_lines()` borrows complete lines in batches.
One `await` supplies a synchronous iterator. Each item is a UTF-8 result
with its terminator intact. The entire batch is consumed even if you stop
iterating early; use `read_line_ref` when you need to stop at a delimiter.

```rust
async fn count<R: ruio::io::AsyncRead>(source: R) -> std::io::Result<usize> {
    let mut reader = ruio::io::BufReader::new(source);
    let mut bytes = 0;
    while let Some(lines) = reader.read_lines().await? {
        for line in lines {
            bytes += line?.len();
        }
    }
    Ok(bytes)
}
```

To encode a fixed-size record, `writer.write_record(len, |dst| { ... })`
provides a zeroed slice inside the output buffer. An encoder error leaves
the record uncommitted. `len` cannot exceed the write buffer's capacity.

Use `write_bytes` for short borrowed slices and `AsyncWrite::write_all`
for large owned buffers that can go straight to the sink. Flush explicitly
before waiting for a response, dropping a writer or calling `into_inner`.
Neither reads nor drop flush output.

`cargo run --release -p ruio-bench --example buffered` compares in-memory
line reading and buffered writes with Tokio using identical buffer sizes
and records. It reports medians from 11 alternating samples. The borrowed
line comparison avoids the copy into a caller's string; `read_line` on
both sides includes it. Batch results also borrow lines; compare them
with ruio's borrowed row to isolate the cost of per-line async calls.
The owned large-write case reuses an existing buffer, not an allocation
per record.

Append `-- --io` for cached file reads and TCP. The last two comparisons
use ruio on both sides: batched versus individual TCP lines, then a
two-buffer receive pool with `write_behind` versus buffered echo. Echo
checks the exact returned bytes, not just throughput. The pool uses the
native backend (multishot on io_uring, readiness on kqueue); it does not
change the semantics of a generic buffered writer.

## Optional Linux I/O paths

These are native io_uring APIs. The ordinary file, socket and splice paths
still work on the Linux 6.10 baseline.

- `File::read_vectored_at` scatters one read into owned buffers;
  `write_vectored_at` gathers one write from them. Both return the buffers
  and actual byte count, which can be short. `read_vectored_fixed_at` and
  `write_vectored_fixed_at` operate on ranges of **one** registered buffer
  and return `Unsupported` without the corresponding opcode (Linux 6.15).
- `TcpListener::bind_ring(addr, backlog).await` creates a listener through
  the ring (6.11). `io::pipe_ring(flags, direct).await` creates both pipe
  ends, optionally as registered file slots (6.16). These explicit calls
  return `Unsupported` if unavailable; synchronous listener setup and the
  per-thread pipe cache used by `splice` are unchanged.
- On a direct TCP or Unix stream, `local_addr` and an uncached `peer_addr`
  use the socket-name ring command when available (6.19). Older kernels
  use a temporary process fd. Plain sockets still use their syscalls.
- To busy-poll for packets, call `ruio::driver().set_napi(Some(config))`
  with a `ruio::uring::NapiConfig`; pass `None` to turn it off. This trades
  CPU for potential wake-up latency and does not require zero-copy receive.

For TCP zero-copy **receive** (6.15), start a runtime with
`Runtime::builder().zc_rx(config).build()?`, passing a `ruio::uring::ZcRxConfig`
for a dedicated RX queue. Registration requires `CAP_NET_ADMIN`, pinned
memory, and [NIC setup and flow steering](https://docs.kernel.org/networking/iou-zcrx.html);
an unsupported or misconfigured queue makes runtime construction fail rather
than silently selecting a different mode. Call `stream.into_recv_zc().await?` to consume a
connection, then `next().await` for immutable chunks. Drop each chunk when
finished to return its memory. Other connections can still receive normally.

On a machine with a prepared, reserved RX queue, set `RUIO_ZCRX_IFINDEX`
and `RUIO_ZCRX_QUEUE`, then run
`cargo test -p ruio-uring --test zcrx -- --ignored`. This exercises
registration and payload lifetime using loopback. To establish NIC
zero-copy performance, send traffic from another machine to the steered
queue; loopback can copy data into the same registered area.

## Timers outside a ruio worker

Use `ruio::time::sleep` on a ruio worker. For a future polled on a plain
thread, in a blocking job, or on another executor, pass it the `Handle`
of a runtime that will keep running `block_on`:

```rust
use std::{io, time::Instant};

async fn wait_off_worker(clock: &ruio::Handle, deadline: Instant) -> io::Result<()> {
    clock.sleep_until(deadline).await
}
```

The polling thread needs neither Tokio nor a foreign io_uring ring. The
deadline stays on the chosen runtime even if the future moves. Use
`clock.sleep(duration)` for a relative delay, or `reset(deadline)` to reuse
the sleep. Dropping it cancels the pending timer. If the owner shuts down
before delivering an armed timer, the waiter wakes with `BrokenPipe`.
This works on io_uring, IOCP, kqueue and the no-I/O park engine.

## Tests with a paused clock

A test of a timeout, a backoff or a keep-alive need not wait the time out.
`#[ruio::test(start_paused = true)]` runs a test on a runtime whose clock is
paused: whenever the runtime has nothing else to do, the clock moves on to
the next timer, which fires, so an hour's wait is over at once, and ends at
an instant the test can name.

```rust
use std::time::Duration;

use ruio::time::{self, sleep, timeout};

#[ruio::test(start_paused = true)]
async fn a_slow_reply_times_out() {
    let start = time::now();
    let slow = sleep(Duration::from_secs(60));
    assert!(timeout(Duration::from_secs(30), slow).await.is_err());
    assert_eq!(time::now() - start, Duration::from_secs(30));
}
```

`time::now()` reads the runtime's clock, which `Instant::now()`, the
system's, does not follow. `time::pause()` pauses the clock of a runtime as
it runs, `time::advance(duration)` moves a paused clock on by hand, and
`time::resume()` has it run again; `Builder::start_paused` builds a runtime
with its clock paused, and `#[ruio::main(start_paused = true)]` runs a
`main` on one. The clock does not wait for what only real time brings: a
reply from another thread, or a file operation on io_uring, is still on its
way when the runtime runs out of work. Hold the clock across such a wait
with `let _held = time::hold();`, as the blocking pool does for the jobs it
is given.

## Energy on iOS and watchOS

A phone or a watch pays for each time its CPU wakes and for each core kept busy.
ruio keeps its own share small, and leaves the choices that trade speed
for battery to the app:

- An idle runtime does not wake: it sleeps in `kevent` until I/O, a timer
  or another thread needs it. A timer costs one wake-up, at its deadline,
  and timers due close together share one.
- Give a timer whose moment matters little, a refresh's, a poll's or a
  keep-alive's, a tolerance with `Sleep::set_tolerance` or
  `Interval::set_tolerance`: a tenth of its time or more, as Apple
  suggests. The runtime then wakes once for the timers due within each
  other's tolerance, and the system wakes the thread with other programs'
  work (see Status above).
- Give each runtime the class of its work with `Builder::qos`: what the
  user is waiting for at `Qos::UserInitiated`, and syncing, prefetching
  and uploads at `Qos::Utility` or `Qos::Background`. At those two the
  system prefers its efficiency cores for the thread and lets its timers
  fire late, so that it wakes far less often (see Status above), which suits
  work no one is watching. The file I/O, name lookups and
  `spawn_blocking` jobs a runtime hands to the blocking pool run in the
  runtime's class too, and a `blocking::Pool` built with `qos` runs all
  its jobs in a class of its own: `Qos::Background` for what an
  interactive runtime hands off that nothing waits on.
  When a lower-class thread temporarily needs to run urgent work,
  `Qos::raise` returns a `QosGuard` that keeps the thread at least at that
  class until dropped, then restores its previous class.
- Use few runtimes. `Cores::all()` starts one on every CPU, which suits a
  server; in an app, work spread over many runtimes keeps more cores awake
  than the same work on one or two. A plain `#[ruio::main]` runs one, and
  `Cores::cpus([0, 1])` two.
- Do not spin. `Builder::spin` does nothing on kqueue, and a
  `blocking::Pool` built with `spin` keeps one of its threads polling for
  the next job; the shared pool does not.
- Keep blocking work to few threads. The shared pool, which runs the
  file I/O, makes a thread for each job that finds none idle, up to 64 on
  iOS and watchOS, as many as the system lets an app's concurrent
  dispatch queues run; `blocking::Builder::build_global` sets a lower
  limit, before the pool's first use.
- Order writes rather than flush them. `File::sync_all` and `sync_data`
  have the device flush its whole cache (`F_FULLFSYNC`), which costs time,
  energy and wear; writes that need only land in order, a journal's before
  its change, take `File::sync_barrier` (`F_BARRIERFSYNC`), as Apple
  advises, which took a seventh of the time on an M2 Pro.

## Crates

| Crate | What it has |
|---|---|
| [`ruio`](crates/ruio) | The runtime: `Runtime`, `Cores`, `spawn`, `spawn_on`, `spawn_blocking`, `JoinSet`, which holds tasks of other cores too, `pin!`, which pins a future in the place it is made in, `time`, `sync`, `net` and `fs`, whose I/O runs on the thread's ring, links, allocation, range syncs and advice included, `io`, the owned-buffer traits they share, with `copy`, `splice` and `AsyncFd` for any other descriptor, `signal`, and `process`, which spawns child processes and waits for them on the ring; the path functions of `fs`, `read_dir` among them, everything in `process`, the sockets of `net::portable`, the file of `fs::portable`, which also reads, writes and seeks through poll methods as tokio's file does, and `io::portable::AsyncFd`, shaped as tokio's, are `Send`, running on the ring of whichever thread polls them, and where no runtime runs, on a tokio worker say, on the foreign ring `uring::set_foreign_ring` sets, failing with `Unsupported` if none is set, while the portable sockets and a child's pipes wait there on the executor's own reactor once `io::set_foreign_reactor` sets one, as `ruio-compat`'s `TokioReactor`; with the `futures` feature, every stream implements futures-core's `Stream`; on Windows, `net`, `fs` and `io` but for what only a ring or Unix has, with the portable sockets and file and the foreign reactor, `process`, `signal`, which delivers the console's control events, and `buf`'s pool of buffers, on the I/O completion port, under the same names and signatures |
| [`ruio-compat`](crates/ruio-compat) | `Compat`, which gives ruio's streams, files and `AsyncFd`s the `AsyncRead`, `AsyncBufRead` and `AsyncWrite` of `tokio::io` and of futures-io, and hyper's own I/O traits, for hyper, rustls and the rest of the ecosystem; `Executor`, which runs hyper's HTTP/2 on ruio's tasks; `Timer`, which gives hyper ruio's timers for its timeouts; `PortableCompat`, which gives the portable streams and a child's pipes those traits with no buffers of its own, and the portable file them and `AsyncSeek`; and, with the `client` feature, a connector that runs hyper-util's client on them; on Windows, a `Compat` for TCP streams and files, built on the traits of `io`, with `Executor` and `Timer`, and `PortableCompat`, the client and `TokioReactor` as on Linux |
| [`ruio-executor`](crates/ruio-executor) | The per-thread scheduler, tasks, timers and the thread-per-core builder, over the engine chosen at build time: io_uring on Linux, or epoll where the build asks for it, epoll on Android, kqueue on macOS, iOS and watchOS, IOCP on Windows, park elsewhere or when forced |
| [`ruio-kqueue`](crates/ruio-kqueue) | The engine of macOS, iOS and watchOS and its descriptor readiness registrations |
| [`ruio-epoll`](crates/ruio-epoll) | An engine on epoll, for Android and for the Linux systems that cannot run io_uring, its descriptor readiness registrations and the waits that follow a task to the engine polling it, behind `ruio::io::AsyncFd` and `ruio::io::portable::AsyncFd` |
| [`ruio-readiness`](crates/ruio-readiness) | The source that the readiness engines, on kqueue and on epoll, compile in common: the waits that follow a task to the engine polling it. No crate depends on it; its tests run the source over a queue with no kernel behind it |
| [`ruio-engine`](crates/ruio-engine) | The contract between the executor and its I/O engine, a check that an engine keeps it, and the park engine |
| [`ruio-iocp`](crates/ruio-iocp) | The I/O completion port engine of Windows, files, named pipes and TCP and UDP sockets that read and write through it with owned buffers, operations that time out, streams that move from one engine's port to another's, and a pool of buffers that streams, UDP sockets and files read into; and, in `portable`, waits for handles and sockets that any thread may hold and poll, and the sockets, pipes and file reads and writes that any thread makes: a proof of concept |
| [`ruio-buf`](crates/ruio-buf) | The buffer traits, slices and aligned buffers shared by every engine; the optional thread-local pool used by kqueue and IOCP |
| [`ruio-uring`](crates/ruio-uring) | One io_uring ring: operations, the futures that run them, pools and registered buffers, registered files, the capability probe |
| [`ruio-sys`](crates/ruio-sys) | The kernel's io_uring ABI and system calls |
| [`ruio-macros`](crates/ruio-macros) | `#[ruio::main]` and `#[ruio::test]` |
| [`ruio-bench`](crates/ruio-bench) | Benchmarks against tokio and fio |

## hyper, rustls and the rest

`ruio-compat` adapts a `TcpStream` or a `UnixStream`, a `File` or an
`AsyncFd` to the poll-based traits that most of the ecosystem takes its I/O
through; tokio's traits need none of tokio's runtime. The adapter has
hyper's own traits too, so hyper serves it as it is, `Executor` runs hyper's
HTTP/2 on ruio's tasks, and tokio-rustls runs TLS over it.
`PortableCompat` does the same for the portable streams, which are `Send`,
with no buffers of its own, and with the `client` feature
`ruio_compat::client` runs hyper-util's client on them on Linux, Windows
and macOS. On Windows
`Compat` adapts a `TcpStream` or a `File` with a buffer of its own.
Use `Compat::with_pool(&pool, stream)` to receive TCP data into a shared
buffer pool instead. Hyper and tokio-rustls run over either adapter;
`PortableCompat`, the client and `TokioReactor` are there too. `Timer`
gives hyper ruio's timers, with which it times out a client that is slow
to send a request's head:

```rust
let io = Compat::with_pool(&pool, stream);
hyper::server::conn::http1::Builder::new()
    .timer(Timer::new())
    .serve_connection(io, service_fn(serve))
    .await?;
```

Three examples serve HTTP/1.1, HTTP/2 and HTTPS on every core:

```text
cargo run --release -p ruio-compat --example hyper
curl http://127.0.0.1:3000/

cargo run --release -p ruio-compat --example http2
curl --http2-prior-knowledge http://127.0.0.1:3000/

cargo run --release -p ruio-compat --example rustls
curl --insecure https://127.0.0.1:3443/
```

## Performance

On a Xeon Platinum 8488C with Linux 7.0, over loopback (see
[Benchmarks](DESIGN.md#benchmarks) for the loads and the full tables):

- **TCP echo**, one core: ahead of tokio from 256 connections on, by up to
  13%, and level with fewer, bar 64 KiB messages, where it is 10% to 17%
  ahead at every connection count; with one connection, a runtime that
  spins before it parks (`Builder::spin`) makes twice tokio's round trips,
  with half the tail latency.
- **4 KiB `O_DIRECT` random reads**: 8% to 14% ahead of fio's io_uring
  engine at every queue depth, and polled, on a device with poll queues
  (`OpenOptions::polled`), 10% to 18% ahead of fio's polled engine, reading
  up to 14% more a second than through interrupts. It was within 5% of fio
  when first compared; the runtime's own paths, and submitting reads 32 to
  an entry into the kernel as a block plug takes them, made up the rest.
- **Across cores**: linear up to 16 cores, and up to 96 within 8% of what
  the host gives a busy loop.
- **hyper, HTTP/1.1**, one core, through the adapters, receiving into a
  pool: level with hyper on tokio with one connection, 1% to 8% ahead from
  256 connections on, and 3% behind at 16, where the difference is cache
  lines the client's core hands the server's for each wake, not the
  runtime's own work.
- **hyper, HTTP/2**, one core, each stream a task of ruio's executor: level
  with hyper on tokio in requests a second with 1, 16 and 256 connections of
  32 streams, with a 99th percentile 6% to 12% shorter.
- **The runtime itself** (`ruio-bench micro`): a task's turn of the loop, a
  spawn and its join, a timer armed and dropped, and a wake on the task's
  own thread cost no locked instruction. Against tokio's current-thread
  runtime, spawning and joining a task runs 8.8 times as fast, and 10.2
  through a join set, a yield 16 times, arming and dropping a timer 5.3
  times, a channel round trip 5.4 times, 9.2 through the channels for one
  thread, an uncontended async mutex 2.1 times, a round trip through
  unbounded channels 4.7 times, through broadcast channels 3.1 and through
  watch channels 4.0, two tasks meet at a barrier 6.3 times as often,
  arming a wait for a cancellation token and dropping it runs 2.3 times as
  fast as tokio-util's, a closure sent to the blocking pool and its output
  awaited make 2.9 times the round trips of tokio's `spawn_blocking`, 858k
  a second with the pool and the runtime spinning, and a directory of a
  thousand entries lists 2.4 times as fast as through `tokio::fs::read_dir`.
  `pin!` pins a 4 KiB future in the task's state as a library's function
  builds it there, in 2 ns, where tokio's `pin!` has it built on the stack
  and copies it, in 26.
  Nothing blocks the runtime's thread: host names resolve and directories
  are read on the blocking pool, directories read ahead so that a task
  taking the entries waits for the pool once. A relay between two
  connections moves 1.4 times as many 64 KiB chunks with `io::splice`,
  which keeps the bytes in the kernel, as with `io::copy`, itself 1.4 times
  tokio's, and a cached file goes into a connection at 13.6 GB/s, 14 times
  as fast as tokio copies it from its `File`. A wait for a foreign
  descriptor's readiness through `AsyncFd` runs 1.3 times as fast as
  tokio's, and a signal raised and received 1.3 times, each near the floor
  of its system calls. With the `futures` feature, a channel's values driven
  through `StreamExt` come at the same rate as through the channel's own
  `recv`, a round trip 4.9 times as fast as tokio's through tokio-stream. A
  socket option on a plain stream is the system call it always was, level
  with tokio's; on a direct descriptor, which only the ring can reach, it is
  a round trip of the ring, and one submitted beside a write costs about
  what the system call does. A file's status by path, statx through the
  ring, comes 2.5 times as often as through tokio's pool, a symbolic or
  hard link is made and removed 1.7 times as often, and a link is read 1.5
  times as often on ruio's pool as on tokio's; advice that sets a mode on a
  file is a bare round trip of the ring, 4M a second. A task spawned onto a
  second core and awaited makes 1.1 times tokio's round trips with both
  cores parking between steps, where the kernel's wakes set the pace, and
  some 860k a second with both cores spinning, 1.5 times what the executor
  made before, with no system call on the path; aborting it from any
  thread and collecting it through a `JoinSet` cost about the same. A UDP
  socket that is not connected takes its datagrams and their senders off
  one multishot `recvmsg` (`recv_from_stream`) at 936k a second, 1.24
  times tokio's `recv_from` and 1.75 times a request a datagram, the
  kernel's own work on each datagram being most of either.
- **Send I/O and child processes**: the functions of `fs` that take a path
  run on the ring of whichever thread polls them, in futures that are
  `Send`, for `async_trait` and tasks that move between cores: a 4 KiB file
  is read whole 2.7 times as often as through `tokio::fs::read`, a cached
  1 MiB file 1.5 times, and its status comes 2.4 times as often. `fs::read`
  sizes its buffer from the file and reads it in one turn of the ring, so a
  cold read of a tree makes the device reads `std::fs::read` makes.
  Child processes spawn as tokio's do, and waiting for exit uses the ring
  only while the child is still running, with no `SIGCHLD` handler. A
  child that leads a session spawns without the fork a `pre_exec` hook
  takes: in 0.18 ms, where the fork takes 7.5 ms of a process with 400 MiB
  mapped.
  64 bytes go through a child's pipes and back as often as through tokio's.
- **Send sockets and hyper-util's client**: the streams of `net::portable`
  are `Send` and read and write with system calls made at once on
  whichever thread polls them, so 64 bytes go to an echo thread and back
  as often as through the thread's streams and tokio's, and hyper-util's
  client, one for every core, makes as many requests a second through them
  as on tokio, one at a time or from 16 tasks at once. Polled by tokio's
  own runtime with `ruio_compat::TokioReactor` as the foreign reactor,
  their waits go to tokio's reactor and the round trip runs as often as
  through tokio's own stream; with a ruio runtime's ring as the foreign one
  instead, it keeps 0.84 of that rate, each wait two wakes across cores,
  and a portable no-op from a plain thread makes 172k a second.

### Measuring performance on macOS

On native macOS with the default kqueue backend, run:

```sh
cargo run --release --locked -p ruio --example speed
cargo run --release --locked -p ruio --example scan_speed
cargo run --release --locked -p ruio --example dir_walk_speed
cargo run --release --locked -p ruio --example shared_udp_speed
```

The `speed` example includes 64-byte portable TCP request/reply exchanges.
For a single row, pass `-- tcp-ready`, `-- tcp-wait`, or `-- tcp-busy`;
an optional exchange count follows the name. The first checks that the
reply was queued and the read completed immediately. The other two send
the reply only after the read returned `Pending`, with an extra runnable
task for `tcp-busy`. Compare process CPU per exchange and wall-clock p99
for the **same case** across revisions. The prequeued control includes the
cost of checking the receive queue.

[`scan_speed`](crates/ruio/examples/scan_speed.rs) compares two ways to
scan a regular file at its current position. `File::read` takes and
returns a caller-owned buffer, copying the bytes from a blocking worker's
staging allocation. `File::read_stream(&pool)` instead exchanges
allocations with the worker and yields a lease. Consume and drop each
lease before asking for the next one, so the scan can run with a single
pool slot. Await each read in turn; do not mix operations at the same
cursor while the stream is live.

The example writes a deterministic, non-sparse temporary file of just
over 128 MiB. Both methods take turns scanning it to EOF with 64 KiB
and 1 MiB buffers, reopening it for each pass. At each size they alternate
order, with two warmups and four timed passes per method. Each pass checks
its byte count and byte sum against the generated input. Throughput is
total MiB divided by total elapsed seconds; CPU seconds per GiB count
the whole process, including blocking workers. File creation, opening
and consumer buffer setup are excluded, but reads, worker handoffs and
the same lightweight checksum are timed. The stream reuses its pool
slot across passes; allocating the worker's initial staging buffer is
part of each scan.

[`dir_walk_speed`](crates/ruio/examples/dir_walk_speed.rs) scans the same
generated warm tree in rotating order: names only, `file_type().await`
once per entry, and type snapshots from directory refills. All three open
the same predetermined directories, so names-only does no type lookup.
After warmup in each starting order, it records six passes per method.
It checks entry counts, name checksums and, for the typed rows, counts
and checksums by type. It reports wall time through EOF, whole-process
CPU time, and wall latency from the first open to the first entry (with
its type for the typed rows). The names-only control does less work;
compare the two typed rows to measure batching.

These are warm-cache measurements, not disk throughput or kqueue
completions for regular files. Use a local `TMPDIR`, avoid memory
pressure, and compare rows from the same run. Native CI also tries the
current `speed` harness against the revision the push replaced on that
same runner, if the base can be built. Run `ci/compare.sh BASE_SHA` to
repeat that comparison locally. Darling is useful for functional checks,
not for native macOS timings.

For local filter installs, `speed arms 1`, `arms 16`, and `arms 128` report
CPU per arm and p99 time from burst start to the first readiness observed
by the waiting task. Profile one width at a time when counting syscalls.

[`shared_udp_speed`](crates/ruio/examples/shared_udp_speed.rs) exercises
64-byte and MTU-sized loopback datagrams singly and in bursts of 16.
It reports process CPU, p99, and how many datagrams were received, late or
still missing at the end. Missing is not a measurement of kernel drops
alone. Compare **shared to shared** across revisions with
`ci/compare.sh --example shared_udp_speed BASE_SHA` on a Mac; the ordinary
bind is a control. For allocation counts use the Allocations trace described
in the example. A shared inbox may retain 28 KiB of spare payload capacity;
queued packets can also have size-class slack. The 256-packet and 1 MiB
payload admission limits have not changed.

## Development

```text
ci/check.sh     formatting, clippy, tests and documentation, as CI runs them
ci/asan.sh      the tests under AddressSanitizer with leak detection (nightly)
bash ci/miri.sh    the sync primitives, portable executor and buffers under Miri (nightly with miri and rust-src)
bash ci/loom.sh    model cross-thread channel, lock, notification, runtime and driver handoffs
bash ci/kani.sh    bounded checks for buffer slices, operation ownership and timer wake bounds (Linux)
ci/simulator.sh ios|watchos    the macos job's tests on the iOS or watchOS simulator (a Mac with Xcode)
ci/android.sh [--setup]    the epoll engine's tests on an Android emulator (x86_64 Linux with KVM)
cargo run -p ruio-uring --example probe    what the kernel supports
cargo run --release -p ruio-bench -- echo   the echo benchmark; also http, randread, scale, micro, cold-read
RUSTFLAGS='--cfg ruio_engine="epoll"' cargo run --release -p ruio-bench -- echo   the same on the epoll engine, less what only a ring runs
cargo run --release -p ruio-bench -- sync   ruio vs Tokio sync primitives on one CPU, without a scheduler
cargo run --release -p ruio-bench -- child-pipes   shell first output, 64-byte round trips and bulk stdout/stderr drain
cargo bench -p ruio-bench --bench mpsc      lossless bounded and unbounded fan-in with one or four producers
cargo bench -p ruio-bench --bench rwlock    Tokio, ruio FIFO and adaptive handoff under task contention
```

The Kani checks need `cargo-kani` (`cargo install --locked kani-verifier`
and `cargo kani setup`) with a bundled compiler that supports the workspace's
Rust version. To check just one library, run e.g. `cargo kani -p ruio-buf --lib`.
The harnesses exercise in-memory code, not the kernel or thread scheduling.
Agents: do not run `ci/kani.sh` or individual `cargo kani` checks unless the
user explicitly asks for Kani verification.

[DESIGN.md](DESIGN.md) describes the design, its soundness model, and what
the benchmarks found.

### Run the iOS and watchOS tests on the simulators

On a Mac with Xcode, install a simulator's target and run the suite of
the `macos` CI job on the iOS or the watchOS simulator:

```sh
rustup target add aarch64-apple-ios-sim  # x86_64-apple-ios on an Intel Mac
ci/simulator.sh ios
rustup target add aarch64-apple-watchos-sim  # rustup has none for Intel
ci/simulator.sh watchos
```

The script runs each test with `xcrun simctl spawn` on a device of the
platform, the first booted or else the first there is, which it boots.
Cargo arguments after the platform select other tests:

```sh
ci/simulator.sh watchos -p ruio --test kqueue -- --nocapture
```

simctl passes a test only the environment variables named with the
prefix `SIMCTL_CHILD_`, less the prefix: set `SIMCTL_CHILD_RUST_BACKTRACE=1`
for backtraces. A simulator program runs on the Mac's own kernel, so the
suite checks the build for the platform, its link and its userland, not
the kernel of a device. The process tests spawn the Mac's own `cat` and
`sh`, which the simulators allow and an app's sandbox does not.

### Run the Android tests on an emulator

On x86_64 Linux with KVM, fetch the emulator, an x86_64 Android 16
image, platform-tools and the NDK into `~/.cache/ruio-android`, about
1.9 GB of downloads and 6 GB on disk, and run the suite that the
simulators run on the epoll engine:

```sh
ci/android.sh --setup    # fetch, then run the suite
ci/android.sh            # run it again
ci/android.sh -p ruio --test epoll -- --nocapture
```

The script boots the emulator headless unless adb reaches a device,
which must be x86_64, and links the tests against Android 11's
libraries, the oldest ruio runs on. Each test is pushed with adb and run
by the device's shell. That is not an app's sandbox: the shell runs
under no seccomp filter, so a call that an app would be killed for
passes there. The tests that make socket files or hard links are
skipped, as the shell's SELinux domain may not make them in
`/data/local/tmp`. CI lints `aarch64-linux-android` and
`x86_64-linux-android` but does not run them.

### Run Windows and macOS tests on Linux

In GitHub Actions, select **Linux cross-tests → Run workflow** and choose
`wine` (Windows IOCP) or `darling` (macOS kqueue). The
[manual workflow](.github/workflows/darling.yml) runs the target binaries on
x86_64 Ubuntu 24.04. Native Windows and macOS CI remain the reference.

Both guest suites exercise UDP message I/O and bounded sender admission.
Darling and Wine do not reliably translate packet controls. ruio therefore
receives payload and peer address, and rejects an explicit source IP, ECN
mark or segment size rather than sending a different packet. The runners
set `RUIO_TEST_EMULATOR` for the tests' expectations only; the library
selects its I/O path independently. Native CI tests packet metadata.

**From a Linux host:** install [Lima](https://lima-vm.io/docs/installation/)
(`limactl`, tested with 2.3.1), QEMU, and an OpenSSH client. On Ubuntu the
QEMU and SSH packages are `qemu-system-x86`, `qemu-utils`, `ovmf`, and
`openssh-client`. With access to `/dev/kvm` for acceleration on x86_64,
run either suite as your normal user:

```sh
bash ci/wine-lima.sh     # Windows IOCP tests
bash ci/darling-lima.sh  # macOS kqueue tests
```

On first use, each launcher creates its own **x86_64 Ubuntu 24.04** VM
(`ruio-wine` or `ruio-darling`) and installs its runtime and build tools.
Later runs reuse that VM, starting it if stopped. You can invoke either
script by path from any directory.
It copies the current checkout, including uncommitted edits but not `.git`
or `target/`, into a temporary guest directory. Neither the checkout nor your
home is mounted in the VM. Cargo arguments and the test exit status pass
through:

```sh
bash ci/wine-lima.sh -p ruio-iocp --test pipe
bash ci/darling-lima.sh -p ruio --test kqueue tcp_roundtrip -- --nocapture
```

Pass `--setup` first to retry an interrupted installation or refresh the
tools. Use `limactl stop ruio-wine` to free the Wine VM's memory, or stop it
and run `limactl delete ruio-wine` to reclaim its disk. Use `ruio-darling`
for the macOS VM. No VM image is kept in Git.

**With an existing x86_64 Ubuntu 24.04 VM:** from a checkout in the VM's
normal Linux shell, run:

```sh
bash ci/darling.sh --setup
```

This installs the Darling CLI and build dependencies, adds the Rust target
for the repo's pinned toolchain, and runs the macOS tests. It needs network
access and uses `sudo` for apt packages only; don't run the script as root.
Later, just run `bash ci/darling.sh`: it reuses the tools in `~/.venvs/ruio-cross`
without reinstalling packages or needing `sudo`.

#### Windows with Wine

To set up Wine and run the Windows suite in the same kind of VM:

```sh
bash ci/wine.sh --setup
```

This runs the IOCP facade, handle-wait and socket readiness suites, plus
portable file and child-pipe tests on ruio and Tokio. The launcher builds
a byte-copy child so the pipe tests do not depend on Wine's text filters.
No Windows SDK, display or 32-bit Wine is needed. The runner uses a dedicated Wine prefix
under `${XDG_CACHE_HOME:-$HOME/.cache}/ruio-wine` unless you set `WINEPREFIX`.
Pass Cargo selectors and harness arguments to try another test:

```sh
bash ci/wine.sh -p ruio-iocp --test net streams_of_one_runtime_echo_a_megabyte -- --exact
```

Wine 9 also lacks per-processor UDP port sharing. `bind_reuseport` reports
`Unsupported`; a plain address-reuse bind would not preserve flow affinity.
Native Windows CI requires the sharing tests to exercise a real group.

Wine 9 lacks Windows' native wait completion packets. For event, process
and thread handles, ruio uses a one-shot Windows thread-pool wait that
posts to the same current or designated IOCP. Without a live port a
pending wait still returns `Unsupported`; a socket reactor alone does
not serve handles. The fine timer still falls back to port timeouts.
The full `net` suite also shows differences in socket linger and transferring
a stream between engines. Confirm these paths on Windows rather than
weakening the assertions for Wine.

#### macOS with Darling

To check the runtime itself, `darling shell uname -sm` should print
`Darwin x86_64` as your normal user. The tests don't need Xcode or a macOS SDK.

The default covers kqueue engine conformance, hinted `Cores` runs, descriptor
readiness, file I/O, network streams, UDP port sharing, child processes and
signals, including Tokio I/O on child pipes. It omits DWARF debug info by default:
Darling can fail to launch a test executable before the harness starts.
Debug assertions remain enabled. Test cases run serially: when independent
tests spawn children concurrently, Darling can miss pipe EOF and time out.
The tests still exercise concurrent I/O and multiple runtimes within each case.
The guest exercises the affinity request, not its effect on the scheduler.
The native macOS `cores` suite checks Mach policy readback.
To select other tests or set parallelism, pass Cargo selectors and harness
arguments:

```sh
bash ci/darling.sh -p ruio --test kqueue tcp_roundtrip -- --nocapture
```

Use `darling shutdown` when finished. Confirm failures on native macOS; that
CI job remains the reference. On Darling, `readiness` can intermittently fail
an immediate `has_work()` check after a socket write. The `kqueue` suite can
also see `/private/tmp` in a bound Unix socket's address where it expects
`/tmp`. Neither assertion is skipped or retried.
