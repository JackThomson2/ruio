# ruio design

ruio is an async I/O runtime for Linux built directly on io_uring. The aim is
the fastest way to do network and file I/O from Rust on current kernels, with
an API that still reads like ordinary async Rust.
Other systems get engines of their own, chosen when a program is built and
at no cost to io_uring: Windows has a proof of concept on I/O completion
ports, and macOS, iOS and watchOS use kqueue for descriptor readiness.
Linux has a second engine, on epoll, for the kernels and sandboxes that
cannot run io_uring, which a build asks for and which waits for
descriptors but offers none of `ruio`'s I/O yet (see
[Engines](#engines)).

## Goals

- Throughput and tail latency at least on par with the best Rust io_uring
  runtimes, and clearly ahead of epoll-based runtimes, on both network and
  file workloads.
- Soundness without caveats: nothing a caller does with a future (dropping
  it, `mem::forget`, racing it in `select!`) can make the kernel touch freed
  memory.
- Ergonomics: owned-buffer I/O that reads naturally, kernel-chosen buffers for
  receives, per-operation timeouts, and multishot operations as streams.
- Current io_uring features by default; newer ones detected at runtime.

## Non-goals

- A fallback chosen at run time. A binary is built for one engine (see
  [Engines](#engines)), and one built for io_uring fails to start where
  the kernel cannot run it, rather than running on something else.
- Kernels older than 6.10, for the io_uring engine.
- Being a drop-in replacement for tokio. Interoperability comes from adapters
  (`ruio-compat`; see [Compatibility](#compatibility)).

## Decisions

| Topic | Decision | Reason |
|---|---|---|
| Execution model | Thread-per-core: one ring and one executor per thread; spawned tasks need not be `Send`. | `SINGLE_ISSUER` and `DEFER_TASKRUN` assume one submitting thread, registered files and buffers belong to a single ring, and the hot path needs no atomics or locks. |
| Engines | One engine per build: io_uring on Linux, or epoll there with `--cfg ruio_engine="epoll"`, kqueue on macOS, iOS and watchOS, an I/O completion port on Windows, and park (no I/O) elsewhere or with `--cfg ruio_engine="park"`. The executor drives its engine through the contract of `ruio-engine`, by type. See [Engines](#engines). | The io_uring build must cost nothing for the others: no dispatch, wrapper or field, and the calls compile to the driver's own. Features unify, so a feature would let any dependency move a whole binary off io_uring; a `--cfg` belongs to the binary. |
| Work stealing | Not in the first release, but kept possible (see [Keeping work stealing possible](#keeping-work-stealing-possible)). | It fights per-ring state, but some workloads want it. |
| Send I/O | Portable operations (`PortableOp`, and `PortableFd` for a descriptor) run on the ring of the thread that polls them, and where no driver is current, on another executor's thread, on the foreign ring the embedder sets, or fail with `ENOSYS` (`Unsupported`) if none is set; `fs::portable`'s file runs its operations as portable ones, and `net::portable`'s sockets and a child's pipes are plain nonblocking descriptors whose reads and writes are system calls made at once, which wait on the polling thread's ring only when there is nothing to read or no room, and on another executor's thread on that executor's reactor, once the embedder sets it as the foreign one (`ruio_compat::TokioReactor` is tokio's); the sockets and files of `net` and `fs` stay with their ring. | Futures that must be `Send`, as `async_trait`'s, hyper-util's client and those spawned onto another core are, could hold no I/O of the ring; a portable operation costs a comparison a poll while it stays on its thread, and a portable socket makes the system calls tokio's does, and on tokio's threads waits as tokio's does. |
| Minimum kernel | Linux 6.10. Detected by capability, not by version string. | 6.1, the oldest LTS with `DEFER_TASKRUN`, had everything the core needs, but 6.10 adds bundles, which send and receive several provided buffers per request: the network path needs them to beat epoll on large messages (see [Benchmarks](#benchmarks)). It also brings `NO_SQARRAY` (6.6), multishot read (6.7) and socket options through `URING_CMD` (6.7). Distribution kernels backport features, so version numbers mislead. |
| Bindings | Our own, in `ruio-sys`: written by hand from the kernel's uapi header and tested against it. | Full control of the ABI surface and the hot path, no bindgen at build time, and new kernel features arrive when we need them. |
| Interop | `futures-io` and `tokio::io` adapters in `ruio-compat`, which hyper and rustls run over, and a connector of portable streams for hyper-util's client. | Ecosystem access matters, but must not shape the core API. |
| Toolchain | Newest stable Rust (1.97.1), edition 2024, pinned in `rust-toolchain.toml`. Nightly only for sanitizers. | No minimum supported Rust version is required. |
| Dependencies | `libc` only, in the core crates. | Small audit surface. |
| Direct descriptors | Supported throughout the driver; `ruio::net` accepts them on request (`set_direct`), plain descriptors by default. | A direct socket's options and uncached addresses can go through `URING_CMD`. An unavailable address command falls back to installing an fd for the call. A full file table makes the kernel close the connection it accepted. The echo benchmark measures the file lookups direct slots save at about 1%. |

## Architecture

```
crates/
  ruio-sys/       kernel ABI: uapi structures and constants, raw system calls; no policy
  ruio-engine/    the contract between the executor and its I/O engine; the park engine
  ruio-buf/       shared buffer traits, slices and aligned buffers; an optional thread-local pool
  ruio-iocp/      the I/O completion port engine of Windows; files, named pipes, TCP and UDP sockets, a pool of buffers; a proof of concept
  ruio-kqueue/    the kqueue engine of macOS, iOS and watchOS and descriptor readiness waits
  ruio-epoll/     the epoll engine of Linux, for where io_uring cannot run, and descriptor readiness waits
  ruio-readiness/ source the readiness engines compile in common: the waits that follow a task between them
  ruio-uring/     one ring: setup, SQ/CQ, operation table, Op<T> futures, pools,
                  registered buffers and files, capability probe; the io_uring engine
  ruio-executor/  per-thread scheduler, tasks, timer wheel, thread-per-core builder
  ruio-macros/    #[ruio::main], #[ruio::test]
  ruio/           public API: runtime, time, uring, buf, net, fs, io, signal, process
  ruio-bench/     benchmarks against other runtimes, the one crate that depends on them
  ruio-compat/    futures-io and tokio::io adapters
```

Each crate is added when its milestone starts; M0 has `ruio-sys` and
`ruio-uring`.

The driver does not depend on the executor. It finishes an operation by
calling the `Waker` it was polled with, so anything that polls futures can
drive it. That keeps the driver testable on its own and is the seam a
different scheduler would plug into. The executor, in turn, reaches the
driver only through the contract of `ruio-engine`, the seam another
engine plugs into (see [Engines](#engines)).

## Soundness model

With completion-based I/O the kernel reads and writes an operation's memory
after submission, up to the moment it posts the operation's final completion
(CQE). Rust does not guarantee that a future runs to completion, or even that
it is dropped. Three rules follow.

1. **Operations own their resources.** Every buffer, path, socket address,
   iovec array and timespec an SQE points to belongs to the operation from
   submission until its final CQE. Buffers are passed by value and handed
   back with the result:

   ```rust
   let (res, buf) = file.read_at(buf, 0).await;
   ```

   The unsafe `IoBuf` and `IoBufMut` traits promise a stable address and
   length while the kernel holds the buffer. They are implemented for
   `Vec<u8>` and `Box<[u8]>`, for `&'static [u8]`, `&'static str` and
   `String` (writes), for `Slice`s of any buffer, for registered buffers
   (`FixedBuf`) and for pool leases (`BufLease`). A read fills a buffer from
   its start and marks what it read as initialized; slicing a vector from its
   length reads into the spare capacity. A slice clamps itself to its buffer
   whenever it is used, and zeroes any gap before its start when it marks
   bytes initialized, so a vector never counts memory nothing wrote.
   `bytes::BytesMut` can come as an optional feature. Socket addresses, and
   the `msghdr` and iovec of a `recvmsg`, are boxed in the operation. The
   one exception is a linked timeout's duration, which the kernel copies
   when it consumes the entry (`IORING_FEAT_SUBMIT_STABLE`): it lives in the
   ring's memory for that entry's slot, which is not reused before then, so
   a timeout allocates nothing.
2. **Dropping an in-flight operation hands its resources to the driver.** The
   future moves them into its slot in the operation table, marks the slot
   orphaned and queues a cancellation. They are freed when the final CQE
   arrives. `mem::forget` leaks them instead, which is safe.
3. **Shutdown drains the ring.** Dropping a driver cancels everything in
   flight and waits for the completions. Anything that has not completed
   within a bound (a regular-file read stuck in an io-wq worker, say) is
   leaked, never freed, and only then is the ring closed. The bound is a
   second unless set, through `shutdown_timeout` on the driver's builder
   and the runtime's, which `Cores::builder` takes for every core.
4. **A portable operation goes back to its ring.** A `PortableOp` queues
   its operation on the ring of the thread that first polls it, and is
   `Send` only when its operation and its output are. A future that moves
   to another thread while its operation is in flight cannot reach that
   ring, so it hands the operation back, as a request the ring takes at its
   next turn: polled away, with a relay the ring sends the output through
   as the operation completes; dropped away, to be adopted as an orphan and
   cancelled, as rule 2 has it. Whatever is sent so goes to the ring's
   thread, where the operation came from. A ring dropped while such a
   future is away drains the operation as rule 3 has it, and records how it
   ended, its completion or that the kernel had not finished it, in a
   registry of the process, where the future finds it on whichever thread:
   it completes with the completion, or, if the kernel may still use its
   memory, leaks it and never completes. One first polled on a thread with
   no driver sends the foreign ring only its entry, prepared under the
   ring's mailbox lock so that only an entry the ring takes is prepared,
   and a ticket the ring sends the completion back through: the operation,
   and the memory the kernel uses, stay with the future on its thread, so
   nothing that is not `Send` crosses. A future dropped while the kernel
   has its operation has the ring cancel it, and keeps the operation in a
   grave of its thread until the completion comes, when the thread's next
   foreign operation completes it there and drops its output; one left
   in flight as its thread ends is leaked.

Receives let the kernel choose the buffer from a provided-buffer ring
(`BufPool`), so idle connections do not pin memory. A completed receive
yields a `BufBundle` of the buffers it filled, as `BufLease`s that return
their buffers to the ring when dropped. A bundle's completion names only
its first buffer; the rest are whichever followed it in the ring. So the
pool keeps what it put in each slot, and reuses a slot only once a
completion has accounted for what the kernel took from it, even when
completions report takes out of order: otherwise a lease could name a
buffer the kernel still owns. It panics rather than lease a buffer that
its slots do not show the kernel took.

Memory registered with the kernel (registered buffers, pools) stays
registered and mapped for as long as anything that might let the kernel
write to it exists: every buffer, lease and operation using it holds a
reference, orphaned operations included. The registration refers to the
driver weakly, so an orphan holding it cannot keep the ring alive in a
cycle.

### Unsafe code policy

- Only `ruio-sys` issues io_uring system calls; only `ruio-uring` touches
  ring memory.
- Every `unsafe` block has a `// SAFETY:` comment, every `unsafe fn` documents
  its contract under `# Safety`, and each block holds one unsafe operation.
  The workspace lint configuration enforces all three and denies
  `unsafe_op_in_unsafe_fn`.

## Driver

### Ring setup

Default flags: `SINGLE_ISSUER | DEFER_TASKRUN | TASKRUN_FLAG | SUBMIT_ALL |
CQSIZE | CLAMP`, with a completion queue four times the submission queue, plus
`NO_SQARRAY`. The ring's own descriptor is
registered (`IORING_REGISTER_RING_FDS`) so `io_uring_enter` skips the file
lookup on every call.

Every ring registers a sparse file table for direct descriptors
(`IORING_REGISTER_FILES2` with `IORING_RSRC_REGISTER_SPARSE`): 4096 slots by
default, or fewer if the process's soft `RLIMIT_NOFILE` is lower, since the
kernel refuses larger tables. `Builder::files` sets the size, 0 for none; a
ring whose default table is refused goes without. A ring has at least two
submission queue entries, room for an operation and its linked timeout.

The ring refuses `SQPOLL`, whose kernel thread submits on the ring's
behalf and so cannot be used with `DEFER_TASKRUN`. NAPI busy polling
(6.9) is opt-in: `Driver::set_napi` sets a polling budget in microseconds
for network queues the main ring discovers, or unregisters it. Measure
tail latency and CPU on the intended NIC before choosing a budget.

A driver gets a second ring, with the same flags plus `IOPOLL`, once an
operation asks to be polled, or at once with `Builder::polled`; see
[Kernel features](#kernel-features) for what it is for and how parking
works with it.

### Submission and completion

- Operations write SQEs straight into the mapped submission queue; queueing
  costs no system call.
- The executor calls the driver once per scheduler pass. One `io_uring_enter`
  submits everything queued and, if no task is runnable, waits for a
  completion. The cost is one system call per pass whether one or a thousand
  operations were queued, unless more than 32 of them are reads and writes
  (below). The wheel wakes the ring through its own timer
  (`Engine::set_wheel_wake`), a kernel timeout for the next deadline,
  so the wait passes no timeout (`EXT_ARG`), which the kernel would copy in
  on every wait. A turn borrows the driver's state once, for the entry,
  the reap and the overflow check; wakers other than the executor's,
  orphans to finish and streams to hand over to are taken out only if
  there are any, to run once the state is released. The timer's state
  lives in cells beside it, which the scheduler reads without a borrow.
  The kernel fires that timeout when it is due: unlike a thread's own
  timed waits, io_uring's take none of its timer slack (`hrtimer_start`
  in `io_uring/timeout.c`, a range of none for an `io_uring_enter` wait),
  which lets the kernel end them together with other timers. The driver
  reads the slack of the thread that makes it (`PR_GET_TIMERSLACK`),
  widens each window the executor gives the timer
  by it, and arms the timer for the window's roundest time. A thread whose
  slack is raised so wakes as seldom for its runtime's timers as for its
  own sleeps, and one at the default 50 µs, under a tick of the wheel,
  much as before.
- A wait leaves itself out of iowait accounting (`IORING_ENTER_NO_IOWAIT`,
  Linux 6.15, probed through `IORING_FEAT_NO_IOWAIT`). The kernel counts a
  wait as one for I/O while the task has requests in flight, which a ring
  always has, so every park of an idle or latency-bound server was counted
  as waiting for a disk.
- A full submission queue is submitted early instead of failing the
  operation. An operation with a linked timeout needs two entries that reach
  the kernel together, so queueing makes room for both.
- Reads and writes reach the kernel at most 32 to an entry. The kernel plugs
  the block layer for each entry that submits them, sets the requests of the
  plug's first 32 up in one batch and those of the rest one by one, and
  flushes the plug as the 33rd comes (`BLK_MAX_REQUEST_COUNT`). So the driver
  counts the queued entries whose opcodes plug, and when more than 32 are
  queued the ring submits them in batches of 32, each but the last in an
  entry of its own that waits for nothing but runs its completions' deferred
  work, and cuts a batch only where a chain ends (see
  [Random reads with direct I/O](#random-reads-with-direct-io)).
- The completion queue is drained fully on every pass, its tail read once
  for the batch, and the submission queue's head is read once per entry
  into the kernel, which consumes entries only while it is entered: no
  counter the kernel shares is read per operation. Overflow is handled
  (`NODROP` backlog, `IORING_SQ_CQ_OVERFLOW`) rather than assumed away;
  multishot operations make it realistic.

### Operation table

- `user_data` encodes a slot index and a generation, so completions for a
  reused slot are recognised as stale.
- Slots are preallocated and reused, so the common path allocates nothing per
  operation. The payload (buffer, address, ...) lives in the future, not the
  slot.
- Slot states: free, waiting (with a `Waker`), completed (result and flags,
  until the future collects them), orphaned (the payload of a dropped or
  detached operation), streaming (the queued completions of a multishot
  request) and orphaned stream (the payload of a dropped stream, handed each
  completion until the last). An orphaned operation lies in the slot itself
  when it fits (160 bytes, room for a write behind's send with its bundle
  of leased buffers), and in a box otherwise, so detaching an operation, as
  every write behind does, allocates nothing: a detached operation goes
  straight into an orphaned slot as it is queued. The slot is larger for it,
  184 bytes rather than 72, which the table pays once per slot, at the
  maximum in flight, and which costs nothing measurable: with slots of
  twice the size, the echo benchmark at 1,024 and 10,000 connections read
  within 1% of what it read with these (see
  [The runtime itself](#the-runtime-itself)).
- Operations are lazy: nothing is queued before the first poll, which leaves
  room for combinators to shape the SQE at no cost. `Op::timeout(d)` queues
  the operation with `IOSQE_IO_LINK` and an `IORING_OP_LINK_TIMEOUT` behind
  it, which posts no completion when disarmed (`IOSQE_CQE_SKIP_SUCCESS`),
  and any it posts is ignored. An operation it cancels completes with
  `ECANCELED`, which the `Op` reports as `ETIMEDOUT`, since nothing else
  cancels an operation whose `Op` exists; and it hands back its buffer, which
  a timer in user space cannot, as it can only drop the `Op`. The driver
  builds the chain itself: an `Operation`'s entry may not link. What
  `.fixed()` would have chosen is the operation's `Fd`.
- `Op::link(next)` links operations into a chain (`IOSQE_IO_LINK`), which
  the kernel runs in order, each once the one before has succeeded: a
  `Link`, a future of both outputs, which nests through a sealed `Chain`
  trait into chains of any length. It is queued as a whole at its first
  poll, and each `Op` is then left submitted, as if it had queued itself,
  so polling, cancelling on drop and timeouts are the `Op`'s own. The
  kernel links only entries submitted together, so the chain gets room
  for all of its entries first, or every operation fails with the error;
  each entry is prepared into a copy before any is queued, so a panic in
  a later `prepare` leaves nothing queued that points at memory the panic
  frees. A failure, including a read or a write the kernel counts as
  short, cancels the rest with `ECANCELED`. A member's linked timeout
  sits between it and the next, and carries the link on. Only the first
  member reports its timeout as `ETIMEDOUT`: a later one cannot tell its
  own timeout from a failure before it.
- `Op::detach` hands an operation to the driver to finish with nobody
  waiting: it becomes an orphan, as a dropped `Op`'s does, but is not
  cancelled, and a timed one still completes with `ETIMEDOUT`. An operation
  that should say how it went records that in its `complete`.
  `Driver::detach_chain` does the same for several, queued linked as a
  `Link` is, so the kernel runs them in order and a failure cancels the
  rest. `Op::into_inner` gives back an operation that has not been
  submitted, which `Completion::from_error` can then fail, handing back its
  buffers.

### Operations

- An operation is a value implementing the unsafe `Operation` trait:
  `prepare` fills in its SQE, and `complete` turns the completion into the
  output. The contract is what makes the soundness model hold: every address
  in the SQE stays valid until `complete` runs, even when the value moves, so
  it may only point to heap memory the value owns (a read's `Vec`, a
  timeout's boxed timespec) or to `'static` memory; and the SQE produces
  exactly one completion.
- Multishot requests implement `Multishot` instead: `item` turns each
  completion into an item, and `Driver::stream` makes a `MultiOp` stream of
  them, which ends when a completion lacks `IORING_CQE_F_MORE` and can be
  re-armed. Dropping an armed stream hands the completions it had not taken
  to the request, cancels it, and keeps handing it completions until the
  last, so items that own resources, such as leased buffers, release them.
  Zero-copy sends fit the same contract, their result carrying
  `IORING_CQE_F_MORE` and the notification ending the request, so `SendZc`
  runs as a stream and resolves with its buffer after the notification.
- Operations act on an `Fd`: a plain descriptor, or a direct one, which goes
  in the SQE with `IOSQE_FIXED_FILE`. `Socket`, `Accept` and `AcceptMulti`
  make a `Descriptor`, plain or, on request, direct (a `DirectFd`, in a slot
  the kernel picks with `IORING_FILE_INDEX_ALLOC`). Dropping a `DirectFd`
  queues an `IORING_OP_CLOSE` of its slot at once, so the close reaches the
  kernel before anything queued later.
- The socket operations are `Socket`, `Connect`, `Accept`, `AcceptMulti`,
  `Send`, `SendTo` (`addr2`, 6.1), `SendVectored` (a send of an `IoBufs`,
  such as a bundle, naming the vector in the entry, `IORING_SEND_VECTORIZED`,
  6.17, probed, or through `sendmsg`), `SendZc`, `Recv`, `RecvFrom` (through
  `recvmsg`, for the sender's address) and `Shutdown`. With `MSG_WAITALL` the
  kernel carries on through short sends and receives on a stream socket, so
  one request moves a whole buffer, or a whole vector. `SockAddr` holds an
  address as the kernel reads and writes it, and converts exactly to and from
  the standard library's internet and Unix socket addresses.
- The file operations are `OpenAt` (`openat2`, relative to a directory, with
  `RESOLVE_*` flags, into a plain or a direct descriptor), `Statx` (into a
  buffer the operation owns, which the kernel writes as it completes),
  `Fsync`, `Fallocate`, `Ftruncate` (6.9), `UnlinkAt`, `MkdirAt`, `RenameAt`
  and `Close`. The kernel copies paths as it takes the entry, and resolves
  them against plain descriptors only. `Close` owns its descriptor and gives
  it up to the kernel as its entry is prepared, so that the number, which
  another file may have by then, is never closed twice; `DirectFd::close`
  closes a direct descriptor with a result, on its own ring.
- `Driver::op` wraps an operation in an `Op` future, which is `Unpin`.
  Dropping it in flight moves the operation into its slot and queues an
  `ASYNC_CANCEL` whose success posts no completion. When the operation's own
  completion arrives, `complete` still runs and its output is dropped, so an
  output that owns a resource, such as a new descriptor, releases it.
- Waking, dropping a replaced waker and finishing an orphan all run after the
  driver's `RefCell` borrow is released, since each can run code that uses
  the driver. An SQE left half-prepared by a panicking `prepare` becomes an
  ignored no-op, so it cannot reach the kernel pointing at freed memory.
- `RecvStream` keeps a multishot receive into a pool armed, asking for
  bundles (`IORING_RECVSEND_BUNDLE`), so each item is all the data one
  receive found waiting, in as many buffers as it needed. When the kernel
  ends the receive with `ENOBUFS` it waits for a lease to return a buffer,
  and when the kernel ends it for its own reasons it re-arms at once. The
  data waits in the socket meanwhile, so none is lost. Each buffer that
  returns to a pool wakes one waiting stream, the first to have asked:
  woken all at once, every one would ask the kernel again for the one
  buffer, and all but one would starve again. The kernel maps a receive's
  buffers before it knows how much is waiting, as many as the entry's `len`
  asks for: one buffer unless asked for more, so a message of several
  buffers' worth that has arrived whole takes two calls into the socket, one
  for the first buffer and one for the rest. Asking for the whole message
  instead gains nothing measurable: the second call costs little next to
  the copies. But a receive that fills its whole ask is capped
  (`IORING_RECV_MSHOT_CAP`): the kernel posts it as it is and queues the
  request again for the rest, which comes in a turn of its own. So a
  receive stream learns how many buffers its messages take, and while its
  thread waits on one peer at a time, which the ring's turns delivering one
  completion each tell, asks for a buffer less: the kernel hands over all
  but the last buffer of a message as soon as it has them, and the task
  answering the message echoes that part while the kernel still copies the
  rest, as tokio's echo, which reads and writes a buffer at a time, does by
  nature. Under load the split would cost each message a completion and a
  send, 10% at 16 connections, so the ask is then the kernel's own. A
  stream changes its ask by restarting its request: a cancellation,
  whose own completion ends the request, after which it is submitted
  again; the completions posted before are yielded as usual, and what the
  receive had not taken waits in the socket. The cancellation cannot miss
  a receive that is armed: the kernel keeps an armed multishot request in
  its cancellation table until it completes, the ring's thread is the
  only one that issues and runs its task work, and a cancellation that
  finds nothing (`ENOENT`) means the request has ended, whose last
  completion re-arms the stream. A capped receive is issued only once the
  socket polls readable (`IORING_RECVSEND_POLL_FIRST`), as every receive
  is after its first completion. The flag is a precaution: a stream was
  once seen to stop completing after a capped completion of a receive
  issued at submission, with data in the socket, and the cause was not
  found; the kernel's paths from either issue converge, and the stream's
  tests have run both without a stall (see
  [Open questions](#open-questions)).
  `RecvStream::buffers` sets how many buffers the messages take from the
  start, for a stream known to carry large ones.
  `ReadStream` keeps a multishot read into a pool armed the same way, one
  buffer to a read, for files the kernel can poll: pipes, FIFOs and
  character devices; it refuses others with `EBADFD`. A file that does
  not say it can be read without blocking, and is not `O_NONBLOCK`, as a
  FIFO is not, it reads only while the file polls as readable, so a FIFO
  whose writers have gone, which polls only as hung up, would never end:
  such a file is opened `O_NONBLOCK` for streaming, which ruio leaves to
  the caller, as the flag belongs to the file description and so to
  everyone sharing it.
  `RecvFromStream` keeps a multishot `recvmsg` into a pool armed the same
  way, for sockets that need not be connected: each completion is one
  datagram in one buffer, which the kernel fills with a header
  (`io_uring_recvmsg_out`), the sender's address in the room that the
  request's `msghdr` keeps for it, and the payload in the rest. A
  datagram never spans buffers, as the data of a stream does in a bundle,
  so one longer than the rest of its buffer is cut short, which the
  header's `MSG_TRUNC` tells. The room follows the socket's family,
  rounded up to 16 bytes so that the payload starts 16-byte aligned in a
  buffer that is: 32 bytes come before an IPv4 datagram's payload and 48
  before an IPv6 one's, and a pool whose buffers leave no room after them
  is refused. The kernel takes an empty datagram for the end of the data,
  as a stream socket's, and ends the request with it; the stream yields it
  as the datagram it is, and re-arms. A `Datagram` derefs to its payload
  and reads its sender out of the buffer, into a `SocketAddr` with
  `inet_from` and a `SockAddr` with `from`; `into_data` makes the payload a
  lease of its own, the header and the address left out of its data and
  room, which a reply sends as it is.
  `AcceptStream` does the same for a multishot accept, which the kernel ends
  when the completion queue is full; the connections wait in the backlog.
  It yields an error that ends the request and re-arms when polled again, as
  a server carries on after a failed `accept(2)`.

### Portable operations

An `Op` holds its driver, a reference-counted handle of the driver's thread,
so a future that holds one across an await is not `Send`, and code whose
futures must be, the boxed futures of `async_trait` or one spawned onto
another core, could do no I/O on the ring. A `PortableOp` holds no driver: it
queues its operation on the ring of the thread's current driver as it is
first polled, keeping the ring's ID and the slot, and finds the ring again by
comparing that ID with the current driver's. Beside that it costs what an
`Op` does: `portable nop 1` makes within 2% of `nop 1`'s no-ops a second,
and with 64 in flight each costs some 7 ns more (see [The runtime
itself](#the-runtime-itself)). `Driver::enter` makes a driver the thread's
current one while a guard lives; the runtime enters its own as `block_on`
runs and as it shuts down.

- A future polled on another thread than its ring's, as a task that moved
  between cores is, hands the operation back through the ring's remote
  part, which other threads reached already to close the direct
  descriptors sent to it: a request the ring takes at the start of its next
  turn, which the request unparks it for. The ring adopts the operation as
  an orphan, with its completion if it has completed already: a turn whose
  requests leave something to deliver does not wait for a completion, which
  might never come. The output goes back through a relay that the future
  registers its waker with. A future dropped away has the operation adopted
  and cancelled.
- A driver dropped with portable operations still waiting, whose futures
  are away or gone, submits what is queued, takes the requests made before
  its remote part closes, drains, and records each operation's fate in a
  registry of the process. The futures find their fates wherever they are;
  an operation parked there by a future dropped meanwhile is dropped once
  the kernel is done with it, and leaked if it never was.
- The type has the operation's output as a last parameter, which defaults
  to it. The compiler erases lifetimes as it checks that a future holding
  another across an await is `Send`, and could not then prove a write of a
  `&'static str`, a buffer only `'static` borrows fit, `Send` through the
  operation's implementation; named in the type, the output is normalised
  as the generic function is checked, and its own type says whether it is.
- A `PortableFd` is a plain descriptor whose operations are portable ones,
  each recording the ring it queued on. Dropped, it closes after what that
  ring queued, with a close queued there, or asked for from another thread;
  one whose operations reached no ring, or whose ring is gone, closes at
  once. `ops::Map` makes an operation's output into another: an open's
  `Descriptor`, which could be a direct one, into the plain `OwnedFd` it is.
- `PortableFd::poll_ready` waits for the descriptor to be ready: a
  single-shot `POLL_ADD` as a portable operation, queued on the ring of the
  thread that first polls it and recorded in the descriptor, which so
  closes after the poll. The poll lives in a `ReadyWait` of the caller's,
  which owns nothing of the descriptor and is `Send`, `Sync` and `Unpin`,
  so that an adapter owning the descriptor keeps the wait beside it from
  one poll to the next, as the poll-based traits poll; polled for other
  events, it lets go of its poll, which its ring cancels, and dropped, it
  lets go of it too. `PortableFd::ready` is the same wait as a future of
  its own. The portable sockets and a child's pipes wait with it (see
  [Networking](#networking)).
- On a thread with no current driver, a thread of tokio's or of
  `futures::executor::block_on` say, a portable operation goes to the
  foreign ring, which the embedder sets with `set_foreign_ring` from any
  `RemoteRing`, a runtime's `Handle::ring` say, and fails at once with
  `ENOSYS`, which the standard library names `Unsupported`, if none is set
  or it has closed, so that the caller can do its I/O another way. Its
  entry is prepared where it is polled and sent as a request, which the
  ring's thread queues at its next turn as an orphan whose payload is a
  ticket; the completion goes into the ticket and wakes the task, and the
  future completes the operation where it is, so an operation that is not
  `Send` runs there too. A future dropped meanwhile has the ring cancel the
  operation, which a grave of its thread keeps until the completion comes,
  and a detached one is kept so too. Each thread keeps a copy of the
  foreign ring, refreshed when the setting moves on, so the threads that
  send to it take no lock but the ring's mailbox. A descriptor whose entry
  went to the mailbox closes after it: the ring takes what other threads
  asked before it closes a descriptor in order, and a ring that closes
  does what the last requests ask, and submits it, under the mailbox's
  lock, before another thread can find it closed and close a descriptor at
  once. An operation first polled on a runtime's thread takes the path it
  did, past one branch; `foreign nop` makes 172k portable no-ops a second
  from a plain thread, each two wakes across cores (see [The runtime
  itself](#the-runtime-itself)).
- The portable sockets and listeners and a child's pipes need of a ring
  only their waits for readiness, which another executor's own reactor
  can give on its threads: once the embedder sets it as the foreign one
  (`ruio::io::set_foreign_reactor`, `ruio_compat::TokioReactor` for
  tokio's), such a descriptor polled where no driver is current and the
  reactor runs registers with it as it first would wait, and waits there
  from then on, as the executor's own sockets do, with no other thread
  between the readiness and the task. `Reactor::register` makes the
  registration, or declines a thread that is none of the executor's;
  `Registration::poll_io` makes the nonblocking call under the reactor's
  readiness, which a call that would block clears, as one that moves less
  than it could does, as tokio's `AsyncFd` guard and `PollEvented` do.
  A transfer that finds what it came for need not enter the reactor. One
  that would block goes through the registration and consults it again
  when woken. Short transfers can also suggest consulting readiness
  before making the call; Linux socket reads limit these predictions
  (see [Portable TCP receive](#portable-tcp-receive)). The reactor keeps one
  waker each way, as a poll-based reactor does, and many tasks can wait
  on one descriptor, as concurrent reads and accepts of a shared one do,
  so each way it is given a waker of the descriptor's own, which wakes
  every task waiting so; a count of its wakes tells a task that comes to
  wait just after one that it missed it. Whether the thread is the
  reactor's (`Registration::is_current`) is asked only as a wait would
  begin, and elsewhere the wait goes to the foreign ring. The registration
  is the descriptor's first field, so it leaves the reactor before the
  descriptor closes or is handed out, and the number is not left
  registered for a file that takes it next.
- `PortableFd::poll_op` polls an operation the caller keeps beside the
  descriptor across polls, as a `ReadyWait` keeps its poll, and records the
  ring it queues on, so that the descriptor closes after it: what the
  portable file's poll methods keep their read or write in flight with.

### Kernel features

- Multishot accept, recv, recvmsg, read (6.7) and poll, exposed as
  streams and re-armed automatically when the kernel ends them (no
  `IORING_CQE_F_MORE`) or the buffer pool runs dry (`ENOBUFS`).
- Direct descriptors: socket and accept install straight into the registered
  file table (`IORING_FILE_INDEX_ALLOC`), so later operations skip the file
  lookup, and so does open. The driver makes them on request; see the
  decision above for why sockets have plain ones by default.
- Provided-buffer rings, which receives fill in bundles (6.10). Vectored
  sends take bundles back out rather than send bundles, which would need a
  second ring holding the data to send.
- Incremental consumption (`IOU_PBUF_RING_INC`, 6.12, probed):
  `RecvStream::incremental` and `ReadStream::incremental` read into a pool
  of their own whose buffers the kernel lends to as many completions as
  fit, each taking only what its data fills, so large buffers hold many
  small receives. Leases are parts of buffers, whose room is only their
  data, as the kernel may fill on past it; a buffer returns once the
  kernel is done with it, which `IORING_CQE_F_BUF_MORE` says rather than
  the length, and its last lease is gone. A completion does not say where
  in its buffer its data starts, which the pool works out from the
  completions before it, so it must see all of them in order: the pool
  is one stream's alone, and never handed out.
- Zero-copy send, with the notification CQE keeping the buffer alive, on
  request (`send_zc`, or `write_behind_zc` for a single untimed TCP send).
  Over loopback the kernel copies the data when it reaches the peer's
  socket, so the threshold for choosing it automatically waits for a
  [benchmark across two machines](#comparing-copied-and-zero-copy-tcp-sends).
- TCP zero-copy receive (6.15) is opt-in. `Builder::zc_rx` registers a
  dedicated NIC queue and pinned payload area on the main ring; this ring
  alone uses 32-byte completions. `TcpStream::into_recv_zc` finishes any
  write behind and gives `Driver::recv_zc` ownership of the socket.
  Each positive receive completion lends its byte range until
  the last use of the returned chunk. Each chunk keeps the ring alive and
  returns one refill entry on drop, even if other chunks share the page.
  This requires a suitable NIC, queue steering and `CAP_NET_ADMIN`;
  ordinary multishot receives need none of these. Loopback data can be
  copied into the area and is not evidence of NIC zero-copy.
- File I/O can scatter or gather with `READV` and `WRITEV`, including on
  the polled ring. In addition to `READ_FIXED` and `WRITE_FIXED`, the fixed
  vectored operations (6.15) take ranges of one registered buffer. A read
  checks the writable ranges are disjoint; only the bytes actually received
  count toward extending the buffer's initialized length.
- Polled I/O (`IORING_SETUP_IOPOLL`), on a second ring: a read or a write
  of a file opened for direct I/O on a block device with poll queues can
  ask for it (`Operation::polled`, `Read::polled` and the three others),
  and the kernel then polls the device's completion queue for it rather
  than wait for an interrupt, as fio's `hipri` does; what that gains is
  measured under [Random reads with direct I/O](#random-reads-with-direct-io).
  The kernel's constraints, from Linux 7.0's `io_uring/io_uring.c`,
  `io_uring/rw.c`, `io_uring/opdef.c` and `block/blk-mq.c`, shape the
  design:
  - A ring set up with `IOPOLL` takes only opcodes marked `.iopoll` in
    `opdef.c`: reads and writes, plain, fixed and vectored, passthrough
    commands, no-ops, `MSG_RING`, and the buffer and file table updates;
    anything else, a socket operation, a timeout, `POLL_ADD`,
    `ASYNC_CANCEL`, a `LINK_TIMEOUT`, `CLOSE`, fails at submission with
    `EINVAL`. So it cannot be the
    runtime's one ring: the driver keeps its main ring for everything
    else, the wake timer and the unparkers' poll included, and polled
    operations go on the second, created on the first such operation or
    by the builder. Both rings share the operation table, so completions
    route by `user_data` as before, `Driver::in_flight` counts both, and
    `Stats` counts the polled operations and both rings' entries. Each
    ring counts the entries that plug the block layer for itself, so the
    polled ring submits reads in batches of 32 as the main ring does.
  - Its requests complete only as the ring is entered with `GETEVENTS`,
    which polls (`io_iopoll_check`): `min_complete` 0 makes one pass over
    the requests in flight (`io_do_iopoll`, `BLK_POLL_ONESHOT`), and
    `min_complete` n polls until n have completed, `need_resched()` says
    the CPU is wanted or a signal is pending, which can leave it short; an
    entry with completions still unread in the queue polls nothing at all,
    so the queue is drained before every entry. A timeout in the extended
    argument is validated but not applied (`io_validate_ext_arg`): there is
    no timed wait on such a ring. So every turn with polled operations in
    flight enters the polled ring for a pass, and reaps its completions
    through the same path as the main ring's.
  - A park with polled operations in flight must not block on the main
    ring, which would leave the polled completions unfound, and must not
    only poll, which would leave sockets, timers and unparks unseen. When
    nothing but a polled operation can complete, every operation in flight
    being polled, the wake timer not armed and the park without a
    timeout, the park enters the polled ring to wait for one completion,
    which polls inside the kernel until it comes: one entry however long
    the device takes, and the device's latency is the most an unpark can
    be held back by, as with any polling reader. Otherwise the park polls
    a pass at a time, an entry each, and between passes looks at the main
    ring without entering it: at `IORING_SQ_TASKRUN`, which the kernel sets
    when a completion of the main ring is ready to run, as a timer's
    firing or an unparker's write to the eventfd leaves one; at its
    completion queue; and at the unparkers' flag; then enters the main
    ring once, without waiting, to run that work. The second policy costs
    a system call per pass where the first costs one per completion, which
    a device that completes faster than the pass takes, as the null block
    device does, never shows.
  - A polled read or write needs `O_DIRECT` and a file whose operations
    can poll (`f_op->iopoll`), or it fails with `EOPNOTSUPP`
    (`io_rw_init_file`); and since 6.11 a polled request to a device whose
    queue has no poll queues (`/sys/block/DEV/queue/io_poll` 0) fails with
    `EOPNOTSUPP` too (`blk_mq_submit_bio`, `BLK_STS_NOTSUPP`), where
    earlier kernels fell back to an interrupt. The null block device puts a
    polled request on its poll queue's list and completes it only in
    `null_poll`, so nothing but polling finishes it.
  - The polled ring has a file table of its own, as large as the main
    ring's, since a direct descriptor means something only to its own
    ring's table: `Driver::install_polled` puts a plain descriptor's file
    into a slot of it, with an `IORING_OP_FILES_UPDATE` on the polled ring
    that allocates the slot (`IORING_FILE_INDEX_ALLOC`), and polled
    operations name the slot as a `PolledFd`, beside the plain descriptor
    that the main ring's operations keep using. Dropping the `PolledFd`
    queues the update that empties the slot on the same ring, so it
    reaches the kernel after the operations queued before it, as a
    `DirectFd`'s close does on the main ring. The lookup a plain descriptor
    costs the kernel on every operation is worth having the table for: with
    plain descriptors instead, the non-polled reader of the random-read
    benchmark lost 2% at depth 1 and 4% to 5% at depth 32 and 128 (medians
    of three runs of 2 s). The ring shares the main ring's registered
    buffers: those registered before it exists are cloned into it as it is
    created and those registered later as they are registered
    (`IORING_REGISTER_CLONE_BUFFERS`, 6.12, which gives the second ring
    references to the first's buffers), and unregistering on the main
    ring unregisters on both. A polled operation can have no linked
    timeout and join no chain, which the driver refuses with `EOPNOTSUPP`
    before the kernel sees them; dropping its `Op` orphans it without a
    cancellation, the kernel taking none on that ring and the device
    finishing the request regardless, and the driver's drop waits for it
    as for any orphan. A kernel without `IOPOLL`, or without cloning while
    buffers are registered, makes creating the polled ring fail with
    `Unsupported`.
- `MSG_RING` to move direct descriptors from one ring's file table to
  another's (`DirectFd::send_to`). The other ring posts no completion
  (`IORING_MSG_RING_CQE_SKIP`): the sender's says which slot the file went
  to, and comes only once it is there.
- Waking other rings with `MSG_RING` was measured, and not adopted. In a
  ping-pong between two drivers parked on separate physical cores, a wake
  sent as an `IORING_MSG_DATA` message, queued with
  `IOSQE_CQE_SKIP_SUCCESS` and so submitted with the sender's own next
  `io_uring_enter`, took 5.1 to 5.3 µs a round trip against 4.7 to 4.8 µs
  for the eventfd, though it saves the eventfd write's system call; only
  between hyperthread siblings was it ahead, at 4.8 against 5.2 µs
  (Linux 7.0, Xeon Platinum 8488C). The kernel's posting into another
  ring, one with `DEFER_TASKRUN`, costs more than the write, a busy sender
  would hold the wake back until its next enter, and threads without a
  ring need the eventfd in any case.
- `IORING_OP_WAITID` (6.7) waits for a child process on the ring
  (`ops::Waitid`): by process ID, pidfd or group, with the options of
  `waitid(2)`. The kernel takes the idtype in the entry's `len`, the ID in
  its `fd`, the options in its `file_index` and the `siginfo_t` it fills in
  in its `addr2`; it writes `si_signo` as `SIGCHLD` only when it reports a
  child, and zeroes nothing first, so a `WNOHANG` wait that found nothing
  is told by `si_signo`.
- Children are signalled through pidfds, with `pidfd_send_signal(2)`, and
  the group a child leads with `PIDFD_SIGNAL_PROCESS_GROUP` (6.9), which the
  kernel resolves through the pidfd's `struct pid` rather than a number: it
  reaches that group after its leader has been reaped, and no group if the
  child leads none (see [Processes](#processes)).

### Capability probe

`ruio_uring::Probe` asks for the supported setup flags in one call
(`IORING_REGISTER_QUERY`, Linux 6.18). If the query is unavailable it tries
each flag on a ring of its own, even starting a polling thread for `SQPOLL`.
Both paths check the same flags and their prerequisites. The query reports
kernel support, not permission to use a flag.

The probe still creates a ring to check that io_uring is usable, read the
feature bits and learn which opcodes the kernel supports
(`IORING_REGISTER_PROBE`): the query gives only a count. It tests incremental
consumption by registering a provided-buffer ring in kernel memory and
vectorized send on a second ring. `Probe::check_baseline` names every missing
capability when the kernel is below the 6.10 baseline. Features past the
baseline are used only when probed.

## Executor

- One executor per thread, driving that thread's ring. `ruio::spawn` takes
  futures that need not be `Send`; `spawn_on(core, future)` sends a `Send`
  future to another core, and `Handle::spawn_with` a closure that makes
  the future there, which then need not be `Send`: it can hold a socket of
  that core's ring across its awaits. Either gives a `RemoteJoinHandle`,
  which awaits the output on any thread, says whether the task has
  finished, and makes a `RemoteAbortHandle`, which aborts the task from
  any thread.
- The runtime makes its driver the thread's current one (`Driver::enter`)
  while `block_on` runs and while it shuts down, so the portable operations
  its tasks poll queue on its ring, and those it drops are orphaned there.
- A task is one allocation holding its future and, once it finishes, its
  output, and is its own waker. It is referred to in two ways. References
  from its own thread, which the scheduler's table, the run queue, the
  `JoinHandle` and the driver's registrations hold, are counted in a plain
  cell, so taking and dropping one costs no atomic operation. References
  that may be anywhere, the wakers and the remote queue's entries, are
  counted atomically, and one of them, the share, stands for every local
  reference while there is any. Wakers are `Send + Sync`, as the `Waker`
  contract requires, while the future need not be, so the future, output
  and bookkeeping are only touched on the task's thread: by the scheduler
  and by the `JoinHandle`, which is not `Send`. The scheduler holds every
  unfinished task until its future is dropped on that thread, and the
  `JoinHandle` drops the output there, so the task is freed, wherever the
  last atomic reference goes, owning nothing that is not `Send`. A task
  that awaits another's `JoinHandle` is held by a local reference too,
  when it is a task of the runtime on the thread, and the share goes with
  a plain load when it is the last reference, as it nearly always is once
  a task has finished. A task holds the shared part of its scheduler,
  which its wakes from other threads reach, by a count of the runtime's
  thread, as its local references are counted, and by an atomic reference
  of its own only from when it may be freed on another thread: once its
  last local reference goes while a waker of it is held elsewhere. So a
  spawn and its join take no locked instruction on the task's thread.
- A task spawned from another thread, through a `Handle`, is made whole on
  the thread that spawns it: the header every task has, an abort flag, a
  word of state, a slot for the awaiting task's waker, and a stage that
  holds what makes the future, then the future, then the output. It goes
  to the runtime's remote queue as one atomic reference, which the
  scheduler takes in as it takes the queue, into its table and the back of
  its run queue, and from then on it is a task of the scheduler's own; its
  first run makes the future, on the task's thread, which is why
  `spawn_with` needs only the closure to be `Send`, and a panic in the
  closure is the task's. The output goes back as a `oneshot`'s value does,
  in the task itself: in the state word the task finishes, and the handle
  registers its waker and goes, each with one read-modify-write, and
  whichever comes second does what is left. The `RemoteJoinHandle` is an
  atomic reference and a function that polls the task for the output's
  type, so it is `Send` and `Sync`; the `RemoteAbortHandle` is another such
  reference with abort and `is_finished` alone, which any thread may clone
  and use. An abort sets the flag and wakes the task, on its own thread
  through the run queue and elsewhere through the remote queue, which
  orders the flag before the run that reads it. Until the scheduler takes
  a task in, its index says so, and a wake treats it as it treats the
  future of `block_on`, scheduling nothing, in the comparison the wake
  made already; the task starts with its remote woken flag set, so a wake
  or an abort before its first run queues nothing, and the run's swap of
  the flag orders an abort's store before its load. A runtime that shuts
  down cancels the spawns it never took in, and one that has shut down
  hands a spawn back to the spawner, which cancels it there. The memory
  comes from, and goes back to, the cache of whichever runtime runs on the
  thread that allocates or frees it, so a core that spawns onto another
  and awaits the handle reuses its own blocks. Before, a spawn boxed its
  closure, sent the output through a `oneshot` with an `Arc` of its own,
  aborted through another `Arc` with a mutex round the waker, and made two
  tasks on the runtime's thread, the one asked for and a relay beside it
  that awaited it and watched for the abort: five allocations and two
  tasks a spawn, now one of each. In `ruio-bench micro` a task that does
  nothing, spawned onto a second core and awaited, makes 184k round trips
  a second against tokio's 166k when both cores park between steps, each
  step a wake through the kernel both ways, and some 860k with both cores
  spinning before they park, no system call on the path, where the
  executor before made 166k and some 600k (see [The runtime
  itself](#the-runtime-itself)).
- Every task's wakers share one vtable, whatever the task's future: the
  header of a task comes first in it, so a pointer to the task is a pointer
  to its header, through which the vtable reaches the rest. So the driver
  can tell a task's waker by its vtable, and holds it in its table by a
  local reference, through the retain, release, wake and wake-release
  hooks of a `LocalWaker` the executor registers, where it clones any
  other waker. The retain counts a reference only for a task of the
  runtime running on the thread: a waker sent to another thread, which the
  vtable does not tell apart, can poll an operation there, whose driver
  may not touch the task's local count. A completed operation hands the
  driver's reference to the run queue, through the wake-release hook, and
  a completed stream keeps its local waker, so the stream's next poll
  registers nothing. An operation's wake and run so cost no locked
  instruction on the task's thread: a run lends its poll a waker that
  borrows the run's reference, a wake on the task's thread queues it with a
  plain flag and a local reference, and a wake from another thread sets an
  atomic flag and queues an atomic reference on the remote queue, which a
  run clears with a swap, only if it is set, so that the poll sees what
  every waker that found it set woke it for. Moving remote wakes to the
  run queue checks the plain flag, so a task is never queued twice.
- The future given to `block_on` has a header shaped as a task's, whose
  wakers share the tasks' vtable: the driver holds them by a local
  reference, and a wake on the runtime's thread marks the future to poll
  with the plain flag that marks a task queued, queueing nothing. The loop
  polls the future when it finds the flag set, and the scheduler does not
  park while it is. A wake from another thread goes through the remote
  queue, as a task's does, and the scheduler sets the flag as it takes
  it. If the runtime's reference is the last on return, it keeps the
  header for its next `block_on`. Otherwise the surviving wakers, queue
  entries or local registrations still name the old future, and the last
  reference frees its header.
- Each loop pass runs up to 64 ready tasks, fires due timers, then turns the
  ring: it submits without waiting if anything is runnable, and otherwise
  parks until a completion, a wake or the next timer. If a worker takes
  a single remote wake or spawn while local work is still runnable, the
  next pass runs up to eight tasks: a peer may already be sending its
  reply. The limit doubles back to 64 without another handoff. A batch of
  remote tasks, or one taken by an idle worker, restores 64 immediately.
  The shorter turn does not give remote tasks priority. A task woken by
  the running task takes a LIFO slot and runs next, at most three in a
  row; everything else queues in FIFO order.
- A runtime may spin before it parks (`Builder::spin`, off unless set):
  with nothing runnable it submits what the pass queued, then polls, for
  up to the budget given, the ring's flags (`IORING_SQ_TASKRUN`, overflow),
  the completion queue's tail, the unpark state and its own queue of remote
  wakes, and parks only if nothing has come by then. It spins only if its
  last wait, spinning and parking together, ended within the budget, so an
  idle thread parks at once and a thread that waits on one peer at a time,
  whose turns come within microseconds, never sleeps. A spinning thread
  occupies its core, so this is for cores given to the runtime. The echo
  server with one connection, whose round trip is latency-bound, makes
  twice the round trips with a 50 µs budget, with a 99th percentile half
  as long and a dozen context switches in a run instead of one per echo;
  with 16 connections, where the server is busy, nothing changes. On
  kqueue it does not pay. The queue's events stay in the kernel, so each
  look for them is a `kevent` call, and an echo server on one loopback
  connection, its client a blocking thread, made 45k round trips a second
  without spinning, 18 µs the median one, and 37k with a 20 µs budget
  (24 µs) and 35k with 50 µs, at two and three times the CPU per round
  trip, on an M2 Pro. So the kqueue engine says it cannot be spun on
  (`Engine::SPINS`), and its runtime parks at once whatever the budget.
- Every io_uring operation yields at least once, as its completion comes
  through the ring, but a channel or a lock can be ready every time it is
  polled. So each poll of a task, and of the future given to `block_on`,
  has a cooperative budget of 128 steps, in a thread-local cell. The
  primitives of `sync` and `JoinHandle` check it before they take
  anything, and spend a step when they are ready; once none are left they
  wake the task and return `Pending`, and it runs again after the others.
  Outside a runtime there is no budget. The module is public as
  `ruio::coop`: a primitive of another crate's that can be ready every
  time it is polled, as a read of a nonblocking socket that finds data
  waiting is, asks `poll_proceed` before it does anything, and spends the
  step with `Proceed::made_progress` if it was ready. The portable sockets
  and a child's pipes do.
- `select!` waits on several futures on one task and runs the branch of
  the first to finish. Its futures are the arms of a list, a pair of the
  first arm and the list of the rest, and polling the list is a function
  of its type that the compiler inlines arm by arm, so the macro itself
  expands to little: it makes the list, awaits it, and matches which arm
  won. The arms are polled in the order written, and the first poll of a
  `select!` whose first future is ready is that future's poll and nothing
  more: no later future is polled, so none arms a wait only to drop it,
  as half the futures of a select that begins at a random branch do. An
  order alone would let a future that is ready every time keep the others
  from ever winning, so a select begins a poll with a later arm, and goes
  round to the first, where that can happen: after a poll that found every
  arm pending with the task's budget spent (`coop::has_budget_remaining`),
  which is how a task that never has to wait is stopped, and on one pass
  of the scheduler in sixty-four, which reaches a task whose own waits
  keep its budget from running out. The scheduler counts its passes in a
  thread-local cell as it begins each, and a select reads the count: every
  task of a thread sees it change at once, so none can keep in step with
  it and miss its turn, as it could with a count of polls. `biased;` polls
  in order always, for a select whose order is a priority. A guard is
  evaluated before any future is made, and a branch whose guard is false
  makes no future; a pattern has to match whatever its future gives, as a
  `let` does, so that a branch is never left out without a word, and an
  `else` branch, for when no guard holds, is wanted exactly when every
  branch has one. The handlers run after the futures are dropped, in the
  enclosing function.
- `join!` and `try_join!` run several futures on one task until all have
  finished, or, for `try_join!`, until one gives an `Err`. The futures are
  the slots of a list, as a select's are its arms. A slot is a union of its
  future and the value the future gives, and two bits a slot of one word
  of the join say which it holds, so that making a join writes that word
  beside the futures, where a tagged slot each would write a tag each. A
  future's value goes into its slot only when the future finishes in a
  poll in which another does not: a poll in which every future finishes
  hands the values over in registers and writes no slot, the futures left
  where they are for the join's drop, and so costs what awaiting them one
  after another does. One implementation serves both macros, generic over
  what an output is made into, a value or the end of the join. The
  futures are polled in the order written; one that spends the task's
  budget before the others are asked would do so in every poll, so the
  poll after one that the budget cut short begins one future further on,
  and goes round.
- `task_local!` declares a key for a value that a future and whatever it
  awaits can read without being handed it: `KEY.scope(value, future)` is
  a future that runs `future` with the value, and `KEY.with` reads it.
  Tasks take turns on a thread, so the value cannot simply live in a
  thread-local; tokio's lives in one for the length of a poll, swapped in
  from the scope as the poll begins and out as it ends, which copies the
  value twice a poll. Here the value stays in the scope, and a poll
  writes a pointer to it into a thread-local of the key's and the pointer
  that was there back as it returns: two writes of a word whatever the
  value's size, and a read is a load of that word and a check that it is
  not null. The scope publishes the pointer while its future is dropped
  too, for destructors that read the value. The thread-local is a
  constant of a type the macro declares beside the key and names it by,
  as `FastPtr` is named by its backing, so that a read compiles to the
  thread-local's load in whichever crate it is; a key that held the
  thread-local would be asked for it through a pointer that no other
  crate can see through. The cell is of a type only the module reads and
  writes, so that what it reads is null or a live value's address
  whoever declared the key.
- `pin!` pins values in place, in the two forms of tokio's: `pin! {
  let name = value; }`, and `pin!(name)` for a value that has its name
  already. The first is a `let` of the value and a second that shadows it
  with the pinned reference, so the value is evaluated into the place it
  stays in, and a future that a call returns is written there by the
  callee: in an `async fn`, into the task's own state. tokio's binds the
  value and then pins the name as its other form does, by a move into a
  second binding, which in an `async fn` copies the whole future from the
  poll's stack frame into that state unless the compiler can see into the
  constructor and so build the future where it goes. Naming a value costs
  that move here too, and has to: the move makes the value the block's
  own, where a name pinned as it stood, in an inner block or in a closure
  that borrowed it, would be free to move once that had ended. The
  standard library's `pin!` evaluates in place as well, but inside a
  labelled block, which its value cannot `break` or `continue` out of as
  a value of tokio's can, so ruio's pins by hand. In `ruio-bench micro` a
  task pins a 4 KiB future from a function the compiler cannot see into,
  and awaits it, 567M times a second, against 38M through tokio's (see
  [The runtime itself](#the-runtime-itself)).
- Panics in tasks are caught and reported through `JoinError`; the payload
  only leaves by value, so `JoinError` is `Send + Sync`. Dropping the runtime
  drops every unfinished future on its thread before the driver drains their
  operations. A task's `JoinHandle` awaits its output, and an
  `AbortHandle`, made of it, aborts the task without awaiting it: a second
  local reference, counted in the same plain cell, so that making, cloning
  and dropping one takes no atomic operation; dropping it neither aborts
  nor detaches the task.
- A `JoinSet` holds many tasks and gives their outputs as they finish.
  Each task's future is wrapped in a reporter, which pushes the output into
  the set's queue as the future completes, or, if the future is dropped
  first, as an aborted or a panicking task's is, a note that the task ended
  without one; the queue is on `Rc` and cells, like the channels for one
  thread, and the task awaiting the set is woken by reference through the
  same waker cell. So a task's finishing costs a push on a deque and
  nothing atomic, the set allocates nothing for a task beyond the task
  itself, and `join_next` pops the oldest output rather than polling every
  task, where tokio's set keeps an atomically counted entry per task and
  moves it between lists behind a mutex as it is woken. The set keeps each
  task's join handle in a slab the reporter's note indexes, for aborting
  the tasks and for the error of one that ended without an output, which
  it takes from the handle with a budget of its own. `spawn_on(core,
  future)` and `spawn_remote(&handle, future)` put a task on another core
  in the set: the set's task for it is a reporter of its own, which awaits
  the `RemoteJoinHandle` and pushes the output, or the error the task
  ended with there, which `join_next` gives as it is; dropped unreported,
  as aborting the set's tasks drops it, it aborts the remote task, whose
  core drops the future at its next turn. Both give the task's
  `RemoteAbortHandle`. In `ruio-bench micro` spawning a task that does
  nothing into a set and taking its output runs 16.9M times a second
  against 19.3M for a spawn and its join, 13% over it, where tokio's set
  costs 26% over tokio's spawn; ruio's set makes 10.2× the steps of
  tokio's, and a task spawned onto a second core through a set and taken
  out makes 176k round trips a second against 155k through tokio's
  `JoinSet::spawn_on` (see [The runtime itself](#the-runtime-itself)).
- Timers live in a hierarchical wheel in user space, with ticks of a
  sixteenth of a millisecond. A timer fires at the first tick at or after
  its deadline on a grain of an eighth of the time to it, rounded down to
  a power of two, from one tick to a millisecond, which a timer 8 ms or
  more away fires on: so it is late by less than an eighth of its wait and
  less than a millisecond, never later than on millisecond ticks, and
  timers due close together share a wake. On millisecond ticks a sleep of
  a millisecond took 2.0 ms, as one armed just after a tick ended at the
  next but one; it takes 1.2 ms on an M2 Pro. The cost is in wakes: a
  thousand tasks sleeping from 1 to 50 ms at a time park the runtime 2.6
  times as often, for a third more instructions a sleep, and ten sleeping
  a millisecond at a time 3 times as often. The wheel reaches 49 days ahead;
  a timer further away fires at that edge and is armed again.
  The kernel sees a single wheel timeout, even for a thousand concurrent
  sleeps. It follows the next deadline in either direction and is withdrawn
  when the wheel is empty. A pass reads the clock and fires timers once that
  timer has fired; before the wheel's next deadline, firing does nothing,
  not even move the wheel's time on, and a timer queued meanwhile goes on a
  higher level and moves down as time comes to it. The wheel's next
  deadline is that of its earliest timer, not the start of the slot above
  level 0 that holds it, where the timer would only move down a level:
  the wheel looks through that slot, up to 64 timers, and advancing to the
  deadline moves the timers down through every level on the way. Woken at
  each slot instead, a task sleeping a second at a time woke its runtime
  2.6 times a sleep, 100 ms 2.1 times and 10 ms 1.5 times; now once. A
  slot known to share one deadline and slack reports that window from
  its head; otherwise a slot of more than 64 timers reports its start.
  The wheel holds a task of the thread's runtime by a local reference,
  as a task holds the one
  awaiting its handle, so arming and firing a timer take no atomic
  operation; and a sleep polled inside the runtime takes the clock as the
  pass read it, which the scheduler reads at most once a pass, so one that
  arms many timers reads it once. A deadline that passed during the pass
  is armed, and fires at the next tick, rather than ending at once; none
  ends early.
  A sleep or interval may be given a tolerance (`set_tolerance`), how
  much later than its tick it may fire, which the wheel keeps with the
  timer as its slack, in whole ticks. The wheel reports its next deadline
  with the latest tick the wake for it may be put off to: the earliest of
  the timers' deadlines with their slack added. A slot's timers are due
  no earlier than it begins, so the wheel looks through the slots that
  begin before that tick, up to 64 more timers, and a slot it does not
  look through bounds the tick by its start; a wheel whose count of
  timers with slack is zero looks through none. The scheduler hands the
  engine a snapshot (`Engine::set_wheel_wake`): a reset can move the
  window later and dropping the last sleep withdraws it. Neither changes
  a caller's own `Engine::wake_at` request. Within the window kqueue lets
  the system choose when to wake the thread (see below), and the other
  engines wake at its roundest time, the multiple of the largest power of
  two nanoseconds within it (`ruio_engine::roundest`): of a window's times
  the one most likely to lie in other windows, and to be the roundest of
  theirs, so that the runtimes of a process, whose engines share a clock,
  wake together where their windows overlap. Every timer due by the wake
  fires then, so the timers within each other's tolerance share one. A
  hundred tasks sleeping 50 to 250 ms at a time for 4 s at the default
  class woke the process 1,933 times with no tolerance, 403 times with a
  tenth of each sleep and 202 with a quarter, the sleeps ending 1.1, 6.1
  and 12.5 ms late on average; ten tasks woke it 247, 153 and 89 times.
  Those are the process's interrupt wake-ups, as `proc_pid_rusage` counts
  them. On Linux, under WSL 2, the hundred woke their io_uring runtime
  2,000, 564 and 304 times, the sleeps ending 1.0, 4.6 and 8.7 ms late;
  spread over eight runtimes, each on a core of its own, they woke the
  runtimes 2,510, 1,672 and 1,089 times between them, at 2,223, 550 and
  267 distinct moments, counting wakes within 0.2 ms of each other as one.
  An `Interval` (`time::interval`) ticks at a period: it keeps one
  `Sleep`, which it resets to the next tick's deadline as each ends, so a
  tick costs the wheel one removal and one arm, reads the clock once and
  allocates nothing. A tick the task is late for by more than a period is
  made up at once, waited for a period from now, or skipped to the
  cadence, as its `MissedTickBehavior` says.
- `time::timeout` and `time::timeout_at` use a private `Future` with one
  slot for the input beside its `Sleep`. It polls the input in place first:
  ready work wins a tie, and a first poll that finishes never arms a timer.
  Both are dropped in place before the caller sees `Ready`, even if it
  keeps the completed timeout. On x86-64 Linux with Rust 1.97.1, a timeout
  around a `Sleep` is 96 bytes, compared with 192 for an `async` block
  that captures the input and moves it into `pin!` on first poll.
- A sleep is `Send` and `Sync`, so that a future given to `spawn_on`, or a
  sleep hyper asks of a timer, can hold one. Its timer is in the wheel of
  the runtime that polls it, which it names by the address of the runtime's
  shared part and the runtime's id rather than holding it, so that arming
  takes no atomic operation. On that runtime's thread, inside it, it
  reaches the wheel through the thread's current runtime, with no lock, the
  id telling the runtime from a later one at the same address. Polled by
  another runtime, it arms its timer there; dropped, or moved away, where
  its wheel cannot be reached, it finds the runtime by its id in a registry
  of the runtimes alive, queues the timer's key beside the wakes from other
  threads, and the runtime's next turn removes it; a runtime that has gone
  has no wheel left to remove it from.
- `Handle::sleep_until` binds an off-worker sleep to an explicit runtime
  instead. The first pending poll claims a reusable slot in that runtime's
  timer inbox. The queue carries at most one unapplied update per slot, not
  a task per arm. Only the first change in a batch kicks the owner, which
  reads the latest requested absolute deadline and owns its wheel key.
  Reset replaces an armed deadline in that slot before waking the last
  poller; it need not post a cancellation and then a new arm. A selected
  but superseded expiry retires its old key without completing the next arm.
  Shutdown closes both queued and installed registrations. All sleeps share
  the owner's one engine alarm; the wheel resolves that deadline once after
  a batch of edits rather than after each insert and removal.
  `cargo bench -p ruio-executor --bench timers` measures local resets,
  distinct off-worker arms installed then retired, and repeated off-worker
  resets with batched or concurrent owner turns. Fresh arm and retirement
  are timed separately for batches of one and 128 sleeps; each phase
  includes the owner turn that processes its changes. Compare release builds
  on the same machine. These are management costs, not wakeup latency or
  the wheel's resolution. On io_uring the benchmark also counts ring waits
  when an otherwise idle worker postpones an already armed sleep.
- A runtime's timers measure its clock, which `time::now` reads: the
  system's, until a test pauses it, with `time::pause` or from the start
  with `Builder::start_paused`, as `#[ruio::test(start_paused = true)]`
  builds the test's runtime; a clock is one runtime's, so the attribute
  takes it without `cores`. A paused clock stands still, and moves in
  two ways: by hand, with `time::advance`, and, where the runtime would
  otherwise park until a timer is due, on to the wheel's next deadline,
  whose timers then fire. So an hour's sleep ends at once with the clock
  an hour on, timers fire in the order of their deadlines, each with the
  clock at its own, and no time passes while a task has something to do;
  `time::resume` has the clock run again from where it stands. It is
  tokio's paused clock, which tests written for tokio use, with these
  differences. tokio's `Instant` is a type of its own, which reads the
  paused clock, where ruio's is the standard library's, which hyper's timer
  and the rest of a program hand it: so `Instant::now()` stays the
  system's, and code that is to run under a paused clock reads
  `time::now()`. tokio's timers count in milliseconds, so on a clock
  paused part of the way through one a wait of 250 ms takes 251, and one
  of 250 µs a millisecond; the wheel's coarsest grain is a millisecond,
  and pausing rounds the clock up to a whole one of the wheel's, so that a
  wait of whole milliseconds ends on the instant it names whenever the
  clock was paused, and any other on the tick its timer fires at, as that
  of 250 µs does. `advance` fires the timers it makes due before it
  yields, so that the tasks it wakes run before it returns, where the body
  of a tokio test is polled again ahead of the tasks that its driver's
  next turn wakes; and it moves the clock a century where an `Instant`
  cannot hold the sum, as a sleep that long waits, rather than panic. And
  tokio compiles its clock in with a feature (`test-util`), where ruio's
  is always there.

  The clock is the instant it read as it last started, stopped or was
  moved, and the system's reading as it started running from there, behind
  a lock in the runtime's shared part, where the sleep a handle makes on
  another thread reads it: `Handle::sleep` counts from its runtime's clock.
  A static flag says whether any clock of the process has ever been
  paused. Until one has, reading a clock is a load of that flag and
  `Instant::now()`, with no lock taken and no runtime looked for, and that
  load is what a program that pauses no clock pays: as it makes a sleep or
  a timeout, at a pass's first reading of the time, and before a park. The
  wheel counts its ticks on the runtime's clock throughout, and knows
  nothing of pauses. It keeps its next deadline as a time of the engine's
  clock, as if the runtime's were the system's, which the scheduler
  compares on every pass with what it last published, as before; only when
  the two differ is the engine told (`Engine::set_wheel_wake`), and the
  window then moved by as much as the runtime's clock is off the system's,
  or withdrawn while the clock is paused, and changing the clock marks the
  published window stale. So a pass does what it did, or less. Telling the
  engine is a function of its own, out of line: with the clock's part in
  it inline, a pass took two more instructions, and with it out of line
  the comparison that is left is small enough for the compiler to inline,
  and a pass takes 13 fewer than it did, 178 against 191 where the main
  future does nothing but yield. A sleep armed and dropped takes five
  more, 734 against 729, and a timeout around a ready future four more,
  178 against 174, for the look at the flag, in as many cycles as before.
  The counts are `perf stat`'s, of work done a fixed number of times: the
  rates `ruio-bench micro` measures moved by more than that, either way,
  with where the linker put the code: by 11% for the yield, with one
  unrelated function added to the crate.

  Where it would park, the scheduler of a paused clock first submits what
  the pass queued and takes what the engine has ready, as it does before
  it spins. If that wakes a task, or the engine has events, or another
  thread has left work, the pass goes on as ever; otherwise the clock moves
  on to the wheel's next deadline, or the thread parks if the wheel is
  empty. So what completes without a wait comes before the next timer: of
  2,000 replies over a loopback TCP connection between two tasks of a
  runtime on io_uring, each awaited under a timeout, none came after it.
  What only real time brings does not, and the clock does not wait for it:
  a reply from another thread, or an operation that the kernel runs in an
  io-wq worker, as it does every `mkdir`, during one of which a clock with
  a timer an hour away moved on the hour. A sleep on a paused clock takes
  200 ns, from the poll that arms it to the one that finds it over, on a
  Xeon 8488C with Rust 1.97.1, on io_uring, the park engine and epoll
  alike: two million sleeps of an hour each, 228 years, take 0.4 s.

  Work under way can hold the clock (`time::hold`): while a hold lives,
  the clock moves only by hand, and a runtime that runs out of work parks
  until something else gives it some. The blocking pool takes one for each
  job that a task of a runtime gives it, which goes with the job and is
  let go of once the job has woken whoever awaits it, as tokio counts its
  blocking tasks against its clock: a wait for a job takes no time on the
  clock, however long the job takes, and nor does a wait for what ruio's
  I/O runs on the pool, a file's operations on kqueue and the completion
  port and those io_uring has none for. A job counts once a clock of the
  process has been paused, the flag again: counted always, every job would
  take a reference to its runtime's shared part and write to it from the
  pool's thread. For what only real time brings and nothing counts, a test
  takes the hold itself: of 200 `mkdir`s on io_uring, each under a
  timeout, all ran out with the clock free and none with it held. tokio's
  advice there is to wrap the wait in `spawn_blocking`, which an operation
  bound to its thread's ring cannot be. And a held clock is one that moves
  by hand alone, which tokio's has no way to be.
- A task's memory comes from its scheduler's cache of the tasks freed on
  its thread, kept by layout, the first four layouts and up to 64 blocks
  of each, and goes back there; a task's layout is its future's, so a
  program has few, and a spawn and its free take no call into the
  allocator. A task freed on another thread goes to the allocator.
- A wake from another thread goes to the runtime's mutex-protected queue,
  sets a flag so that a pass takes the lock only when the queue may hold
  tasks, and unparks its ring. Unparking writes to an eventfd that a parked
  ring has a multishot poll on, which works from any thread, and costs no
  system call unless the ring is parked. Spawns from other threads go the
  same way, and their thread makes them tasks outside the queue's lock.
- `spawn_blocking` runs a closure that would block the thread, a name
  lookup or long work, on a thread of a pool the process shares, and gives a
  `BlockingHandle` that awaits the output from any thread, inside a runtime
  or not; `blocking::Pool` is a pool of a program's own, with a limit on its
  threads, 512 unless set, 64 on iOS and watchOS, as many as the system
  lets an iPhone or watch app's concurrent dispatch queues run
  (`kern.wq_max_constrained_threads`), a keep-alive after which an idle
  thread goes, ten seconds unless set, and a spin budget, and
  `Builder::build_global` makes one the shared pool, if nothing has used
  that yet, so that a program can bound the shared pool too. A job is one
  allocation, the closure, its output and the awaiting task's waker
  behind one word of
  state, handed over as a `oneshot`'s value is: the worker that takes the
  job checks for cancellation with one load, and publishes its output and
  finds the waker with one read-modify-write. The worker consumes an
  erased `Arc` per job. `Pool::spawn_batch` prepares bounded groups
  outside the mutex and enqueues each with one lock. A full group goes
  into the FIFO as a single entry. Workers share a cursor on the front
  group and claim one job at a time without retaking the lock until
  the group is drained. A slow job therefore holds up no other job in
  the group. Shorter groups go in as individual jobs, without a shared
  cursor. An idle worker waits on a
  condition variable, and a job wakes one, counting it out of the idle
  threads as tokio's pool does, or makes a thread if none is idle or
  spinning and the limit allows, so that no job waits for a thread that is
  not coming and none is made for a job a thread is coming for. One idle
  worker may spin for a budget while the others sleep. Its flag is set
  by a push that counts on it or by a close. A job that comes within the
  budget is taken without a system call. Spinning is off unless set: it
  occupies the worker's core. In `ruio-bench micro` a job that does
  nothing goes to a thread and its output comes back 409k times a second,
  2.9× tokio's `spawn_blocking`, each a wake through the kernel both ways,
  and 858k times with the pool and the runtime spinning, no system call on
  the path (see [The runtime itself](#the-runtime-itself)).
- `Cores` runs a runtime on each of several CPUs, thread per core: every
  CPU the process may run on (its main thread's, as `taskset` or a cgroup's
  cpuset limit them, whichever thread asks), the first few, or a list.
  Each worker sets up its placement before building its runtime. Linux and
  Windows pin it to its selected CPU; on Linux this keeps the ring local
  to its submitter. On Windows, where processors come in groups of
  64, a CPU's number is 64 times its group's plus its own within it.
  On macOS, iOS and watchOS the selection is a logical slot, validated against
  the standard library's available parallelism. On macOS,
  `Cores::affinity_hints(true)` requests
  a [Mach thread affinity tag](https://developer.apple.com/library/archive/releasenotes/Performance/RN-AffinityAPI/)
  of `slot + 1`; zero means no affinity. Equal tags suggest sharing a
  cache, not a processor. Different tags do not guarantee separation.
  Hints are off by default because setting thread policy can clear the
  worker's requested QoS class. A disabled or unsupported affinity policy
  leaves the choice to the scheduler; other placement errors fail startup.
  On macOS, iOS and watchOS, `Builder::qos` puts the thread that builds a
  runtime in a quality-of-service class, after any hint, so that the class
  stands. A thread the program starts has the default class, at which it waits
  longer for a core under load: with the host busy, a 1 ms kqueue timeout
  ran 2.1 ms on average and up to 17 ms, and 100 µs ones up to 3 ms,
  against 1.13 ms and 126 µs at most at `Qos::UserInteractive`; a single
  connection's loopback round trips rose from 39-45k a second to 47-51k.
  The class is the program's to choose, as a higher one costs energy.
  The kernel lets a `kevent` wait's timeout fire late by an eighth of the
  wait, at most a millisecond, whatever the thread's class, where it lets
  a timer of the thread's own fire as late as the class allows, and
  gathers the timers due within those windows into one wake-up: on an M2
  Pro a quarter of the wait and 5 ms at the default and higher classes,
  four times the wait and 75 ms at utility, and 32 times and 100 ms in
  the background (`kern.timer_coalesce_*`). A kqueue engine made on a
  thread at utility or background class so waits for its deadline by a
  one-shot `EVFILT_TIMER` of its queue, set before a wait for the deadline
  armed and stopped once none is, and at the other classes by the wait's
  timeout, the tighter, unless the window the deadline may be put off
  within (`Engine::wake_between`) leaves more room than a timeout gets:
  then by the queue's timer too, with the window's room as its
  `NOTE_LEEWAY`, and, at the classes the kernel does not coalesce, as
  `NOTE_CRITICAL`, which takes the kernel's own slop down to next to
  nothing. XNU puts a timer off by the larger of its slop and the leeway
  it is given, so the wake comes within the window: at the default class
  a critical 1 s timer with 125 ms of leeway ended 124.9 ms late on
  average, and a 10 ms one with 1.25 ms of leeway 0.8 ms late, where
  without `NOTE_CRITICAL` it ended 3.6 ms late, and a plain timer of
  100 ms or 1 s 8 ms late. With a thousand tasks sleeping 1 to 50 ms at a
  time for 2 s, the runtime parked 5,860 times at either class with the
  timeout, and with the timer 2,310 times at utility and 164 in the
  background, its sleeps ending 1.1 and 10 ms late on average where they
  ended 0.55 ms late; a 1 ms sleep takes 4.0 and 29 ms where it took
  1.2. A blocking-pool worker, a thread of the pool's own and so of the
  default class, takes on the class of the thread that submitted each job
  before it runs it, as the system's dispatch queues pass a class on with
  their work: reading the submitter's class costs some 4 ns, and changing
  the worker's a system call of about a microsecond, made only when the
  class differs from the one it has. A background runtime's file reads and
  name lookups so run as background work, and an interactive runtime's
  are not left at the default class behind others. The worker reads its
  own class before each job, rather than remembering the one it set, as a
  job may change its thread's. A `blocking::Pool` built with `qos` runs
  every job in its class instead, as a dispatch queue of a class does,
  for work handed off at a class of its own; nothing raises such a job's
  class while a task of a higher one awaits it, so a pool of a low class
  is for work nothing urgent waits on.
  On Windows a class is a thread's priority among the process's others,
  whether Windows throttles its work to save power, and background mode:
  `Qos::UserInteractive` and `Qos::UserInitiated` raise the priority by
  two and by one and turn the throttling off (`SetThreadInformation` with
  `ThreadPowerThrottling`), which Windows calls high QoS; `Qos::Default`
  leaves both to Windows; `Qos::Utility` turns the throttling on, which
  runs the thread at EcoQoS, on the efficient cores at an efficient speed;
  and `Qos::Background` also puts the thread in background mode
  (`THREAD_MODE_BACKGROUND_BEGIN`), at the lowest priority for the
  processor, the disk and memory, which leaving it gives back. A system
  without throttling, before Windows 10's version 1709, refuses it, and
  its classes differ in priority alone. Windows has no call that reads
  back whether it throttles a thread, so the class of a thread there, as
  the blocking pool passes it on, is the one ruio last put it in, kept in
  the thread's locals: one the program gives the thread itself goes
  unseen, but for background mode, which entering or leaving again takes
  as done. A runtime built at `Utility` or `Background` builds its engine
  to coalesce its timer, so that every wake for it comes at a tick of
  Windows' timer, as the thread's own waits do: a hundred tasks sleeping
  50 to 250 ms at a time for 4 s with no tolerance woke their runtime 262
  times where it woke 2,006 at the default class, the sleeps ending 8.5
  ms late on average, and spread over eight runtimes woke them at 271
  moments where they woke them at 2,173.
  On Linux a class is what a thread may set unprivileged and set back,
  unlike a higher nice value or `SCHED_IDLE`, which only a privileged
  thread may leave, and so a blocking-pool worker could not take on the
  class of each job: the utilization the scheduler reckons the thread to
  need, clamped (`sched_setattr` with `SCHED_FLAG_UTIL_CLAMP`, Linux 5.3)
  to at least a half and a quarter of the fastest core's at
  `Qos::UserInteractive` and `Qos::UserInitiated` and at most that at
  `Qos::Utility` and `Qos::Background`, so that on a machine of fast and
  efficient cores the scheduler places the thread and sets the cores'
  speed as the class asks; the thread's priority for the disk
  (`ioprio_set`), which its io_uring reads and writes take too, the
  lowest beside others' at `Utility` and only when no one else wants it
  in the background; and its timer slack, the kernel's default of 50 µs
  but for 4 ms and 30 ms at those two, as late as macOS fires a
  millisecond's timer at them, which the ring's timer takes on (see
  above). Each is set at every class, the default class's to the kernel's
  own, as a thread starts with the settings of the thread that made it;
  a kernel that lacks one or refuses it, as one built without the clamps
  does, leaves it, and the class fails nothing. A class on Linux takes
  three system calls to read, so the blocking pool keeps one ruio last put
  a thread in, as on Windows; and a worker made by a thread of another
  class than its own, which it starts in, puts itself in its own before
  its first job. A hundred tasks sleeping 50 to 250 ms at a time for 4 s
  with no tolerance, under WSL 2, woke their runtime 2,004 times at the
  default class, 996 at `Utility` and 237 in the background, the sleeps
  ending 1.0, 2.5 and 9.6 ms late on average; spread over eight runtimes,
  at 2,194, 1,001 and 242 distinct moments. A process about to exec takes
  nothing back, so `Qos::enter_for_exec` puts the calling thread in a
  class for good and, at `Utility` and in the background, at a nice value
  of 10 and 19 too: with system calls alone, and without the class ruio
  keeps for the thread, for a child to call between its fork and its
  exec. Elsewhere a class changes nothing.
  `Qos::raise` raises the calling thread's class to at least the requested
  one until its `!Send` `QosGuard` drops, without lowering a thread that is
  already at or above it. Live guards are counted per class in thread-local
  storage so nested and out-of-order guards (including overlapping local
  tasks on a runtime) keep the thread at the highest of its underlying class
  and its live guards, and restore the underlying class (including relative
  priority on Apple systems) when the last guard drops; jobs submitted to
  the blocking pool while a guard lives inherit the raised class, while a
  running runtime keeps the engine timer coalescing chosen when it was
  built.
  The cores meet before any `main` starts, each putting in its `Handle`, so
  that every core can reach every other (`spawn_on`, `handle_of`). A core
  whose `main` has returned keeps running what the others spawn onto it
  until every `main` has returned, and then drops its tasks while its
  thread is still that core; a core that cannot start keeps every `main`
  from running. `#[ruio::main(cores = "all")]`, or `cores = N`, runs `main`
  so, and returns `()` or the first core's error. The channels of `sync`,
  `oneshot` and a bounded `mpsc`, carry values between cores, and wake a
  task wherever it runs, with no lock on the path of a value. A send still
  takes two locked instructions, to claim its slot and to see whether the
  receiver waits, which no cross-thread channel can do without: a store
  and a load that another thread may reorder need a barrier between them,
  which costs what a locked instruction does. So `sync::local` has the
  same channels for the tasks of one thread, built on `Rc` and cells,
  whose halves are not `Send` and whose values need not be: a value moves
  through a plain cell, the receiver's waker stays registered and is woken
  by reference, and a round trip takes no atomic operation. An `mpsc`
  keeps its values in a ring of slots, each stamped with the turn round
  the ring at which it is free to fill, or was filled, as in Vyukov's
  bounded queue: a sender claims a slot with one compare-and-exchange on
  the tail, fills it and stamps it, and the one receiver takes the value
  and stamps the slot free. Only senders that find the channel full wait,
  in a locked list. The receiver's waker stays registered across waits
  and is woken by reference, so a task that waits again clones nothing. A
  `oneshot` is one atomic state, in which the sender finishes, by sending
  or going, and the receiver registers its waker and goes, each with one
  read-modify-write.
  An unbounded `mpsc` (`mpsc::unbounded_channel`), whose send never
  waits, keeps its values in a list of blocks of 32 slots: a sender claims
  a position with one atomic add, so that senders sending at once each
  get a slot of their own and nobody retries, finds the block from the
  channel's tail block, writes the value and publishes it by setting the
  slot's bit in the block's ready word, which the receiver reads with one
  load. A block the receiver has emptied goes back to the end of the list
  for the senders to fill again, once no sender can reach it: the sender
  that moves the tail block on past a full block leaves in it the tail as
  it was then, and the receiver puts the block back once it has taken
  every value before that position. So a channel in a steady state
  allocates nothing, and the receiver closing the channel sets a flag in
  the tail, so that every claim falls before the close, and is taken, or
  after it, and hands its value back. `sync::local` has the unbounded
  channel for one thread too, on a deque.
- `sync` also has a `Semaphore`, a `Mutex` and an `RwLock` whose guards
  may be held across awaits, and `Notify`. They wake outside their queue
  locks and work across cores. The semaphore serves its waiters in order:
  one that needs many permits is not passed by later ones that need fewer.
  A waiter dropped after its permits were set aside
  gives them back, and a `Notified` dropped after `notify_one` chose it
  passes the notification on, so cancelling a wait loses nothing.
- `sync::UnfairMutex` is instead a blocking lock for short sections on
  threads. It releases the lock before waking a sleeper, so a running
  thread can take it again immediately. This can starve waiters. After
  a bounded spin, a contender marks the lock word and sleeps until a
  release wakes it: on the word itself, as a futex, on Linux and
  Android, and behind a condition variable's gate elsewhere. A woken
  thread re-arms the wake for any remaining sleepers, so the release
  after a contended spell can make one wake call that finds nobody;
  intervening owners make none.
- `sync::UnfairRwLock` is its reader-writer counterpart, on two such
  words. One counts the readers, or says that a writer holds the lock,
  and carries a mark for sleeping readers and one for sleeping writers;
  readers sleep on it. Writers sleep on the other, which counts the wakes
  sent to them, because readers come and go on the first. Writers go
  first: a reader does not pass a sleeping writer, and a release wakes
  one writer, or every reader if no writer was asleep to take over. A
  woken thread gets no hold on the lock, though. Running writers barge as
  the mutex's threads do, and a running reader can take the lock before
  a writer that was just woken, so writers can starve readers and a
  steady reader can keep a writer out. A reader spins only while nobody
  is asleep: behind a mark it sleeps at once, since the release that
  clears the readers' mark wakes it.
- The `RwLock` records the access wanted by the head of its queue in the
  same word as the active readers and writer. A release can both lock
  the queue and reserve that access in one step. By default a queued
  writer cannot be passed. Opting in with `RwLock::with_adaptive_handoff`
  lets arrivals take the lock while the head writer's wake is in flight.
  The writer stays linked: its next poll either claims the free lock or
  closes admission until it gets a direct handoff. This trades ordering
  and wait latency for throughput on short critical sections; neither
  policy makes a polling task spin waiting for the application guard.
- `sync::broadcast` carries every value to every receiver, keeping the
  last `capacity` of them, rounded up to a power of two, in a ring of
  slots. Each receiver keeps its own position and reads the slot at it,
  cloning the value under the slot's read lock, or taking it as the last
  of the receivers counted to read it, so a value goes as soon as every
  receiver has it; one that has fallen more than `capacity` behind finds
  the slot filled again since, is told how many values it missed, and
  goes on from the oldest kept. Sends take their turns under the tail's
  lock, which holds the receiver count and the wakers of the receivers
  waiting, so that each slot is stamped with the receivers that will read
  it; a receive that finds its value takes no lock but the slot's.
- `sync::watch` holds one value, behind a standard reader-writer lock,
  with a version beside it whose low bit says every sender is gone. A
  send changes the value under the write lock, bumps the version, and
  wakes the receivers waiting for a change only if the flag beside their
  list says any do; a receiver's `changed` compares the version with the
  one it last saw, one load when a change waits, and `borrow` takes the
  read lock, so a `Ref` must not be held across an await.
- A `Barrier` lets `n` tasks through together. The count arrived and the
  waiters' wakers, by ticket, are behind a lock, and the generation in an
  atomic beside it, which the last to arrive moves on before it wakes the
  rest outside the lock, so a waiter let through sees it with one load and
  no lock. A wait dropped before its generation is let through takes its
  arrival back, so a cancelled wait does not let the others through one
  short.
- A `CancellationToken` is one word of state that its clones share:
  `is_cancelled` is one load, and `cancel` one read-modify-write unless
  something has waited on the token or it has children, which bits of the
  state say, when it also wakes the waiters and cancels the children, down
  the tree with a list of what is left rather than by recursion. The
  waiters' wakers are in a slab behind a lock, each in a slot whose index
  is its ticket, so a wait dropped takes exactly its own waker out, and a
  task that waits on the token and gives up with every turn of a loop, as
  one selecting between the token and its work does, allocates nothing
  after the first. Children are held weakly, and pruned as one is added.

### Keeping work stealing possible

- The driver never assumes the task it wakes runs on its thread; it only calls
  `Waker::wake`.
- I/O types are `!Send` through an explicit marker, not because they happen to
  contain an `Rc`, so a work-stealing mode can lift the restriction without
  changing their layout. The sockets and `DirectFd` do this.
- Portable operations are what a task that moves takes with it: a
  `PortableOp` runs on whichever ring polls it first, and goes back to that
  ring if it moves. The path functions of `ruio::fs`, `fs::portable::File`,
  everything in `ruio::process` and the waits of `net::portable`'s sockets
  are built on them; see [Portable operations](#portable-operations).
- Handles to registered resources (files, buffers) record which ring owns
  them, so an operation from a migrated task can be routed back to that ring
  (`MSG_RING`) or fall back to a plain descriptor. A `DirectFd` names its
  ring by ID and finds it in its thread's registry of drivers, so it neither
  keeps the ring open nor holds an `Rc`; once the ring is gone, a socket
  aims its operations at a slot no table has, so they fail with `EBADF`
  rather than reach the file in the same slot of a later ring.
- The executor sits behind the driver's waker interface in its own crate, so
  another scheduler can be added without touching the driver.

## Engines

An engine is a thread's source of events, which the executor turns
between its tasks and parks on while none is ready: io_uring's ring on
Linux, or an epoll instance where a build asks for one and on Android,
an I/O completion port on Windows, and kqueue on macOS, iOS and watchOS.
io_uring stays the engine ruio is measured by, and the others must cost it
nothing. `ruio` builds on any engine. Its I/O runs in full on io_uring;
on Windows a part of `net`, `fs` and `io`, with their portable sockets
and file, and `process` and `signal` run on the completion port, a
proof of concept, and `ruio-compat` adapts its streams and files, so
that hyper and rustls run there. On macOS, iOS and watchOS it offers the local
TCP, UDP, descriptor and file I/O described below. On epoll it offers
descriptor I/O, TCP, UDP and Unix sockets, files on the blocking pool,
child processes and signals, and `ruio-compat` adapts its streams as it
does kqueue's, so that hyper and rustls run there too. Park runs no I/O.

- **One engine per build.** The engine is chosen when a binary is built,
  never at run time: io_uring on Linux, or epoll there with
  `--cfg ruio_engine="epoll"`; epoll on Android, whose SELinux policy
  refuses rings; an I/O completion port on
  Windows; kqueue on macOS, iOS and watchOS; the park engine of `ruio-engine`
  elsewhere and on any target with
  `--cfg ruio_engine="park"`, in `RUSTFLAGS` or the binary's
  `.cargo/config.toml`. A Cargo feature would not do: features unify
  across the dependency graph, so a library that enabled one would move
  every binary using it off io_uring. The build scripts of `ruio-executor`,
  `ruio` and `ruio-compat` use `ruio-build` to emit `cfg(ruio_uring)`,
  `cfg(ruio_epoll)`, `cfg(ruio_iocp)` or `cfg(ruio_kqueue)`, and with any
  of them `cfg(ruio_io)`: what every full OS I/O engine offers is gated
  on that, and an engine is named only where it differs from the others,
  so that a new one is a row of `ruio-build`'s. The Cargo manifests
  select the matching engine dependency, so a build for one engine does not compile
  the others at all. Cargo evaluates a `--cfg` of `RUSTFLAGS` in
  target-specific dependency tables, and a build with another gets a
  build-script output of its own, so switching never reuses a stale
  choice.
- **A contract, called by type.** `ruio-engine`, a crate of no
  dependencies, holds what the executor needs of an engine and nothing
  more: `Engine` (a turn without waiting, a park, whether a park would
  return at once, one deadline timer and whether it fired, an unparker,
  entering the thread, the clock deadlines are on, and the hook by which
  an engine holds the executor's wakers by a reference the executor
  counts, `LocalWaker`), `Build` for its builder and `Unpark` for waking
  it from another thread. The executor names its engine in one place,
  `engine.rs`, as the type `Native`, and calls it only through the
  traits: `Engine::park(&engine, None)`, not `engine.park(None)`, which
  would reach the driver's inherent method first, and so let the executor
  come to need more than the contract unnoticed until another engine's
  build. Between runnable batches it calls `turn_while_busy`, which
  defaults to `submit`; the explicit submit before spinning remains eager.
- **Nothing to pay.** `Native` is a type alias, not a trait object, an
  enum or a generic parameter, so every call is resolved as the executor
  is compiled, and the driver's implementations are `#[inline]` forwards
  to its own methods, so a call through the trait compiles to the call it
  replaced. In the release build of `ruio-bench`, 1,628 of the 1,682
  functions of the executor and the driver compile to the same
  instructions as before, apart from the addresses of constants and
  thread-locals: the scheduler's turn, a wake from another thread, the
  driver's park and every `block_on` of the microbenchmarks among them.
  The other 54, the runtime's creation and drop, `Cores`' setup and a few
  of `sync`'s primitives, differ where the compiler partitioned and
  inlined the crate differently. `ruio-bench micro`, its 67 steps run on
  one CPU in two rounds of medians of three, the old build and the new in
  turns, measures the new at 1.005 times the old in geometric mean; the
  steps furthest off, `blocking`, `yield`, `nop 64` and `cancel`, run
  three times more in turns, came within the old build's own spread from
  run to run, at 0.99 to 1.09 times it.
  The epoll engine, which came later, adds nothing to what an io_uring
  build compiles: its crate is no dependency of that build, and the line
  that names it in `engine.rs` is under `cfg(ruio_epoll)`. The release
  `ruio-bench` built before it and after has the same bytes in every
  section that is loaded, its instructions, data and unwind tables, but
  the linker's build ID, which is a hash of the whole file. The symbol
  table has the same symbols at the same addresses, and 401 of its
  24,651 names end in another `.llvm.` suffix: the hash of the codegen
  unit that a local symbol shared between a crate's units comes from,
  which covers where the compiler's source map has each piece of the
  unit's inline assembly, `black_box`'s here, and so changes with the
  length of any source file of the crate, a comment's included.
- **What two engines have in common is compiled into each.** The waits
  that follow a task to whichever engine polls it (`PortableSource`,
  `PortableWait`, `PortableReadiness`) are no kernel's own: their tables,
  their waiters and their moves from one engine to another are the same
  on a kqueue and on an epoll instance, over the few things they ask of
  either. Their source is `crates/ruio-readiness/src/portable.rs`, which
  each readiness engine's crate names as a module of its own, by its
  path, as `ruio` does what its backends share, and compiles over what
  its `queue` module names: the type of the queue, which has the handful
  of functions that change what the kernel reports, and what reads the
  kernel's events. The head of the source lists them.
  A library generic over the queue would ask no more of an engine, but
  generic code is compiled by the crate that uses it, not the one that
  has it: tried so, with kqueue's names forwarding to the generic waits,
  every crate that drops a wait compiled their cancellation again, and
  89 of `ruio`'s functions came out as other instructions, the crate's
  codegen units being partitioned anew around the additions. Compiled as
  the engine's own module the waits are where they were. Of the 357
  functions of `ruio-kqueue`'s release library for `aarch64-apple-darwin`,
  349 have the instructions they had. The other eight are the waits': two
  have the same instructions in another order, four differ in the stack
  slots they use, in one test of a flag, in where a lock is let go, or in
  the length of an error's text, which no longer names kqueue, and two,
  `PortableReadiness::poll_event` and `set_foreign_kqueue`, are shorter,
  finding the entered engine without a clone of its handle. The
  libraries built on it, `ruio`, `ruio-executor` and `ruio-compat`, have
  the instructions and the relocations they had.
  `ruio-readiness`'s own library is empty, and no crate depends on it.
  Its tests compile the source over a queue with no kernel behind it,
  which keeps what it is asked as kqueue would and reports what a test
  tells it to, so that what the engines share is tested wherever the
  tests run.
- **What only one engine has stays its own.** io_uring's queue sizes,
  registered files and direct descriptors, and the rings other threads
  send them to, are no part of the contract. The executor offers them
  from `engine/uring.rs`: `driver()`, `try_driver()` and `Driver` at its
  root, `Runtime::driver`, `Builder::entries` and `Builder::files`, and
  `Handle::ring`. A build for another engine has none of them, so code
  that uses them fails to compile there rather than doing something else.
- **The park engine.** `ruio_engine::park::Parker` sleeps on a condition
  variable of the standard library until an unpark, its timeout or its
  timer, and runs no I/O. On it the executor's tasks, timers, channels,
  locks, blocking pool and `Cores` work wherever the standard library
  does. Worker placement, including optional macOS hints, is independent
  of the I/O engine. Park is the smallest engine that keeps the contract,
  the one to start a new engine from. CI runs executor and facade tests with park forced on Linux
  and macOS; the facade has shared buffers but no I/O modules in that build.
- **Checking an engine.** `ruio_engine::conformance::check` turns an
  engine through the contract alone and fails where it breaks the
  contract in a way a test with no I/O can see: unparks lost or adding
  up, a timeout or a timer that ends a park early or never. The tests of
  the driver, park, kqueue, epoll and the completion port run it.
- **Linux without io_uring: epoll.** io_uring does not run everywhere
  Linux does: a kernel older than 6.10 lacks what the driver needs, and
  Docker's default seccomp profile and the `kernel.io_uring_disabled`
  sysctl refuse a ring where the kernel has one. A program for such a
  system is built with `--cfg ruio_engine="epoll"`, and its executor
  runs on `ruio_epoll::Epoll`, an epoll instance to each runtime. That
  is the build's choice, as every engine is: a binary built for io_uring
  still fails to start where it has no ring, and one built for epoll
  uses none where it could have one.
  A park waits on the instance until the earlier of its timeout and the
  timers' wake, with `epoll_pwait2`, whose timeout is in nanoseconds,
  or, where a kernel older than 5.11 lacks it or a sandbox refuses it,
  with `epoll_wait`, whose timeout is in milliseconds, rounded up; the
  engine finds out which as it is built, with a wait that does not wait.
  The kernel takes a time to wake the thread at, not a window, so a
  park that begins before the timers' window ends at its roundest
  time. One that begins within the window ends at once, as on kqueue:
  the wake may come then, and the thread is awake for it. A wait ends
  later than its time by as long as the kernel puts a timed wait for
  descriptors off
  (`select_estimate_accuracy`): the thread's timer slack, 50 µs unless
  its quality-of-service class sets another, or where that is more a
  thousandth of the wait, a two-hundredth for a thread that is niced,
  up to 100 ms. On Linux 7.0 a park of a millisecond ends 55 µs late,
  as the park engine's does, one of 100 ms 120 µs late and one of a
  second 1.02 ms late, where the park engine's end 70 µs late.
  An unpark that finds the engine parked writes to an eventfd in the
  instance, which reports it edge-triggered: each write is an event,
  whatever count the eventfd holds, so nothing reads it. A write may
  come after its park has ended, which took the unpark by the permit's
  state, and ends no later park. An unpark that finds the engine awake
  sets the permit and makes no system call. A thread unparks a parked
  engine and is unparked by it in 5.0 to 5.5 µs, where the park engine
  takes 4.8 to 5.1.
  The engine's tests run the conformance check a second time on a
  thread whose seccomp filter fails `epoll_pwait2` with `ENOSYS`, as a
  kernel older than the call does. What a system cannot run of them
  skips, or fails under `RUIO_REQUIRE_EPOLL_CHECKS`, which CI sets.
  A descriptor is registered through the engine's `Handle`, under the
  names and with the meanings kqueue's registrations have, so that the
  I/O written to those can be compiled for both: `Registration`, its
  `ready`, `clear_ready` and `is_ready`, `readable` and `writable`, and
  the `Readiness` they return. What is behind them is epoll's own. The
  instance watches a registered descriptor in a direction from the first
  wait in it on, edge-triggered, and reports each time a call in that
  direction becomes worth making; the registration keeps what was
  reported, for a write as for a read, so that a wait after a call that
  would block costs no system call. kqueue arms each write wait anew, as
  its filter reports every acknowledgement of a send. Linux reports a
  TCP socket writable only once a write has found it full, but a
  datagram socket each time one of its datagrams is taken, so a write is
  watched only once one has waited: a descriptor costs one `epoll_ctl`
  for its first read wait, one for its first write wait, and none after.
  `readable()` and `writable()` keep their level meaning: the
  registration forgets what the engine took of it before, and one
  `epoll_ctl` has the kernel report what holds now. An instance watches
  the open file, not the descriptor it was given, and would go on
  reporting a file whose duplicate alone was closed, so a registration
  takes its descriptor out of the instance before it closes it. One
  event of the kernel's names both directions; the engine keeps them as
  two reports and delivers them one at a time, so that a waker that
  turns the engine again finds the other. A short read has drained a
  stream, but a read that fills its buffer says nothing, as epoll gives
  no count of what is left. The engine holds the executor's tasks by the
  reference the executor counts (`LocalWaker`), as the other engines do,
  each in its own code: kqueue's registrations hold theirs the same way,
  but with the holding moved to source the two could share, kqueue's
  poll compiled to 790 instructions where it has 813, and what cannot be
  run here is left as it is.
  The waits that follow a task to the engine polling it,
  `PortableSource`, `PortableWait` and `PortableReadiness`, are the
  source `ruio-kqueue` compiles too, compiled over the instance (see
  "What two engines have in common" below). What the instance does
  for them is its own. A source's duplicate has one entry for both
  directions, added by the first to wait and changed by the second,
  and a write stays watched from then on, where kqueue's filter is
  armed for each wait. A wait that asks anew is an entry that fires
  once, and the instance still holds it once it has fired, by the
  file and the number of the duplicate: it is taken out before the
  duplicate closes, or the next wait's duplicate, which is as likely
  as not given the same number, would be refused.
  `ruio_epoll::set_foreign_epoll()` names the engine that waits for
  the threads that have none, as `set_foreign_kqueue()` does there.
  A look for work is a system call, as on kqueue, yet a runtime may spin
  on it (`Engine::SPINS`), as it may not there: with a server on one
  core echoing 64 bytes over loopback TCP to a blocking client on
  another, a spin budget of 20 µs took round trips from 50 to 109
  thousand a second, at 9.2 µs of the server's CPU each where they took
  8.9, and with both on one core cost one in a hundred of them. Between
  tasks the engine looks at the instance only while a task waits for a
  descriptor.
  `ruio::io::AsyncFd` and `ruio::io::portable::AsyncFd` compile from
  `shared/io` over the engine's registration and waits, as on kqueue.
  The local descriptor tries nonblocking calls, waiting on `WouldBlock`;
  a timeout or cancellation releases the wait without leaving a buffer
  with the kernel. The portable descriptor waits afresh for each hint
  it does not have cached, on the polling thread's engine or the one
  named with `ruio::io::set_foreign_epoll`. Each direction can report
  EOF. As on kqueue, priority and error interests are unsupported.
  Sockets, pipes and nonblocking character devices take owned buffers.
  Linux includes named FIFOs; pipe writes require `SIGPIPE` ignored,
  as it is by default in Rust. Other pollable descriptors, such as an
  eventfd, leave the call to the owner. `io` also offers the buffered
  readers and writers and `copy`, and `buf` the local pool and leases.
  TCP and Unix sockets compile from `shared/net/readiness` on both
  engines. On Linux `socket`, `socketpair` and `accept4` set nonblocking
  and close-on-exec in the call creating the descriptor. A listener asks
  for the backlog that io_uring's asks for, 1024 connections, which the
  engines' `net` modules read from one constant in
  `shared/net/backlog.rs`, where it asked for the 128 that Darwin holds
  one to: of a burst of 160 connections made before the first accept, as
  `tests/tcp.rs` makes one, Linux dropped the SYNs of those its queue
  had no room for, each of which then waits a second or more to send
  another. `bind_reuseport` gives each listener its own accept queue;
  unlike the single listener shared on Darwin, every one must keep
  accepting. Host names resolve on the blocking pool. The portable
  streams and listeners, and the waits of the portable UDP socket, use
  the polling thread's engine, a foreign reactor or the configured
  fallback.
  Kqueue tells a pooled stream read how many bytes are queued. Epoll
  does not. Rather than ask the kernel before every read, a stream starts
  with one lease and doubles the next `readv` batch after a full read,
  up to half the pool or sixteen buffers. A short read or `WouldBlock`
  takes it back to one.
  While the thread waits on one peer at a time, which a turn of the
  engine that reports one descriptor at most tells
  (`Registration::reported_several_last_turn`), the stream's
  `next_ready` finds nothing the first time it is asked after an item. A
  task that gathers what has arrived before it answers, as an echo does,
  then answers each read as it comes: its peer, which is waiting,
  receives the first of the answer while the rest of its message is
  read, and a read that would block comes after an answer that is whole,
  not before it. That is tokio's echo, which writes back each read, and
  what io_uring's stream gets by asking for a buffer less than a message
  while its thread is quiet. One connection echoing over loopback (see
  [TCP echo](#tcp-echo)) gains 7% with 16 KiB messages, 17% with 32 KiB,
  23% with 64 KiB and 11% with 128 KiB. Against tokio's rate, which
  itself moves by up to 5% from one sitting to the next, it ran at 0.94×
  to 0.99×, 0.86×, 0.75× and 1.17×, and runs at 1.00× to 1.05×, 1.01×,
  0.92× to 0.94× and 1.30×. Messages that fit a buffer are as they were,
  since a short read tells the stream that it has all there is. A
  message of 256 KiB, which goes back in five sends where it went in one
  or two, loses 4% (1.36× to 1.30×), and one of 1 MiB as much (2.10× to
  2.02×). Under load, which a turn that reports more descriptors tells,
  `next_ready` gathers as it did, as each send then costs the kernel a
  transmit and the peer a wake for nothing: with 2 to 1,024 connections
  the rates are within 1% of what they were, or above. Kqueue's stream,
  whose first read takes what is queued, is as it was.
  UDP compiles from the same source, over Linux's half of what
  Darwin's has. `recvmmsg` and `sendmmsg` take the batches that
  `recvmsg_x` and `sendmsg_x` take there, and `SO_REUSEPORT` is all of
  `bind_reuseport`, as the kernel hashes each sender to one socket of a
  port itself. The socket options and control messages that carry a
  packet's metadata are `ruio_udp::linux`'s, which the io_uring build
  asks for and reads too, so that a socket takes the same options and
  reports the same limits on either engine, segmentation and
  coalescing among them. A kernel older than Linux 4.18 ignores the
  record that asks for segments, so a segmented send is refused there
  rather than sent whole. A readiness receive takes its controls beside
  the buffer: the whole lease is payload, and the controls a socket's
  earlier owner asked for fit, where a ring receive keeps room for its
  own in each buffer.
  Epoll does not tell a datagram stream how much is queued either. One
  that has been taking a datagram at a time asks for eight once two
  receives in a row have found one, and from then on doubles a batch
  that fills and shrinks one that does not, across waits, as on kqueue,
  for UDP and Unix datagrams alike. Kqueue, with its count of the bytes
  queued beside it, asks after the first. Here that costs a stream
  whose datagrams come one at a time the leases of a batch that finds
  nothing: with 64-byte datagrams on loopback, a `recv_from_stream`
  took 2.61 µs of the process's CPU a datagram, the sender's included,
  where waiting for the second takes 2.33, and bursts of 2 to 64
  measured the same either way, from 2.04 µs down to 1.56.
  Files compile from `shared/fs/pool.rs` on both engines, each with a
  `backend` beside it for the system's own calls. An epoll instance
  refuses a regular file, which is always ready, so here as on kqueue
  every call that may wait for the disk is a job of the blocking pool,
  moving its bytes through a staging allocation, and `fs::File` is
  `Send` and `Sync` and is `fs::portable::File`; the file, its read
  stream and its poll methods are described with kqueue's below.
  Linux's half is `fallocate(2)`, which fills a range's holes and grows
  the file in one call: `File::allocate` reserves there what Darwin's
  can only check, and is `Unsupported` only where the file system has
  no such call. `sync_all` and `sync_data` are `fsync(2)` and
  `fdatasync(2)`, and Linux has no barrier to offer. Offsets are 64
  bits wide on its 32-bit systems too (`pread64`, `fallocate64`), as
  the engine's timespec is. `read_dir` reads through the standard
  library, 64 entries a job, and `read_dir_with_file_type` takes the
  entries' types in the same job, where asking each entry for its own
  is a job apiece.
  A job costs a wake of a worker and a wake back, and its bytes cross
  between two cores' caches through the staging allocation; the ring
  makes a read of what the page cache holds as it is submitted, with
  neither. So a read here is tried the same way before it becomes a job:
  `preadv2(2)` with `RWF_NOWAIT`, on the thread that polls it and into
  the caller's own buffer, takes what the kernel can give without
  waiting, and a read that would wait is the pool's as before. So is one
  that takes nothing, since Linux 5.9 and 5.10 can return no bytes short
  of the end of a file: where a file ends, a job's read says. A file
  that cannot say whether a read would wait, as tmpfs's, procfs's and a
  file server's cannot, refuses the call, as a kernel older than the
  call does, and is not asked again, so its reads cost what they did:
  6.7 µs for 4 KiB on tmpfs, before and after. A file open for direct
  I/O is never read so, as its read waits for the device whatever it is
  asked; the flag is looked at as the file is opened or adopted, which
  is every way the build has of coming by such a file, and one set
  afterwards through the descriptor is not seen. A read made so spends a
  step of the task's budget, so that a task reading cached data in a
  loop yields as one whose every read is a job does. With a file in the
  page cache of an ext4 file system and a core free for the worker, a
  read of 4 KiB at an offset takes 0.33 µs where it took 6.9 as a job
  and the ring's takes 0.47, one of 64 KiB 1.9 µs where it took 42 and
  the ring's takes 1.9, and one of 1 MiB 34 µs where it took 206 and the
  ring's takes 32; the poll methods' read of 4 KiB takes 0.45 µs where
  it took 7.0, and the ring's portable file's takes 0.63. A stream takes
  its batches the same way, each as one vectored read into its staging
  allocations, and still reads ahead of the last item it yields. With
  every byte summed, a 64 MiB file in the page cache streams through 4
  KiB buffers at 4.6 GiB a second where it streamed at 1.5 as jobs, and
  through 64 KiB buffers at 5.1 where it streamed at 2.8, for 211 and
  189 µs of CPU a MiB where the jobs took 715 and 379. Through 1 MiB
  buffers, one a read, it streams at 5.1 GiB a second where a job,
  copying on a core of its own while the task sums, gave 5.8, for 190 µs
  of CPU a MiB against 256; held to one core with the worker it streams
  at 5.1 against 4.9. What stays a job costs what it did: a write of 4
  KiB takes 7.0 µs where the ring's, which the kernel hands to a worker
  of its own, takes 4.8; `fs::read` of a 4 KiB file 8.0 µs against 2.2,
  and of 1 MiB 50 µs against 38; a status 6.5 µs against 5.1; an open
  and a close, a job each, 12.3 µs against 1.5. `tests/fs_epoll.rs`
  holds the build to which reads are made so. On a file system that
  cannot say whether a read would wait its tests skip, or fail under
  `RUIO_REQUIRE_EPOLL_CHECKS`, as the engine's do.
  What the io_uring build's files have beyond these stays with it:
  direct descriptors, polled files and direct I/O, which a staging
  allocation is not aligned for, registered buffers, vectored and
  linked operations, `fallocate`'s modes, `sync_range`, `advise` and
  `into_std`.
  Child processes compile from `shared/process` on both engines, with
  what their reaper waits on named by each. `Command` spawns through the
  standard library, the parent's ends of the pipes are nonblocking and
  wait as the portable sockets do, and one thread of the process reaps
  what exits, whether or not a runtime runs, as described with kqueue's
  below. Here that thread waits on `ruio_epoll::ProcessQueue`, an epoll
  instance of its own that watches a pidfd of each child (`pidfd_open`,
  Linux 5.3) and reports the child's exit, by its process ID, as a hint
  to go and reap it. The watch is the pidfd, which the reaper keeps
  beside the child and takes out of the instance before closing it: a
  process forked meanwhile holds a copy of every descriptor until it
  execs, an instance watches the open file, and a report left queued
  would name whichever child was given the process ID next. On a kernel
  without the call, or in a sandbox that refuses it, no watch can be
  made, and the reaper looks at each child every 25 ms, as it does on
  Darwin for one whose filter could not be armed;
  `tests/process_epoll.rs` runs so, on a thread whose seccomp filter
  fails the call. A `Child` keeps its process by its ID, as on Darwin,
  so the same rule holds: nothing else may reap these children. An exit
  reaches a waiting task by way of the reaper's thread, a wake more than
  the ring's poll of a pidfd takes: a `/bin/true` is spawned and waited
  for in 339 µs where the ring's takes 299, for 52 µs of the parent's
  CPU against 27, and held to one core in 290 µs against 281. What the
  io_uring build's children have beyond these stays with it:
  `Child::pidfd`, `signal` and `signal_group`, a kill of the group on
  drop, and the sessions, terminals, parent-death signals and classes
  that `Command` spawns a child into itself, all of which go through a
  pidfd that the `Child` holds from its spawn on.
  Signals compile from `shared/signal/thread.rs` on both engines, as
  described with kqueue's below: a handler notes the kind and writes to
  a pipe, a thread of the process wakes the listeners, and a listener
  needs no runtime. The thread is started by the first listener whose
  signal can be given a handler, and by none that is refused, which
  `tests/signal_epoll.rs` holds it to, where a process's threads can be
  counted. What a system's signals are is said once, with the
  kinds, in `shared/signal/unix.rs`, which io_uring's module reads too:
  Linux has 64, and refuses `SIGKILL` and `SIGSTOP`, which cannot be
  caught, and the faults, so that a program listens for the same kinds
  on either Linux build, the terminal's stops and the real-time signals
  among them, which Darwin's rule refuses or the system lacks. What
  stands behind a listener differs between the two on the one system.
  io_uring's handler writes to an eventfd that a task of each runtime
  reads on its ring, and its action has an empty mask; this one keeps
  the previous action's mask and flags, leaves a one-shot handler and an
  explicitly ignored `SIGCHLD` as they are (`Unsupported`), and wakes
  through its thread. A signal that a thread raises for itself is
  received in 1.9 µs where the ring's takes 2.0, as the listener reads
  the count the handler keeps, and one that another thread sends while
  the listener's task waits reaches it in 13 µs where the ring's takes
  6.6: the thread's wake, and the runtime's after it. Held to one core
  they take 3.1 and 7.7 µs against 2.0 and 5.0.
  `ruio-compat` builds for it as it does for kqueue, its build script
  giving both the adapter of `src/readiness.rs`: `Compat` reads and
  writes a local TCP or Unix stream as it is polled and waits on the
  stream's instance, `PortableCompat` adapts the portable streams, a
  child's pipes and the portable file, the `client` feature runs
  hyper-util's client on the portable streams, and `TokioReactor`
  registers a descriptor with tokio's reactor, whose own epoll instance
  then watches it beside the runtimes'. With them the build has what
  `cfg(ruio_io)` stands for, and the suites that name no engine run on
  it: `tests/tcp.rs`, `tests/foreign_reactor.rs` and the signals of
  `tests/stream.rs`, and of `ruio-compat` those of the adapters, the
  client, the pipes, the portable streams and file, TLS and tokio's
  reactor. One test of them stays with io_uring and the completion port,
  of sockets adopted from the standard library's: here the portable
  sockets adopt one (`from_std`), and the local ones do not.
  `ci/check.sh` lints, tests and documents the executor and `ruio` with
  the cfg, as with park's, and the library and the tests of
  `ruio-compat`, as the macOS job does, whose examples are for the
  adapters that receive into a pool; it fails if a build for io_uring
  has `ruio-epoll` among its dependencies, or one for epoll `ruio-uring`
  or `ruio-sys`.
- **macOS, iOS and watchOS: readiness, not completion.** Each runtime has its
  own kqueue. `kevent` waits for descriptor readiness, a timeout bounded by the
  next timer deadline, or an unpark via `EVFILT_USER`. `ruio::io::AsyncFd`
  registers a nonblocking descriptor. One read wait and one write wait
  can coexist; a second pending wait in the same direction fails with
  `AlreadyExists`. Readiness is a hint to retry a syscall, including at
  EOF, not a byte count.
  A registration's first read wait installs an edge-triggered read filter
  (`EV_CLEAR`), which stays until the descriptor closes or is taken back,
  so the registration knows whether a read may make progress:
  `clear_ready` records that one would block, and the filter's next event
  says that one may again. A wait for that event costs no call to the
  kernel once the filter is installed, and dropping it leaves the filter
  in place. `readable()` keeps its level meaning: it has the kernel
  evaluate the installed filter anew under a new key, so that no event the
  engine took before can complete it. Writes are not tracked, as an
  installed write filter reports every acknowledgement of a send: each
  write wait arms a one-shot filter, which dropping the wait disarms.
  The local sockets, `AsyncFd`'s owned-buffer I/O and the receive
  streams make no read while their registration knows it would block,
  and wait for the filter's next event after one that does; a
  64-byte request and reply then makes no change to the queue.
  `AsyncFd::async_io` runs the owner's own call the same way, tokio's
  `async_io` in shape, where a `readable()` wait before each read made two
  changes to the queue a round trip over a Unix socket pair: it makes none,
  and 410k round trips a second where the other made 345k.
  A TCP or Unix stream read that comes back short, or takes the last of
  the bytes the filter's latest event reported, has drained the socket:
  any byte that arrives after the event brings another, so the next read
  waits for one instead of first failing with `EAGAIN`. A stream at EOF
  stays readable, and a short read from a datagram socket or a terminal
  says nothing of what is left. With 64 connections echoing 64 bytes on
  one runtime of an M2 Pro, the readiness kept so took process CPU per
  round trip from 10.4 to 8.8 µs, and round trips from 93 to 110
  thousand a second.
  The first install or re-arm between engine turns is eager. In a burst,
  the entered engine reserves each later ticket immediately and submits up
  to 32 installs together before probing, parking or leaving its scope.
  Registration receipts do not dequeue readiness. A failed install wakes
  its own waiter; cancelling an unsubmitted ticket needs no kernel delete.
  Portable waits still arm directly on their selected queue.
  A busy turn probes the queue whenever a wait is pending. A probe that
  does not wait passes `KEVENT_FLAG_IMMEDIATE` and costs some 160 ns on
  Apple silicon; a zero `timespec` without the flag costs 12 µs. Spacing
  out empty probes as the completion port does was measured on an M2 Pro:
  two tasks yielding beside a pending read went from 10 to 34-38 million
  yields a second, but 64-byte round trips with a runnable task fell from
  49-56 to 37 thousand a second, and portable exchanges beside a yielding
  task took half as much CPU again, so kqueue keeps probing on every busy
  turn.
  Local `AsyncFd` also reads and writes owned buffers on sockets, anonymous
  pipes and nonblocking character devices. A syscall is retried on
  `WouldBlock`; dropping or timing out the operation cancels its filter.
  Socket sends use `MSG_NOSIGNAL`. Pipe writes enable Darwin's
  `F_SETNOSIGPIPE` on the open file description, including its duplicates.
  On a system without that flag, writes require `SIGPIPE` to remain
  ignored; they fail as unsupported under another disposition.
  Regular files use `fs::File`, since `O_NONBLOCK` does not make disk I/O
  safe to run on the runtime thread.
  `io::portable::AsyncFd` gives the caller a guard for its own syscall.
  Read and write filters have distinct tickets; a combined wait accepts
  either direction. `EV_EOF` is recorded for the filter that reported it,
  not as a hangup in both directions. Guards retain readiness until it
  is cleared, including by a syscall returning `WouldBlock`. Pending
  filters move with the polling task to another ruio runtime. A caller
  can wrap its own kqueue with `AsyncFd::with_interest(queue, Interest::READABLE)`.
  The runtime watches it without taking its events or changing its flags.
  For a child-exit queue the owner drains `NOTE_EXIT` with its own `kevent`
  interface and reaps its child; ruio does neither on its behalf. Named FIFOs
  lack the anonymous pipe's EOF semantics, and priority and error-only
  filters cannot be represented reliably; these requests are unsupported.
  TCP bind resolves on the calling thread; connect resolves hostnames
  through mDNSResponder, waited on by the runtime's kqueue, and races the
  addresses as Happy Eyeballs does, local and portable streams alike, as on
  every engine (see [Networking](#networking)). Local sockets do I/O on
  their owning runtime.
  `TcpListener::bind_reuseport` shares
  one accept queue per address within the process, not a set of independent
  sockets bound with Darwin's `SO_REUSEPORT`. Each runtime registers a
  duplicate descriptor with its own kqueue. A bind to port zero always
  chooses a new endpoint; an ordinary listener cannot join it.
  TCP and Unix listeners offer `incoming()`, which retries nonblocking accepts on
  readiness and yields accept errors without ending the stream.
  A local `TcpStream` can be handed off explicitly. `send_to` waits for
  an admitted write, then takes the original descriptor out of its local
  registration. A readiness future owns a clone of the registration, so
  extraction fails with `ResourceBusy` rather than stealing its fd.
  On error the original stream, including its write state, is returned.
  The token owns only the fd. `receive` builds a new local registration;
  the source runtime need not stay alive or drive any subsequent I/O.
  The TCP and Unix streams and listeners in `net::portable` instead own
  nonblocking sockets independent of a runtime. TCP connect resolves
  hostnames as the local stream does; Unix streams use pathnames or connected
  pairs, not Linux's abstract namespace. A transfer attempts the syscall
  first. Inside ruio, a wait owns a one-shot kqueue filter on a private
  descriptor. Moving or cancelling it cannot remove a sibling wait, and
  its ticket prevents an old event from waking a replacement.
  Outside ruio, `io::set_foreign_reactor` lets a portable socket wait on
  its polling executor. Each socket registers at most once, for both
  directions. An unhandled thread leaves it unregistered; a refusal is
  cached. Each direction fans readiness out to the live operations waiting
  on it. Dropping a wait releases its task; repolling on ruio uses the
  native kqueue even if the socket already has a foreign registration.
  Where the reactor does not take a wait, `io::set_foreign_kqueue()` can
  designate the current engine as a process-wide fallback. The embedder
  keeps turning that engine; the setting and its wait tickets are weak
  references. Replacing or clearing the setting redirects new waits only.
  An armed fallback filter keeps its ticket off-runtime and migrates when
  polled on an entered ruio engine. Driver shutdown closes ticket admission
  and wakes its waiters even if another thread still pins the queue fd.
  Generic portable `AsyncFd` uses these native filters directly, preserving
  directional EOF and read-only event queues. With nowhere to wait, a new
  wait returns `Unsupported`.
  `ruio_compat::TokioReactor` uses Tokio's Unix `AsyncFd`. The first Tokio
  runtime to register the socket drives its foreign waits until close or
  `into_std`, even if the process setting changes. Deregistration happens
  while the descriptor is still open and nonblocking.
  `net::UnixListener` binds a pathname and accepts one connection at a time.
  A `net::UnixStream` connects by pathname or comes from a socket pair;
  both use the same owned-buffer I/O and shutdown as TCP. The listener
  never unlinks its pathname.
  Accept, read and write futures can be timed. `read_exact`, `write_all`
  and `write_all_vectored` have a single deadline across short transfers;
  timeout disarms the readiness wait and hands the buffer back. A vector
  send keeps a cursor, not borrowed iovecs, between attempts.
  `write_behind` sends one bounded batch inline. If bytes remain, a local
  task owns the buffers and a descriptor for the tail. Only one detached
  write is admitted per stream; `try_flush` returns `None` while it runs.
  A failed detached send leaves a gap in the byte stream, so later writes,
  flushes and shutdown report its error. Reads do not wait for it.
  `ruio_compat::Compat` on either stream buffers reads for `AsyncBufRead` but
  sends directly from the caller's slices. A short write reports what the
  socket took. It does not leave its own writes behind; its writes,
  flushes and close still observe a `write_behind` on the underlying stream.
  With `ruio-compat`'s `client` feature, hyper-util's pooled client uses
  portable TCP streams and ruio's executor and timer. It runs under ruio
  without installing a foreign reactor.
  `net::UdpSocket` binds standard socket addresses and reports its local
  address. `send_to` and `recv_from` take or return the peer address for
  each datagram. `connect` selects the peer for `send` and `recv` and
  `peer_addr` reports it. Each send or receive transfers one datagram,
  including an empty one, and returns the owned buffer on success, error
  or timeout. A receive counts the bytes copied and discards any tail.
  `UdpSocket::bind_reuseport` keeps one real socket per member, unlike
  the shared TCP listener. Darwin's `SO_REUSEPORT` permits the binds;
  its [unicast PCB lookup](https://github.com/apple-oss-distributions/xnu/blob/xnu-12377.121.6/bsd/netinet/in_pcb.c#L2575-L2667)
  does not distribute senders as Linux's does. A thread per bound address
  reads all group sockets on a private kqueue. It hashes the sender's
  address and port to one matching connected member or, if none match,
  to one unconnected member. The hash needs no per-sender storage.
  Adding, dropping or reconnecting a member can change the assignment.
  Each member keeps at most 256 packets and 1 MiB of payload. A full
  queue drops new arrivals rather than stalling other members or splitting
  a flow. One notification byte makes a nonempty queue readable to its
  runtime. Ordinary and pooled receives take from the same queue; sends
  and socket options use the native socket directly. The group's last
  drop releases the bind without requiring its creating runtime to run.
  This contract covers unicast delivered to this process and bound
  address. Recognized multicast and limited broadcast copies stay with
  their native recipient; if destination metadata is unavailable, wildcard
  binds assume unicast. Subnet-directed broadcast is not reliably identifiable.
  `net::UnixDatagram` also transfers one message per send or receive, for
  connected pairs and pathname sockets. `recv_from` can return an unnamed source; use a bound
  pathname when the receiver needs to reply with `send_to_addr`.
  `recv_stream` on all four socket types yields one `BufBundle` per
  receive. A zero-byte receive ends a byte stream but yields an empty
  datagram. UDP's `recv_from_stream` uses the flags and sender from
  `recvmsg`; it reserves the same 32 or 48 bytes per buffer as io_uring
  for IPv4 or IPv6. When the pool is empty, only a socket with data
  queues for a lease. Dropping a waiting stream leaves unread data in
  the socket and releases its readiness wait or place in the pool queue.
  `fs::File` and `OpenOptions` open files on the blocking pool. Reads and
  writes at the shared position or an explicit offset stage bytes so the
  worker never touches the caller's buffer. A submitted job may still
  write or advance the position after its future is dropped. `sync_all`
  and `sync_data` also run on the pool, as do file metadata, permissions and
  resizing. Path operations use the standard library on the pool, including
  whole-file reads and writes, links, copying, renaming and removal.
  `sync_all` and `sync_data` flush with `fcntl(F_FULLFSYNC)`, as the
  standard library's do, which drains the device's whole queue;
  `sync_barrier` flushes with `F_BARRIERFSYNC`, which has the device keep
  the file's writes ahead of those that follow without waiting for them
  to be durable, as Apple has iOS apps do unless they need durability. A
  4 KiB write and its sync took 2.9 ms with `sync_all` or `sync_data`, and
  0.39 ms with `sync_barrier`, on an M2 Pro.
  `File` and `portable::File` implement the owned-buffer I/O traits at the
  shared position. Single reads and writes stage at most 2 MiB and can complete
  short. Timing out a submitted job returns the caller's buffer; the worker
  can still advance the cursor or write its staged bytes.
  `File::allocate` verifies existing backing with `F_LOG2PHYS_EXT`; it
  cannot fill a hole in place. Growth uses `F_PREALLOCATE` with
  `F_ALLOCATEALL` from physical EOF, then extends the logical length and
  verifies the new tail. A filesystem that cannot report backing may
  return `Unsupported`, even after growth. Callers must exclude concurrent
  size and extent changes, and copy-on-write can require more space later.
  `File::read_stream` reads ahead: one job fills up to four staging
  allocations of the pool's buffer size, at most 1 MiB, with one `readv`,
  and the stream yields them one per item, each once it can claim a lease,
  starting the next job as it yields the last it holds. A job runs only
  while nothing is read ahead, so items come in the file's order. The
  worker owns the staging allocations, never the thread-local leases; on
  delivery an allocation and a lease's exchange, with no payload copy.
  Each 64 KiB buffer took two thread hand-offs when each read was a job of
  its own: reading 64 MiB from the page cache in 64 KiB buffers went from
  7.6 to 11.5 GiB a second on an M2 Pro, and from 730 to 340 instructions
  a KiB; 256 KiB buffers from 12.3 to 14.5 GiB a second; 1 MiB buffers,
  one a read, are as they were. Dropping a wait for the next item
  preserves the read; dropping the whole stream drops what it read ahead
  but cannot stop a running syscall.
  `read_dir` reads at most 64 entries per job. The reader keeps a pending
  batch if `next_entry` is dropped. Entry metadata is looked up through
  the open directory on the pool, without following a symbolic link.
  `fs::portable::File` is the same `Send + Sync` file: moving it between
  threads neither reopens it nor resets its cursor. `read_exact_at` fills
  only spare capacity and returns partial data at EOF. `write_all_at`
  stages its bytes once for the whole write. Neither moves the cursor.
  The poll API keeps at most one blocking-pool transfer in flight and
  stages up to 2 MiB. The reader's position is the descriptor's position
  minus unread staged bytes. A seek or a change from reading to writing
  accounts for those bytes. `poll_flush` and `close` wait for accepted
  writes; dropping the file lets the worker finish. `PortableCompat<File>`
  uses these methods on any polling thread, without a foreign reactor.
  `process::Command` uses the standard library's spawn. A single reaper
  watches owned children with `EVFILT_PROC` and `NOTE_EXIT`. The event is
  a hint: `try_wait` supplies the status, and a watch that could not be
  armed or fired before the child became waitable is retried. `wait` closes
  stdin; cancelling it does not lose the status. Dropping a live handle
  transfers reaping to that thread, independently of any runtime. macOS
  has no pidfd: callers must not separately reap these children or set
  SIGCHLD to auto-reap. `kill_on_drop` targets only the child.
  Nonblocking parent pipes use the same native and foreign readiness
  paths as portable sockets. `wait_with_output` drains stdout and stderr
  concurrently, including when either pipe fills.
  `signal` installs handlers on first subscription and keeps them for the
  life of the process. A handler records the signal generation atomically,
  nudges a dispatcher through a nonblocking pipe, and forwards to any
  previous handler. The dispatcher wakes listeners outside signal context;
  their generation snapshots exclude old notifications. One-shot handlers,
  explicit SIGCHLD ignore and unsupported signal kinds are not replaced.
  CI's `macos` job runs kqueue conformance and readiness tests and the
  `ruio` socket, descriptor, file, process and signal tests, plus Tokio
  reactor, loopback Hyper client and portable-file adapter tests natively.
  iOS shares the kernel and runs the same engine and modules, and a build
  for Mac Catalyst, whose target OS is iOS, selects them too. An iOS app's
  sandbox does not let it start other processes, so `process::Command`
  fails on a device. watchOS shares them as well and sandboxes its apps
  alike, and has no `fork`, so a command that needs one, with `pre_exec`,
  a user or a group, fails with `Unsupported` on its simulator too; on a
  watch, BSD sockets reach no network (TN3135). CI's `ios` and `watchos`
  jobs run the `macos` job's tests on the simulators, whose programs run
  on the host's kernel: they check the build for each system, its link
  and its userland rather than a device's kernel.
- **Windows: an I/O completion port, a proof of concept.** The
  executor runs on `ruio_iocp::Iocp` on Windows. A park waits on the port
  with `GetQueuedCompletionStatusEx` until the earlier of its timeout and
  the timer, and waits out the rest of a wait that ends early; what ends
  it on time is the engine's own timer, below. An unpark posts a packet
  of its own, once for several, by the flag the park engine's uses, to a
  port the engine shares with its unparkers, so that one after the engine
  is gone posts to a port nothing reads rather than to a closed handle. A
  check for work takes what the port has without waiting and keeps it for
  the next turn. Its files (`fs::File`), named pipes (`pipe::NamedPipe`)
  and sockets (`net::TcpListener`, `net::TcpStream`, `net::UdpSocket`)
  read and write with owned buffers: an operation's buffer moves into a
  slot on the heap that begins with its `OVERLAPPED`, whose address the
  port hands back with the completion; a future dropped first cancels its
  operation with `CancelIoEx` and leaves the slot to the engine, which
  frees it, buffer and all, once the cancellation's completion comes, as
  the driver does with an orphaned operation; and dropping the engine
  waits for those, up to its shutdown timeout, and frees what has
  completed by then however short that is. A listener accepts with
  `AcceptEx`, onto a socket made as the accept starts and kept in the
  slot, so that a dropped accept closes a connection it had accepted by
  then, and reads the peer's address from what `AcceptEx` wrote, with
  `GetAcceptExSockaddrs`, rather than ask the stream for it, a call
  more for every connection; a stream connects with `ConnectEx`,
  which wants its socket bound first. Winsock's provider hands the three
  out as function pointers. A datagram goes with `WSASendTo` and comes
  with `WSARecvFrom`, its address in the slot beside the buffer. A
  socket's operation reports its outcome through
  `WSAGetOverlappedResult`, so its errors are those the standard
  library's sockets give. Sockets are made and bound here, as the
  standard library makes and binds its own, so that one of IPv6 reaches
  IPv4 addresses too, in their IPv6 form, as Linux's do and Windows' do
  not unless asked (`IPV6_V6ONLY`); what needs no waiting besides,
  addresses and options, goes through the standard library's sockets,
  which the types hold. Two of Windows' ways with datagrams are made
  every other system's: one longer than its buffer fills the buffer
  without an error, and one sent to a port nobody has fails no later
  receive (`SIO_UDP_CONNRESET`). The first needed more than a mapped
  error. A call that fails at once has queued a completion all the same
  if its operation completed with a warning, as that receive does when
  the datagram is there already, and freeing the slot then would hand
  the port a dangling one. So a slot's `OVERLAPPED` starts as
  `STATUS_PENDING`, and a failed call whose status is no longer pending,
  and is no error, is waited for like any other. `ReadExact` and
  `WriteAll` loop a read or a write over a slice of what is left. A named
  pipe's server end waits for its client with `ConnectNamedPipe`
  (`NamedPipe::wait_for_client`), which a client that came first fails
  with `ERROR_PIPE_CONNECTED`, meaning that it is connected. A file
  is opened with `OpenOptions`, on the engine's thread or, as the
  standard library's file, on any other (`open_std`, `File::from_std`),
  and lends that file in an `Arc` (`File::as_std`) for the calls Windows
  has no overlapped form of. Its bindings are written by hand from the
  SDK's headers, as `ruio-sys`'s are. What it lacks so far: a turn that
  costs no call to the port while an operation is in flight, and
  counting the executor's wakers rather than cloning them.
- **A pool on the port.** A port has no buffers for the system to pick
  from, as io_uring's provided-buffer rings are, so `ruio-iocp`'s
  `BufPool` is the thread's, with the names, the methods and the refused
  arguments of io_uring's: buffers allocated as they are first needed,
  and leases that return theirs when dropped. Readers that find every
  buffer leased wait in a line, and a buffer that returns is handed to
  the first of them, and wakes it alone; a task that asks whether one is
  available waits in the line too, in one place however often it asks.
  Left in the pool for whoever asks first, it would go to a reader that
  never waited as readily as to the one woken for it, and a stream with
  data always at hand could keep the others out for as long as it had
  any. A stream receives into the pool (`TcpStream::recv_stream`)
  without holding a buffer while it waits: a receive of no bytes waits
  in its place, which the system completes once the socket has data, and
  only then does the stream claim a buffer, and receive into it without
  waiting, on a socket the first poll makes non-blocking. So a receive
  costs one completion, and the streams that wait leave the buffers to
  those that have data. The receive into the buffer costs no turn of the
  port at all, and counts as an operation that finishes as it starts
  does, below, so that a stream whose data keeps coming yields to the
  other tasks as such operations do. A receive fills one buffer, where
  io_uring's fills as many as the data takes, and `next_ready` gathers
  what it left behind. A file reads into the pool too
  (`File::read_stream`), one read in flight at a time from an offset on;
  a file gives no sign that data has arrived, so the read holds its
  buffer from when it starts, which suits a file on a disk.
- **Writes on the port.** `TcpStream::write_all_vectored` sends any
  `IoBufs` with one `WSASend` that names them all, and again with what a
  short send left. `write_behind` leaves a send to the engine. For that
  an operation can be detached: started with no future, in a slot that
  is the engine's from the start, and told its outcome as its completion
  comes, as the driver tells a detached operation's. No future's drop
  cancels one, so the engine keeps those in flight and cancels them as
  it is dropped, rather than wait out its timeout and leak what they
  hold; what one holds must not hold the engine, which would then never
  be dropped. A write behind is one detached send of all its buffers,
  under 4 GiB, where io_uring's goes as a chain of sends when it is
  large. It shares the stream's socket, so that a stream dropped first
  closes once the send has finished, and records how it went: the
  stream's writes after it wait at a gate until it has, and fail with
  its error, handing their buffers back, and `flush` and `try_flush`
  report it. `set_linger` and `linger` go through `setsockopt`, as the
  standard library has not made its own stable. A socket that lingers
  refuses to close while it does not block, so one that a pooled receive
  made non-blocking is made blocking again as it closes.
- **The port's timer and its shortcuts.** A wait on the port ends at a
  tick of Windows' timer, 15.6 ms apart by default, so a sleep of a
  millisecond took 12. The engine's deadline is now a high-resolution
  waitable timer, which Windows 10 has from its version 1803, whose
  expiry a wait completion packet of `ntdll`'s posts to the port, as the
  Go runtime wakes its poller: a turn that waits until a deadline sets
  the timer first, and the wait's own timeout stands behind it, alone
  where the system has no such timer. The packet waits for the timer
  rather than for a deadline, so a deadline that has not changed since
  the last turn costs no call and one that has costs one, and a packet
  from a deadline since replaced is no work: a turn that delivered
  nothing else waits on. A window the wake may come anywhere within
  (`Engine::wake_between`) that has room for a tick sets no timer: a
  high-resolution timer takes no tolerance (`SetWaitableTimerEx` refuses
  one with `ERROR_INVALID_PARAMETER`) and wakes the thread at a moment of
  its own, where the wait's own timeout ends at a tick, as Windows ends
  every other wait due by then, the process's and other programs'. The
  room is the longest tick, 15.625 ms whatever finer ones a process asks
  for (`GetSystemTimeAdjustment`), and the millisecond the timeout is
  rounded up to; the wait lasts until the first tick after the latest
  time that leaves it that room, so that the wake is due for as many of
  the thread's timers as it can be. A narrower window sets the timer for
  its roundest time. A hundred tasks sleeping 50 to 250 ms at a time for
  4 s, with a tenth and a quarter of each sleep as its tolerance, woke
  their runtime 539 and 277 times, where they woke it 2,010 times with
  none, the sleeps ending 4.8 and 9.2 ms late on average; spread over
  eight runtimes they woke them 1,650 and 911 times between them, at 761
  and 361 distinct moments, where the high-resolution timer at each
  window's roundest time woke them 1,623 and 1,048 times, at 616 and 306
  moments that were theirs alone. An engine built with
  `Builder::coalesce_timer` waits so for every window, a narrow one too,
  which may then end as much as a tick late, as any wait of the thread's
  own does: for work whose timers need not be on time. A stream's socket
  and a datagram socket, where its provider gives it a handle of the
  system's own, and a file on a disk ask the system to queue no
  completion for an operation that succeeds during the call that starts
  it (`FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`).
  Such an operation is finished by the poll that started it, with the
  count the call gave, and one left to finish by itself is told before
  `detach` returns. A receive that cuts a datagram short fails its call
  with `WSAEMSGSIZE`, yet the system completed it, with a warning, and
  queues its completion all the same, which the status the call left in
  its `OVERLAPPED` tells. On a machine with Windows 11's build 26300, a
  datagram sent from a task in a loop costs 4.6 microseconds where it
  cost 6.3 when each send waited for a turn of the port. Listeners, pipes
  and other files are left out. An operation that costs no turn
  lets its task go on without one, so only 64 may finish so between two
  turns, as many as the executor runs tasks between two: past that an
  operation waits for the turn before it starts, and a write behind, and
  a stream's receive into a pool, yield the same way. And a turn that
  would not wait asks the port for nothing when no operation is in
  flight and no unpark has posted, as the port then holds nothing for
  it; on a runner of CI's the call costs some 11 microseconds when the
  port is empty. On one such runner, the engine before these and after:
  a sleep of a millisecond takes 2.0 ms where it took 11.6 to 12.9; two
  tasks yield to each other 58 million times a second where they did 5.3
  million; a stream moves 6,930 MiB a second where it moved 6,050, and
  6,710 into a pool where it moved 5,955; round trips of 64 bytes are 88
  thousand a second as they were, and a file is written and read as
  fast as it was. With a read in flight, probing on every turn in that
  comparison gave only 5.4 million yields a second.
  Between runnable task batches, IOCP now spaces out probes after an
  actual empty dequeue. With an unchanged count of pending operations
  and handle waits, it skips at most 15 successive probes. At the first
  batch boundary 32 µs or more from the start of the last probe, it
  checks again even if it has not spent those turns. A stashed
  completion, a posted wake or a due deadline ends the delay.
  This trades a bounded delay in noticing new packets under load for
  fewer empty kernel calls; it is not a user-space test that the port is
  empty: Windows [updates the status block on dequeue](https://learn.microsoft.com/en-us/windows/win32/fileio/i-o-completion-ports),
  so polling `OVERLAPPED.Internal` cannot replace the port probe.
  `submit`, `has_work`, all parks and the shutdown drain stay
  eager. Windows CI compares the two yield rows of `examples/speed.rs`
  and 64-byte round trips both with and without a runnable task against
  the preceding revision on the same runner.
- **`net`, `fs`, `io` and `buf` on Windows.** `ruio::net`, `ruio::fs`
  and `ruio::io` are there in part, in `src/iocp/net/`,
  `src/iocp/fs/` and `src/iocp/io/`, which `lib.rs` names `net`,
  `fs` and `io` on that engine, under the names and with the signatures
  of io_uring's, so that code written to them builds for both, and
  `ruio::buf` re-exports the port's `BufPool`, `BufLease` and
  `BufBundle`. `net` has `TcpListener` (`bind`, `bind_reuseport`,
  `accept`, `incoming`, which keeps one accept in flight where io_uring's
  keeps a multishot one armed), `TcpStream` (`connect` by
  `ToSocketAddrs`, `read`, `write`, `read_exact`, `write_all`,
  `write_all_vectored`, `write_behind`, `flush`, `try_flush`,
  `recv_stream`, `shutdown`, which waits for a write behind as
  io_uring's does, `send_to`, which moves the stream to another core, and
  the addresses and options, `linger` among them, `async` as on io_uring
  though they wait for nothing), `UdpSocket` (`send_to`, `recv_from`,
  `recv_stream`, `recv_from_stream` and the rest), and `lookup_host`.
  `fs` is in two halves,
  as Windows has an overlapped form of reading and writing a file and of
  little else. Reads and writes go through the port, at an offset or at
  the file's position, which the `File` keeps, as Windows keeps none for
  overlapped I/O; `read_stream` reads into a pool from that position on,
  and moves it. A write at the position of a file opened to append
  leaves the position at the end of the file, as on Linux, which the
  next read at the position asks the system for. The rest runs on the
  blocking pool as the standard library's call: opening a file,
  `sync_all`, `sync_data`, `set_len`, `allocate`, `set_permissions` and
  `metadata`, every function that takes a path, `symlink` among them,
  and `read_dir`, 64 entries a job.
  Those hold no file of the port, so their futures are `Send` when their
  arguments are, as on io_uring; for that, `fs::write` copies its buffer
  for the pool's thread. `allocate` checks `FILE_WRITE_DATA` on the open
  handle and accepts ordinary local disk files, not sparse or compressed
  streams. When more storage is needed it sets `FileAllocationInfo` and
  verifies the allocation before extending EOF; it never requests a
  smaller allocation or falls back to an EOF-only reservation. Size and
  extent changes must be serialized while the worker runs. `symlink`
  makes a link to a directory if its original names one
  then, as Windows has links of two kinds, and needs a privilege. And
  `read_stream` reads a file on a disk to its end, where io_uring's is
  for the files that data arrives on and refuses a regular one. `io` has
  the traits a `TcpStream` and a `File` at its position implement,
  `AsyncRead` and `AsyncWrite`, with the `read_exact`, `read_to_end` and
  `write_all` that come with them, and `copy`. They ask nothing of an
  engine but a stream's own read and write, and are one file,
  `shared/io/traits.rs`, which both builds compile, as they do
  `shared/net/addr.rs`:
  the two that name no engine. An operation's `timeout` is the engine's:
  it keeps the operations that have one by their deadlines, the first of
  which ends a park, and cancels one that has not completed by its own,
  whose future then fails with `ERROR_TIMEOUT`, of `TimedOut`, and hands
  its buffer back, as a linked timeout's does on io_uring. A UDP socket
  receives into a pool as a stream does: a receive of no bytes that peeks
  (`MSG_PEEK`) waits in its place and leaves the datagram in the socket,
  and the datagrams that have arrived are then received without the port,
  each into a buffer of its own, whose first 32 or 48 bytes it leaves
  out, as io_uring's header and address take them, so that a pool cuts a
  datagram short where it does there. Sockets and files taken from the
  standard library (`from_std`, `From`) are associated with the thread's
  port as they are taken, so taking one where no runtime runs panics; a
  file the standard library opened is opened for I/O that waits, which
  no port takes, and its operations finish during the calls that start
  them, waiting for the device. `File::into_std` hands a file back at
  the position the `File` kept. A stream moves to another core
  (`TcpStream::send_to`) as its socket leaves its port, which Windows
  8.1 and later do (`NtSetInformationFile`, with
  `FileReplaceCompletionInformation`) once the port has delivered the
  completions of all of the socket's operations, a cancelled one's
  included, and the port of the core that receives it takes it.
  `TcpListener::bind_reuseport` has the listeners of the process bound to
  one address share one socket, which no port has, as Windows has no
  `SO_REUSEPORT`: of several sockets bound to one address with
  `SO_REUSEADDR`, the first bound takes every connection, and of several
  `AcceptEx` waiting on one listener, the last started takes the next,
  so that the core that accepted last would accept again. Each core's
  accept takes a connection with an `accept` made at once, and otherwise
  waits for the socket to be ready on its own port with a poll of the AFD
  driver's; when a connection arrives, the polls of all the cores that
  wait complete, and the first to accept takes it. So a core takes as
  many connections as it is free to take, where Linux's kernel deals
  them out by a hash, at the cost of waking every core that waits for
  each connection: on four cores, the one running the clients took none
  of 800 connections, and the others 221, 266 and 313. The first
  listener to bind an address makes the socket; local and portable listeners
  find the same queue in a weak process-wide registry. Local accepts put the
  accepted stream on their own port, and portable accepts leave it portable.
  Portable peers use the same AFD socket identity and lazy foreign reactor
  registration. Each owns a duplicate handle for `into_std`: Winsock shares
  socket mode across duplicates, so this export must not restore blocking
  mode. The address is released when all handles, including exports, close.
  A local shared accept's timeout runs on the runtime's timer.
  `UdpSocket::bind_reuseport` instead sets Winsock's
  [`SIO_CPU_AFFINITY`](https://learn.microsoft.com/en-us/windows/win32/winsock/winsock-ioctls#sio_cpu_affinity-opcode-setting-i-t3)
  before binding. Each core binds a separate socket for its processor,
  on its own completion port. Receive-side scaling steers each network
  flow to one socket; it need not give every core equal traffic. On
  [loopback](https://github.com/microsoft/msquic/issues/1234), delivery
  can follow the sending CPU instead, so a local
  sender that migrates can reach different sockets. The Winsock option
  does not reserve the port for the process. `io` has neither Linux's
  `splice` nor the two Unix `AsyncFd`s.
- **Send I/O, processes and signals on Windows.** What is `Send` on
  io_uring is on the port too, built on `ruio_iocp::portable`: waits
  that any thread may hold and poll, each running on the port of the
  engine current where it starts, and handles that no port has. A
  `HandleWait` associates a wait completion packet of `ntdll`'s with a
  handle, which the system posts to that port once the handle is
  signaled. Without the NT wait-packet API, a one-shot Windows
  thread-pool wait relays signals for events, threads and processes.
  Its duplicate keeps the object open through callback rundown. A
  queued relay post pins its old registration until dispatch, even
  across cancellation. The fine timer remains independent.
  A `ReadyWait` polls a socket's readiness through the
  engine's handle of the AFD driver, as mio does, and the poll completes
  to the port as any operation does. Each port keeps one poll per base
  socket: with overlapping [AFD polls](https://github.com/python-trio/trio/wiki/notes-to-self#afd-labpy)
  Windows can deliver a read event to the write request and leave the
  read pending. The poll covers the union of the waiters' interests;
  widening it cancels and drains the old poll first. A completion
  publishes readiness only to matching waits and notifies the remaining
  tasks to rearm. A wait polled from another thread continues on its
  original port. Dropping one waiter leaves the others registered;
  dropping the engine cancels its polls so the waits can start again.
  `net::portable`'s sockets are nonblocking, and read and
  write with Winsock's calls made at once on whichever thread polls
  them, waiting with a `ReadyWait` only when there is nothing to read or
  no room, with the hints and the budget they have on io_uring, and on
  the foreign reactor where the thread is one of its. `fs::portable`'s
  file reads and writes overlapped, with no port and an event of its
  own in the `OVERLAPPED`, whose low bit is set so that no completion
  goes to a port even for a handle that has one, and waits for the event
  with a `HandleWait`; it keeps its position as the thread's file does,
  and `OpenOptions::open_portable` opens one on the blocking pool.
  An owned transfer with a timeout issues on a duplicate handle. A
  Windows thread-pool timer can then cancel just that `OVERLAPPED` even
  if the polling task moves, without borrowing its buffer or driving
  its port. Expiry requests cancellation; the I/O result decides whether
  it won. The event and the timer callback must both finish before the
  request slot can be reused.
  `process` spawns with the standard library and waits for the process's
  handle. Its pipes take over the standard library's ends, which are
  overlapped and no port's, as portable `Pipe`s: a pipe gives no sign of
  data or room short of an operation that completes, so each keeps a
  read and a write of its own in flight, with a buffer of 64 KiB, as
  mio's do, and a write is a copy into that buffer, done as far as the
  caller can tell. `Command` has `creation_flags` and `raw_arg` in place
  of what Linux alone has. `signal` delivers the console's control
  events: Ctrl+C, Ctrl+Break, a window closed, a log off and a shut
  down. The handler `SetConsoleCtrlHandler` installs runs on a thread the
  system makes for it, so it sends on the kinds' channels itself, and a
  listener needs no runtime; an event with no listener goes on to the
  system, which ends the process, and the handler of one after which the
  system ends the process does not return while a listener winds down.
  Off-runtime, `io::set_foreign_handle_port()` lets a running ruio
  runtime serve waits for process handles, overlapped file and pipe
  events, and socket readiness. The setting is process-wide and weak:
  it does not keep the runtime alive or drive its port. A local runtime
  takes priority, as does a foreign reactor that takes the socket wait.
  Replacing or clearing the selection affects new waits only. Registration
  and shutdown share a gate so that a retained OS port cannot accept a
  wait after its dispatcher has shut down. The first socket poll opens
  the port's AFD helper under that gate; configuring the port for file
  I/O alone opens no AFD handle. Without a live backend a new wait
  fails with `Unsupported`.
- **An adapter for each kind of engine.** `ruio-compat`'s `Compat` is
  one of three types, one to a build, as the engine is: the ring's, the
  completion port's, and the one that reads and writes a stream as it is
  polled, in `src/readiness.rs`, which kqueue and epoll have and which
  is described with kqueue's streams above. io_uring keeps the one it
  had, in `src/ring.rs`, which is written against the ring: its reads
  and writes are the ring's operations, which take a descriptor and
  borrow nothing, so it holds them unboxed beside the stream it owns; it
  sends with `MSG_WAITALL`, receives into a pool, and leaves a send in
  flight to the ring when it is dropped. Moving it to a file of its own
  changed none of its code: `ruio-bench`'s release binary has the same
  11,571 functions, each of the size it had. The completion port has the
  other, in `src/generic.rs`, built on what every engine's streams have:
  the reads and writes the traits of `io` give, and a stream socket's
  own `write_all`. Those futures borrow the stream, so the adapter keeps
  the stream in an `Rc`, lends it to them from there, with the one
  `unsafe` block of the file, and drops them before it; for that it has
  `get_ref` and no `get_mut` or `into_inner`. It costs what the ring's
  does not: an allocation for the `Rc` as an adapter is made, a boxed
  future for a shutdown, and, when an adapter is dropped with a write
  still in flight, a task that sees the write out and then closes the
  stream, which the adapter cannot leave to an engine it knows nothing
  of. Dropped where no runtime runs, which `try_handle` tells it, it
  cancels the write instead. A socket's write is its `write_all` because
  the adapter starts a write and leaves it, with nobody to poll it: a
  plain write the system cut short would leave the rest unsent until the
  next write, flush or close, and its reader waiting. It adapts a
  `TcpStream` and a `File`. For TCP, `Compat::with_pool` starts the
  socket's `recv_stream` at the first read. The two adapters share the
  code that lends out a lease, copies its unread suffix, and returns it
  as soon as the caller consumes the last byte. On IOCP a socket waiting
  for data does not take a lease until it has something to read.
  `PortableCompat` and the client build on both engines, as the port's
  portable streams, pipes and file have the names and the poll methods
  of io_uring's. `TokioReactor` registers a socket with tokio as a
  `tokio::net::TcpStream` there, since tokio has no `AsyncFd` on
  Windows: a duplicate of the socket's handle, which tokio polls with an
  AFD poll of its own and closes as the registration drops, leaving
  ruio's socket open. A child's pipes have no socket readiness to
  register; they can use the independently selected handle port. The
  Windows suite exercises large-body HTTP/1.1, HTTP/2 and TLS echoes over portable
  streams under ruio's own runtime, as well as the foreign reactor. The
  implementations of the traits, `Executor` and `Timer`, are shared.
  `build.rs` chooses by the engine, and says which it chose with a cfg,
  `ruio_compat_ring`, `ruio_compat_generic` or `ruio_compat_readiness`,
  on which the library and its tests gate what an adapter alone has, so
  that an engine is given an adapter, and its tests, in the one place;
  and a build for io_uring that asks with `--cfg ruio_compat="generic"`
  gets the second adapter, for Unix streams too: there it runs before a
  change reaches a Windows machine.
- **Testing the Windows engine.** CI's `windows` job lints and tests the
  four crates that build whole on Windows, on a `windows-latest` runner,
  `cargo test -p ruio-engine -p ruio-iocp -p ruio-executor -p ruio`, and
  all targets of `ruio-compat`, including its pooled server examples.
  The other crates are Linux's, so `cargo test --workspace` does
  not build there. Most of `ruio`'s test files name nothing one engine
  alone has, or keep what does to its build test by test:
  `tests/sockets.rs`, `tests/files.rs`, `tests/addr.rs` and
  `tests/io.rs`, and those of `net` and `fs`, `tests/tcp.rs`,
  `tests/udp.rs`, `tests/fs.rs` and `tests/stream.rs`, whose direct
  descriptors and zero-copy sends are io_uring's; so do
  `ruio-executor`'s, and `ruio-compat`'s `tests/adapter.rs`,
  `tests/rustls.rs`, `tests/client.rs`, `tests/portable.rs`,
  `tests/portable_file.rs`, `tests/pipes.rs` and
  `tests/tokio_reactor.rs`, whose children include a copying filter and `cmd` on
  Windows. They run on io_uring and on the
  completion port alike, so that the API the engines share is held to
  one behaviour; what the port does its own way, a file's stream into a
  pool, is in `tests/iocp.rs`, which is the port's. The portable sockets
  and file are tested in `tests/portable_net.rs` and
  `tests/fs_portable.rs` on both engines, but for what io_uring alone
  has; processes, the console's control events and the foreign reactor
  in `tests/process_iocp.rs`, `tests/signal_iocp.rs` and
  `tests/foreign_reactor_iocp.rs`, whose children are programs every
  Windows has, `cmd`, `findstr` and `ping`, and, for the events, the
  test binary run again with a console of its own. `ruio-iocp`'s pool,
  and its records of what a vectored send has left to send and of the
  writes behind a stream, are plain Rust, whose unit tests, 19 of them,
  run on Linux too, with the workspace's. `ci/check.sh` runs
  `ruio-compat`'s tests a second time on io_uring with the completion
  port's adapter, and `ci/asan.sh` runs them so under
  AddressSanitizer. On Linux, `cargo xwin test --no-run` for
  `x86_64-pc-windows-msvc` and the same crates links those tests;
  `cargo-xwin` downloads Microsoft's C
  runtime and Windows SDK for that, under Microsoft's licence, which
  using it accepts. `examples/speed.rs` of `ruio` times an engine through
  the API both have: a sleep, round trips, streams, a file, and tasks
  yielding with a read in flight and with none. Both jobs run it and
  report its figures in an annotation of the run, which, unlike a run's
  logs, anyone can read; `ci/annotate.sh` prints one, and also what
  failed in a job's log, the tests and what each printed. Two runs land
  on machines whose speeds differ by half, so `ci/compare.sh` builds the
  example against earlier commits too, each in a target directory of its
  own, and runs them in turn on the one machine: against the commit a
  push replaced, and on Windows against the engine as it was before its
  timer and its shortcuts. The tests of those skip where a system gives
  the engine neither, and fail instead under
  `RUIO_REQUIRE_PORT_SHORTCUTS`, which the Windows job sets.

Adding an engine takes:

1. A crate of its own, depending on `ruio-engine` and on its system's
   API, whose engine implements `Engine`, `Build` and `Unpark`, and whose
   tests run `conformance::check`. The crate is empty off its systems,
   as `ruio-uring`, `ruio-iocp` and `ruio-kqueue` are: a cfg at its
   root, its dependencies in the matching target table, and the same cfg
   on each integration test. The root's cfg follows the summary of the
   crate's documentation and comes before the rest, as an empty build
   keeps the crate attributes above the cfg alone, and so none of the
   links to items it does not have.
2. Select the engine for its systems in `ruio-build`, which gives the
   code its cfg and `cfg(ruio_io)` with it, and in the Cargo manifests,
   and name it `Native` in `ruio-executor/src/engine.rs`.
   `Remote` holds its unparker. An engine that needs more can provide its
   own remote handle and public API, as `engine/uring.rs` does.
   An engine that a build asks for on a system with another, as epoll
   is on Linux, is a row ahead of that system's own in `ruio-build`,
   and the manifests' tables for the other engine leave its request out.
3. The I/O API on it: its part of `ruio`'s modules in a directory of its
   own under `src/`, as `src/iocp/` holds the completion port's, each
   module in the file its path names, so that `src/iocp/net/mod.rs` is
   the port's `net`; and its line beside the other engines' on each
   module's declaration in `lib.rs`, which is where a module's engine is
   chosen. What more than one engine compiles is in `src/shared/`, once,
   and each engine's module names it by `#[path]`. What such a file needs
   of the engine that compiles it, it takes by name from the module that
   includes it, as `shared/io/foreign.rs` takes `Native`, and
   `shared/io/portable_calls.rs` takes `Nonblocking`, its wait and the
   two methods that say where a wait goes; or, where the engines differ
   in more than names, from a `backend` module in the engine's own
   directory, which the file declares with a path for each engine, as
   the portable UDP socket and the portable `AsyncFd` do. So a new engine
   adds, to each file with a backend that it compiles, a path and the
   backend. A cfg of an engine's that is left in a shared file names the
   one engine that has what it gates, or lacks it.
4. Its system in `ci/engines.sh`, which has the targets CI cross-checks
   and the crate of the engine each system builds, for the scripts and
   the workflow to read.

The I/O API of `ruio` (`net`, `fs`, `io`, `process`, `signal`, `buf`)
names no operation of the driver's in the signatures every engine is to
offer. Each method's future has a name of its own in its module, after
the method: `net`'s `Accept`, `Read`, `Write`, `SendTo` and `RecvFrom`;
`fs`'s `Read`, `Write`, `SyncAll`, `SyncData`, `SetLen`, `Allocate`,
`SyncRange` and `Advise`, and the same for `fs::portable`'s file; and
`io`'s `Ready`, `FdRead` and `FdWrite` for an `AsyncFd`. Each is an alias
of the io_uring future it was, a `SocketOp`, `FileOp`, `PortableOp` or
`FdOp`, so the io_uring build compiles the same types and the same code.
Where a method's name would shadow a name in scope everywhere, the
future takes the name of the operation it shares: a connected datagram
socket's `send` and `recv` return `Write` and `Read`, the same send and
receive as a stream's `write` and `read`, since `Send` is the marker
trait; and a socket's `shutdown` returns `impl Future`, since `Shutdown`
is the standard library's argument to it, and a shutdown has no timeout
worth setting. `BufPool::new(count, size)` makes a thread-local pool;
on io_uring it registers with the current ring. `BufPool::with_driver`
names a ring explicitly.

`uring`, `driver` and the registered buffers in `buf` come with io_uring
alone; `buf`'s shared buffers are there on every engine, and its pool is
each engine's own. `net`, `fs`, `io`, `process` and `signal` come with
io_uring in full, and with the completion port in part. io_uring's
modules compile
with io_uring alone, and within them nothing more is gated: a gate on
one of their methods would only repeat theirs. An engine that brings I/O
offers the modules again, in a directory of its own that `lib.rs` names
by the engine, with the API of the first column below, and shares with
the others, in `src/shared/`, what more than one of them compiles. A
module has the same path in the crate on every engine. The tests that
use one engine's API are kept to its build, and those that name only
the first column run on every engine that has it. The second column is
io_uring's own, and stays out of the other engines' builds, so that code
using it fails to compile there rather than doing something else; the
third depends on the system, not the engine.

The first column is a roadmap for kqueue, not its current API. The macOS,
iOS and watchOS subset described above includes buffer pools, streams,
portable descriptor readiness, foreign socket and pipe waits, child
processes, Unix signals and sender-affine UDP port sharing. Local
datagrams are not portable sockets.

| Module | Every engine with I/O | io_uring's own | By the system |
|---|---|---|---|
| `buf` | `BufPool::new`, `BufLease`, `BufBundle`, each engine's own types with io_uring's API; and on every engine, I/O or none, `ruio-buf`'s `IoBuf`, `IoBufMut`, `IoBufs`, `Slice`, `BufResult`, `AlignedBuf` | `BufPool::with_driver`; registered buffers: `FixedBuffers`, `FixedBuf`, `FixedIoBuf` | |
| `net` | The TCP, UDP and Unix sockets: binding, connecting, `accept` and `incoming`, `read`, `write`, `read_exact`, `write_all`, `write_all_vectored`, `write_behind`, `flush`, `shutdown`, `recv_stream`, the datagrams' `send_to`, `recv_from` and `recv_from_stream`, the options and addresses, `TcpListener::bind_reuseport`, `UdpSocket::bind_reuseport`, and moving a stream to another core with a plain descriptor; the futures' `timeout`; `ToSocketAddrs` and `lookup_host`; `net::portable` | `fd()`; direct descriptors (`set_direct`, `is_direct`), and moving one to another core's ring; `send_zc`; `recv_stream_incremental` | Unix sockets on Unix |
| `fs` | `File` and `OpenOptions` as the standard library's; reads and writes at an offset and at the position, `read_exact_at`, `write_all_at`, `sync_all`, `sync_data`, `set_len`, `allocate`, `metadata`, `close` and `read_stream`; the path functions and `read_dir`; `fs::portable` | `fd()`; `read_fixed_at` and `write_fixed_at`; chains (`FileOp::link`); polled I/O (`OpenOptions::polled`); direct descriptors (`OpenOptions::direct_descriptor`); `read_stream_incremental` | `fallocate`, `sync_range`, `start_sync_range` and `advise` on Linux |
| `io` | `AsyncRead`, `AsyncWrite`, `copy` and the futures built on them; the foreign reactor | | `AsyncFd` and `io::portable::AsyncFd` on Unix; `splice` on Linux |
| `process`, `signal` | Spawning and waiting for children, their pipes; signals to tasks, `ctrl_c` among them | | `Child::pidfd`, `signal` and `signal_group`, and `Command::setsid`, `controlling_terminal`, `parent_death_signal` and `qos`, on Linux; `Command::process_group`, `uid`, `gid`, `arg0` and `pre_exec`, and Unix signal kinds, on Unix; `Command::creation_flags` and `raw_arg`, and the console's control events, on Windows |
| Futures | The names: `net::Read`, `fs::SyncAll` and the rest | Their types: `SocketOp`, `FileOp`, `FdOp`, `PortableOp` | |
| Crate root | | `uring`, `driver` | |

The buffers an operation takes are those of `ruio-buf`, a crate of no
dependencies that every engine shares: the traits, slices and aligned
buffers, with their impls for the standard library's buffers, so a
buffer made for one engine's I/O serves another's, and code generic over
`IoBuf` builds on every engine. `ruio::buf` re-exports the pool selected
for its engine. On io_uring this is a provided-buffer ring: the kernel
selects buffers as data arrives. On kqueue and IOCP it is the same
userspace free list with a FIFO of waiting readers, enabled by
`ruio-buf`'s `local-pool` feature. The choice is made at build time;
neither pool wraps the other or pays for dynamic dispatch.

Darwin has no public API for hard CPU pinning. `Core::cpu()` reports the
selected logical slot even when an affinity hint is ignored. Neither the
hint nor UDP port sharing binds a worker to a physical CPU or to a
performance or efficiency core.


## Networking

`ruio::net` has `TcpListener`, `TcpStream`, `UdpSocket`, `UnixListener`,
`UnixStream` and `UnixDatagram`, running on the ring of the thread's runtime.

- Reads and writes take owned buffers and hand them back with the result.
  `write_all` and `read_exact` ask for `MSG_WAITALL`, and send again what
  the kernel still leaves undone, which also surfaces why it stopped.
  `recv_stream` receives into a `BufPool` with one multishot request,
  yielding a bundle per receive, which `write_all_vectored` or
  `write_behind` writes back with one send; a listener's `incoming` accepts
  with one request, and `accept` takes one connection and reports the peer.
  TCP and UDP sockets send zero-copy with `send_zc`.
- A UDP socket's `recv_stream` leaves out where each datagram came from,
  which a connected socket, whose datagrams all come from its peer, need
  not know. `recv_from_stream` keeps the driver's multishot `recvmsg` armed
  instead, for a socket that is not connected, its room for addresses
  sized by the family that `getsockname` reports, and yields each datagram
  as a `Datagram`: the payload, the sender's `SocketAddr`, read once from
  the buffer as the item is made, whether the kernel cut the datagram
  short, and with `into_parts` the payload's lease and the address, which
  `send_to` sends back as they are. In `ruio-bench micro` a socket takes
  936k datagrams a second through it, 1.24× tokio's `recv_from` and 1.75×
  ruio's own, which makes a request a datagram; the kernel's work on each
  datagram is most of either runtime's (see
  [The runtime itself](#the-runtime-itself)).
- A stream's `write_behind` writes with a detached vectored send, and
  resolves once the send is on its way; the driver drops the buffers when the
  kernel is done. A task echoing what it receives is so polled once per
  message rather than twice. While the thread waits on one peer at a time,
  as a single connection's does, which the ring's last turn delivering one
  completion tells (`Driver::completions_last_turn`), a large write can
  send up to three leading 32 KiB segments, so the peer receives the first
  while the kernel copies the rest. Under load it sends as much as fits:
  each extra send costs a transmit and a wake of the peer (see
  [TCP echo](#tcp-echo)). Each link is bounded by both `IOV_MAX` and the
  kernel's byte limit. If the links do not fit in the submission queue
  together, the last completion continues from the first unsent fragment
  without waking the writing task.
  The stream's writes stay in order, one at a time: a write behind, every
  other write and `shutdown` first wait for the write behind in flight, all
  of its sends. Nobody waits for a write behind, so its failure
  comes out later: it fails every write after it, handing buffers back
  unsent, as the stream now has a gap, and `flush` waits for it and reports
  it; `try_flush` reports what is known without waiting, and without
  arranging to be woken, which is what an adapter's flush wants. The
  kernel reports a `MSG_WAITALL` send it stopped short as the bytes
  sent, so one cut short counts as timed out if it had a timeout and as a
  broken pipe otherwise. The failure is kept as an errno, so the writes it
  fails report it as the kernel would have.
- Every operation borrows its socket, so the descriptor stays open until the
  kernel has the operation: dropping the socket first does not compile.
  A socket keeps the ring its first operation ran on, the thread's for a
  plain descriptor and its own for a direct one, so the operations after
  it are spared the search for the thread's runtime; it is taken then
  rather than as the socket is made, which `from_std` may do outside one.
  An operation that outlives its future, as a write behind or a cancelled
  receive does, still sits in the submission queue until the end of the
  loop pass, so a plain descriptor closes as a direct one does: with an
  `IORING_OP_CLOSE` queued on the ring of the thread's runtime
  (`Driver::close_in_order`), which the kernel takes after everything
  queued before it, and at once only outside a runtime. Closed with
  `close(2)` as it is dropped, a socket would lose what it wrote behind
  just before, the send failing with `EBADF`, or reaching whichever file
  took the number. Listeners and files close so too. For a write behind
  still in flight, even queuing the close after the sends is too early:
  a later link looks up the file only when it issues. The write gate then
  keeps the dropped stream's descriptor until its last send completes.
- `SocketOp::timeout` sets an operation's linked timeout. `WriteAll` and
  `ReadExact` take one for the whole transfer, each request getting the time
  left. A send cut short part of the way reports the bytes it sent rather
  than `ECANCELED`; the next request, with no time left, is what fails with
  `TimedOut`, and the buffer still comes back.
- Listeners bind with a backlog of 1024 instead of the 128 of the standard
  library's and of tokio's, which a burst of clients overflows. On request
  (`set_direct`) they accept direct descriptors, whose options and
  addresses cost a little more to reach, as the next item says. When the
  file table is full the kernel closes the connection it could not install
  and fails the accept with `ENFILE`; `Incoming` yields that and carries on
  with plain descriptors.
- A stream's options, `TCP_NODELAY`, `IP_TTL`, `SO_LINGER` and `SO_ERROR`,
  and its addresses are reached by the cheapest path there is for its
  descriptor, behind one async method each. A plain descriptor's options
  are system calls, at once, as the standard library's are: a bare
  `setsockopt(2)` is a third of a request through the ring awaited alone,
  and still ahead of one submitted beside other requests, so nothing is
  gained by routing it there. A direct descriptor has no file descriptor
  for the call, so its options go through the ring: set at any level with
  `SetSockOpt`, a `URING_CMD` the kernel completes as it is submitted, and
  read through the ring for an option of `SOL_SOCKET`, which is all the
  kernel reads there. An option of another level, such as `IP_TTL`, uses a
  descriptor installed for the call with `InstallFd` and closed after it.
  An uncached address uses `SOCKET_URING_OP_GETSOCKNAME` (6.19) directly
  on the slot. Only an unsupported command falls back to installing an fd;
  `peer_addr` still answers from the address `connect` or `accept` learnt
  where it can. `into_plain` gives a direct
  stream asked often, or handed to a library, a plain descriptor for good,
  the file installed and the slot freed, once the writes behind the stream
  have finished: a chain of them is issued one send after another on the
  slot, each finding its file as it is issued, and a send not yet issued
  would find the slot gone. The driver's `UnreadBytes` and `UnsentBytes`
  are the two `ioctl`s of the same family. In `ruio-bench micro` an option
  on a plain stream runs at 5.85M a second against tokio's 5.96M, two
  system calls alike, and one on a direct descriptor at 2.53M, a round
  trip of the ring; set beside a write, so that one submission carries
  both, the direct option costs 0.29 µs over the write and read alone,
  where awaited by itself it costs 0.48 and tokio's system call 0.21 (see
  [The runtime itself](#the-runtime-itself)).
- `TcpStream::connect` and `net::lookup_host` take `net::ToSocketAddrs`,
  a sealed trait over everything the standard library's is implemented
  for. A literal costs nothing: an address resolves to itself through a
  `Ready` future and an `Option`'s iterator, a slice through its own
  iterator, and a string parses first and is ready with the one address if
  it parses, with no allocation, no pool and no runtime. Only a string that
  does not parse is a host name, and that goes to the blocking pool, where
  `getaddrinfo(3)` runs on a thread of its own and the task's thread runs
  its other tasks meanwhile; the lookup costs the string's copy, the job's
  allocation and the addresses it comes back with. On macOS, iOS and
  watchOS a host name goes to the system's resolver instead, as Apple's
  TN3151 recommends with BSD sockets: `DNSServiceGetAddrInfo` asks
  mDNSResponder for both
  families, the runtime's kqueue waits for the query's socket through a
  portable one-shot wait, so that the future stays `Send`, and
  `DNSServiceProcessResult` takes the replies on the polling thread. With
  `kDNSServiceFlagsReturnIntermediates` each family is answered, with
  records or with `NoSuchRecord`, so the lookup is complete once both have
  been and no reply is queued. A connect takes the addresses as they come,
  but for IPv4's found while IPv6 is still unanswered, which wait for it
  up to 50 ms, RFC 8305's resolution delay; `lookup_host` takes them all,
  IPv6's first, each family's in the resolver's order. Dropping the future
  ends the query. Hosts such as `127.1` and `fe80::1%lo0`, which
  mDNSResponder answers as names with no records, resolve at once through
  `getaddrinfo` with `AI_NUMERICHOST`, which never touches the network,
  and a thread with no runtime falls back to the pool. On an M2 Pro a
  `localhost` lookup takes
  0.09 ms and no thread, against 0.14 ms on the pool's warm thread and
  1.5 ms when the lookup starts it; starting a query is a round trip to the
  daemon on the polling thread, 0.06 ms for `localhost` and 0.38 ms for a
  cached remote name. The binds and
  `UdpSocket::connect` keep the standard library's trait and resolve on
  the thread, as a program binds its listeners as it starts, and
  `lookup_host` is there for a bind that must not block. A Unix datagram
  sent to a path that makes no address goes to the kernel as the unnamed
  address, which fails with `EINVAL`, so the buffer comes back with the
  error.
- `TcpStream::connect`, the local stream's and the portable one's, races
  the addresses a host resolves to as Happy Eyeballs does (RFC 8305), on
  every engine, with one driver: the families take turns, the first
  address's first, as the lookup finds them, the first attempt starting on
  the first address found and those found later joining the turns, so
  that on macOS, iOS and watchOS a connect does not wait for the slower
  family's answer; the next address is tried beside the others once the
  latest attempt has gone unanswered for 250 ms, or at once when every
  attempt has failed; the first to connect wins, and
  dropping the others closes their sockets. Tried in turn, an address that
  never answered, as an IPv6 address does where its route is broken, held
  a connect up for the kernel's timeout, over a minute of the radio
  sending the request again; now it holds it up 250 ms. A single address
  takes no timer. A thread outside a runtime has no timer for the delay,
  so a portable connect polled there starts an attempt only once those
  before it have failed.
- On Linux, `TcpListener::bind_reuseport` and `UdpSocket::bind_reuseport` set
  `SO_REUSEPORT` before binding, so that a socket on each core can bind one
  address, and the kernel spreads the connections, or the datagrams, among
  them by a hash of their addresses and ports. The standard library sets no
  option before it binds, so these make the socket themselves. On the
  completion port, `TcpListener::bind_reuseport`'s listeners share one
  socket of the process's instead, whose connections each core takes as
  it is free to; UDP uses Winsock's per-processor sockets. On kqueue, TCP
  shares an accept queue and UDP routes unicast within the process (see
  [Engines](#engines)).
- `TcpStream::send_to(core)` moves a stream to another core, once a write
  behind in flight has finished, so that what that core writes comes after
  it. On kqueue the original nonblocking fd moves without duplication.
  On io_uring a plain descriptor moves as it is and a direct descriptor
  moves with `MSG_RING`. The resulting `SentTcpStream` is `Send`; a task
  on the destination core turns it back into a local stream with `receive`.
- `io::AsyncRead` and `io::AsyncWrite` are the owned-buffer traits the
  sockets and the files share: `read` and `write` take a buffer by value
  and hand it back with the result, and each gives the type's own future,
  named by a generic associated type, so that code generic over a reader or
  a writer compiles to the operations the type's methods make, with no
  boxing and no dynamic dispatch; a reference, an `Rc` or a `Box` of one is
  one too. `read_exact`, `read_to_end` and `write_all` come with the traits
  as futures that run the type's own future again until the buffer is done
  with, each polled where it lies and dropped there, so a future that is
  not `Unpin`, as a user's boxed one, is as good as one that is; a method
  call on a stream still reaches the stream's own `read_exact` and
  `write_all`, with their linked timeouts and `MSG_WAITALL`. `io::copy`
  moves everything a reader has to a writer with two buffers of 64 KiB and
  a read and a write in flight at once, so the reader fills one buffer
  while the writer takes the other.
- `io::splice` moves everything one descriptor has to another through a
  pipe, with `IORING_OP_SPLICE`, by moving the pages that hold the data
  rather than copying them, so nothing crosses into user space; the sealed
  `Spliceable` names what can be spliced, the stream sockets and files,
  with offsets and a limit for a file, as `sendfile` would send a range.
  The pipe is the thread's, kept from one splice for the next and grown to
  a megabyte; a splice in and a splice out are in flight at once, with the
  bytes in the pipe counted so that neither asks for more than the pipe
  has or has room for. The kernel runs a splice in an io-wq worker. Each
  leg on a socket, pipe, device or unknown descriptor is linked behind a
  readiness poll (`IORING_OP_POLL_ADD`), which the ring waits on itself:
  a proxy with many idle connections holds no worker. A leg on a confirmed
  regular file needs no poll. A `File` checks the type on its opened
  descriptor on first use by splice, then caches the result. A direct
  descriptor installs a temporary plain descriptor for that check only.
  A pipe whose slots are full, as it is when the data comes in small
  pieces, refuses more with `SPLICE_F_NONBLOCK` rather than hold the
  worker. The splice operation owns a reference to the pipe,
  so a `Splice` dropped with a splice still queued leaves the pipe open
  until the kernel is done with it, and no worker can splice into a
  descriptor closed and reused meanwhile. In `ruio-bench micro` a relay
  moves 64 KiB chunks from one connection to another at 84k a second with
  `splice`, 5.5 GB/s, against 60k with `copy` and 43k with tokio's, and
  sends a cached megabyte file into a connection 13k times a second, 13.6
  GB/s, against tokio's 1k (see [The runtime itself](#the-runtime-itself)).
- `io::AsyncFd` wraps a descriptor of any other kind, a timerfd, an inotify
  instance, a device, a socket another library owns and drives with calls
  of its own, so that a task can wait for it on the ring. `readable`,
  `writable` and `ready(events)` each wait once with one poll request
  (`IORING_OP_POLL_ADD`), after which the owner makes its own call, which
  a wait is to be repeated for if it would block, as with `poll(2)`;
  `readiness(events)` reports the descriptor's readiness again and again
  on one multishot poll kept armed (`IORING_POLL_ADD_MULTI`, the driver's
  `PollMulti` behind `PollStream`), so a task that waits for ever submits
  nothing for a wait; and `AsyncRead` and `AsyncWrite` read and write the
  descriptor through the ring's own read and write, which wait for it
  themselves. An operation borrows the wrapper, so the descriptor stays
  open until the kernel has it. In `ruio-bench micro` a write to an
  eventfd, a wait for it and a read run 1.59M times a second, 1.3× tokio's
  `AsyncFd`, and 1.68M on the multishot poll; each is three system calls on
  either runtime, so both are near the floor, and the ring's completion
  path is what ruio gains by (see [The runtime itself](#the-runtime-itself)).
- `io::portable::AsyncFd` is the `Send` counterpart, shaped as tokio's
  `AsyncFd`, so code written for it moves over: `readable`, `writable`
  and `ready` give a guard whose `try_io` runs the owner's call and clears
  the readiness if it would block, `poll_read_ready` and `poll_write_ready`
  keep their waits in the wrapper, and `get_ref` reaches the owner. A
  readiness cache answers a wait with no system call while it holds the
  events. On a local ring a fresh wait can check the level with `poll(2)`
  and a zero timeout, returning without a submission if already ready.
  After a miss, the next few waits in that direction skip the check.
  A wait that needs the ring queues one portable `POLL_ADD`; off-runtime
  it goes to the foreign ring. Both checks are level-triggered, so
  clearing never loses readiness that is still there.
- `signal` delivers signals to tasks: `signal(kind)` gives a `Signal` whose
  `recv` completes each time the signal arrives, and `ctrl_c` waits for
  `SIGINT`. A process-wide handler is installed for each kind once, the
  first time a task asks, and the handler it replaces is called after it,
  so a library's coexists with it. The handler sets the kind's bit in one
  atomic word and writes to an eventfd the process has for its signals,
  whose count cannot fill as a pipe can, so the write never blocks and
  never drops; both are safe in a handler. Each runtime with a listener
  keeps one read of the eventfd on its ring, a dispatcher task keyed to the
  driver's identity, which costs nothing until a signal comes; the kernel
  gives the count to one runtime's read, which swaps the word for zero, so
  each arrival is handed on once, and gives each kind in it to the kind's
  `watch` channel, whose receivers everywhere are the listeners. The read
  does this as it completes, wherever that is: in the dispatcher's task,
  or in the driver, which completes the read for the task it drops when
  the runtime ends after the read took a count and before the task ran
  again, so a runtime that ends as a signal arrives cannot keep it from
  the listeners of the others. A signal costs its handler an atomic
  operation and a system call, the ring one completion, and each listener
  one wake, wherever it runs; arrivals of one kind coalesce into one
  receive, as the channel's change does. A `signalfd` would have needed
  the signal blocked in every thread of the process, which threads other
  libraries make would not have. In `ruio-bench micro` a signal raised and
  received runs 420k times a second, 1.3× tokio's, the raise's own calls
  being most of either.
  A listener made where no runtime runs has no dispatcher to count on,
  and hands the signals on itself while it is received: it takes the
  eventfd's count with a nonblocking read, and waits for the eventfd with
  a portable poll on the foreign ring; where no ring could wait, `signal`
  refuses with `Unsupported` before it installs anything. Listeners are
  `Send` and `Sync`, and one made under a runtime is woken by its
  dispatcher wherever it is polled.

`ruio::net::portable` has `TcpStream`, `TcpListener`, `UnixStream` and
`UnixListener` that are `Send` and `Sync`, for code whose futures must be:
`async_trait`'s, hyper-util's client and its pool, a task spawned onto
another core.

- A portable socket is a plain descriptor made nonblocking. Its reads and
  writes are system calls made at once, on whichever thread polls them,
  which take what has arrived, or give what there is room for, with no turn
  of a ring's loop; only one that finds nothing to read, or no room, waits,
  with `PortableFd::poll_ready` on the ring of the thread that polls it,
  and is made again once the socket is ready. A wait still in flight is
  asked before the system call, which then costs nothing while the poll
  says the socket is not ready. Through the ring instead, each read and
  write would take a turn of the loop, and a read that finds nothing would
  fail in the kernel first, which then arms a poll of its own and tries
  again, as the pipes of [Processes](#processes) showed.
- A short write predicts a full socket, so the next write waits for room
  first. On Linux a short read alone does not predict an empty socket:
  the next chunk may already have arrived. Only a read that actually
  finds `WouldBlock` enables wait-first predictions, for up to seven
  transfers. A stream of delayed chunks avoids most empty reads; once
  chunks are arriving between reads it returns to taking them directly.
  No hint bypasses an in-flight ring poll.
- Every read and write that moves data spends a step of the task's budget
  (see [Executor](#executor)), so a socket a peer keeps full yields as a
  channel does.
- The streams read into and write from owned buffers with `read`,
  `read_exact`, `write`, `write_all` and `write_all_vectored`, whose
  futures hold no type of a trait's, so that a future that must be `Send`
  can hold a write of a `&'static str`; and into and from the caller's own
  with `poll_read`, `poll_write` and `poll_write_vectored`, which keep
  their waits in the stream from one poll to the next, with no copy either
  way. `try_read`, `try_write`, `readable` and `writable` are as tokio's.
  Writes go with `send(2)` and `sendmsg(2)` with `MSG_NOSIGNAL`, so a
  write to a peer that has gone fails with `EPIPE`.
- An in-progress `connect(2)` checks writability once with `poll(2)` and
  a zero timeout. If the connection has already finished, it needs no wait
  target; otherwise it arms the usual wait. Both paths check `SO_ERROR`
  after readiness. Accepting is an `accept4(2)` made at once, waiting
  while there is no connection to take. Options, addresses and `shutdown`
  are plain system calls, with no ring to go through and nothing to await.
  A socket closes after the polls queued for it, on the ring of the last.
- What they lack is what makes the thread's sockets the fastest on one
  core: direct descriptors, multishot receives into pools of buffers, and
  writes behind, which belong to one ring.

On the development host, 64 bytes go over TCP to an echo thread on another
core and back 44k times a second through a portable stream, as through the
thread's stream and tokio's, the echo thread's wakes being most of each
round trip; hyper-util's client makes 37k requests a second through them
one at a time, and 106k from 16 tasks at once through one client, against
tokio's 36k and 108k (see [The runtime itself](#the-runtime-itself)).

A thread of another executor's reads and writes a portable socket, or a
child's pipe, the same way. Its waits go to the foreign ring (see
[Portable operations](#portable-operations)), each a request to the
ring's core and a wake back, and from tokio's current-thread runtime the
round trip runs 42k times a second so, against tokio's own stream's 50k.
With `ruio_compat::TokioReactor` set as the foreign reactor they go to
tokio's reactor instead, as a tokio socket's do, and the round trip runs
50k times a second, as tokio's own; 64 bytes through a `cat`'s pipes and
back run 386k times a second, against 395k through tokio's pipes, as
they did through the foreign ring, whose waits that row seldom needs.
What it costs a thread of tokio's is in [The runtime
itself](#the-runtime-itself).

## Files

`ruio::fs` has `File`, `OpenOptions`, `Metadata` and `Advice`, and the
functions `metadata`, `symlink_metadata`, `try_exists`, `read`,
`read_to_string`, `write`, `create_dir`, `create_dir_all`, `remove_file`,
`remove_dir`, `rename`, `symlink`, `hard_link` and `read_dir`, running on
the ring of the thread's runtime, and `read_link`, `canonicalize`,
`set_permissions`, `copy` and `remove_dir_all`, running on the blocking
pool, which io_uring has no operation for.

The functions that take a path, `read_dir` among them, run their
operations as portable ones (see [Portable operations](#portable-operations)),
so their futures are `Send`: `read` and `write` open the file as a
`PortableFd`, read or write it through it to the end, and close it, `write`
with a close of its own whose result it reports. On the thread that polls
them they cost what the ring's own operations do: a 4 KiB file is read
whole 2.70 times as often as through tokio's `fs::read`, a cached 1 MiB
file 1.51 times, its status 2.40 times as often, and 4 KiB written to a
file emptied each time 1.13 times, the open that creates and truncates
going to an io-wq worker (see [The runtime itself](#the-runtime-itself)).
A `File` stays with its ring; a `ReadDir` and its entries are `Send` and
`Sync`, on a `PortableFd`.

`read` sizes its buffer from the file, so that one read fills it and the
kernel's readahead sees the whole file, as under the standard library's
`fs::read`. It asks the kernel the size with `FIONREAD`, which the kernel
answers for a regular file from the size in the inode, less the position,
with no call into the file system: so it never waits on a file server, as
`lseek(2)` to the end can on NFS or FUSE, and costs 128 ns on the
development host, whose every system call is audited, against 206 ns for
`statx(2)`, which copies the whole status out. The read of the whole file
and one of 32 bytes past it, which finds the end there, go to the kernel
in one submission, so a cached file is read in one turn of the ring, where
it took two at least. Should that second read find more, the file having
grown or being too long for `FIONREAD`'s `int`, a `statx` of the cached
status (`AT_STATX_DONT_SYNC`) gives its length now and the buffer grows
once to it; a read that stops short, or a size of 0, as a procfs file's,
reads on until a read finds nothing, the buffer doubling from 8 KiB. The
buffer used to start at 8 KiB and double for every file, so readahead saw
small reads first and grew its window from them: a cold read of a tree
made 1.63 times the device reads std's made, and now makes as many (see
[Cold reads of a tree](#cold-reads-of-a-tree)). Read whole in a loop, a
cached file of 100 bytes takes 2.19 µs where it took 2.37, of 4 KiB 2.26
µs where it took 2.35, of 16 KiB 2.51 µs where it took 3.03, of 64 KiB
3.67 µs where it took 5.12, and of 1 MiB 40.2 µs where it took 43.1.

`fs::portable::File` is a file that is `Send` and `Sync`, on a
`PortableFd`: each of its operations, `read_at` and `write_at` and their
exact forms, `read` and `write` at the position, `sync_all`, `sync_data`,
`set_len`, `allocate`, `metadata` and `close`, is a portable operation on
the ring of the thread that polls it, as the path functions' are, and it
closes in order after the operations its ring queued. A regular file is
always ready, so unlike a socket it has nothing to gain from nonblocking
reads: they go through the ring, as the thread's `File`'s do.
`OpenOptions::open_portable` opens one, and refuses a direct descriptor and
a polled file, which a plain descriptor of no one ring cannot be.

The portable file also reads, writes and seeks through poll methods, as
tokio's file does, for the poll-based traits: `poll_read`, `poll_write`,
`poll_flush`, `start_seek` and `poll_seek`. They keep a buffer of the
file's own and one operation in flight at the file's position, kept beside
the descriptor with `PortableFd::poll_op`: a read of what the caller's
buffer has room for, up to 2 MiB, whose bytes it takes and whose rest waits
for the next read; a write of the caller's bytes copied there, which goes
behind, done as far as the caller can tell once it is on its way, written
whole with as many writes as it takes, and reporting a failure at the next
call. A flush waits for it, `close` waits and reports, and dropping the
file lets it finish before the descriptor closes. A seek is one `lseek(2)`
made once nothing is in flight, from where the reader is, and a write after
a read that took more than the caller has goes there too.

- Reads and writes take owned buffers and hand them back with the result, at
  an offset, so any number can run at once. `read_exact_at` and
  `write_all_at` take as many as a buffer needs; `read_fixed_at` and
  `write_fixed_at` read and write registered buffers. `read` and `write` use
  the file's position, which nothing orders when they overlap.
  `read_stream` reads what arrives on a pipe, a FIFO or a character device
  into a pool, with one multishot read that stays armed. `FileOp::link`
  links file operations into a `FileChain`, which borrows every file as
  the operations do: a write and the flush behind it reach the kernel in
  one submission, and the flush runs only if the write succeeded. Socket
  operations are not linked in `ruio::net`, since a write waits for the
  writes behind its stream before it is submitted, which a chain would
  have to wait for as a whole; `ruio::uring` links the driver's own.
- Every operation borrows its file, so the file cannot close before the
  kernel has the operation. `close` closes it with a result, which dropping
  it cannot report.
- `OpenOptions` mean what the standard library's do, and take custom flags,
  such as `O_DIRECT`, and `direct_descriptor`, which opens the file into the
  ring's table: its operations skip the file lookup. Statx takes plain
  descriptors only, so `metadata` on a direct file installs a plain
  descriptor for the call with `InstallFd` and closes it after, as the
  sockets do for what only a file descriptor can do; `into_plain` makes a
  direct file a plain one for good, and `into_std` the standard library's,
  the slot freed either way. `as_std` alone stays `Unsupported` for a direct
  file, as it cannot lend a descriptor the file does not keep. Opening goes
  through `openat2`, which refuses a mode unless the open creates the file;
  the driver passes one only then, as `openat` ignores it otherwise.
- Direct I/O needs memory, offsets and lengths aligned as
  `Metadata::dio_alignment` says (`STATX_DIOALIGN`): an `AlignedBuf`, or a
  registered buffer whose size is a multiple of the page size. The kernel
  refuses anything else with `EINVAL`.
- `OpenOptions::polled` opens a file for polled I/O: its reads and writes,
  plain, exact and fixed, go on the driver's polled ring (see
  [Kernel features](#kernel-features)), which the open creates if the
  thread has none yet, so a kernel without `IOPOLL` fails the open with
  `Unsupported`. The file must be opened `O_DIRECT`, and is a plain
  descriptor, which the open also installs into the polled ring's own file
  table (`Driver::install_polled`), so that its reads and writes name a
  slot there and skip the kernel's lookup of the file, as a direct
  descriptor's do; asking for a direct descriptor of the main ring as well
  fails with `InvalidInput`, as does leaving out `O_DIRECT`. Its reads and
  writes take no timeout and join no chain, both `EOPNOTSUPP`; everything
  else on the file, syncing, its status and closing, runs on the main ring
  through the plain descriptor as for any file.
- The kernel always runs statx, fsync, fallocate, ftruncate,
  sync_file_range and the operations on names, links included, in an io-wq
  worker, and an open whose lookup is not cached; so buffered reads and
  writes that miss the page cache. A direct read goes to the device from the
  ring. Of fadvise, `WillNeed`, `DontNeed` and `NoReuse` act on the range's
  pages in a worker, where `Normal`, `Sequential` and `Random` set a mode on
  the file and complete on the ring.
- `File::allocate` and `File::fallocate` expose the driver's `Fallocate`,
  the second with the `FALLOC_FL` modes for punching holes and zeroing
  ranges; `File::sync_range` writes back a range's dirty pages and waits,
  and `File::start_sync_range` starts the write-back and returns, for
  pacing a bulk write so that the page cache does not fill with dirty pages
  for the kernel to write back whenever it chooses; `File::advise` gives
  `posix_fadvise` advice. All are `FileOp`s, so a range's sync can be
  linked behind the write it covers. The kernel takes `sync_file_range`'s
  length in 32 bits, and the method does too, rather than widen the field
  and truncate.
- `read_link`, `canonicalize`, `set_permissions`, `copy` and
  `remove_dir_all` are the standard library's call in a job of the blocking
  pool each, as io_uring has no operation for any of them, so that they
  hold a thread of the pool and not the runtime's. A tree could be removed
  through the ring an entry at a time, with statx and unlink, but each of
  those runs in an io-wq worker, and handing an entry to one costs more
  than the system call it stands for; one pool thread walking the tree with
  system calls is the cheaper way, and the standard library's walk is the
  careful one, which a symbolic link swapped in under it cannot lead out of
  the tree. `copy` is `copy_file_range`, which lets the file system share
  or move blocks. `File::set_permissions` gives its job a descriptor of its
  own, a duplicate of a plain one or an installed one for a direct one, so
  that a future dropped mid-way cannot leave `fchmod` aimed at a number the
  file closed and another reused.
- io_uring has no operation that reads a directory, so `read_dir` opens
  one with a portable operation, whose open takes the cached path without a worker
  thread, and `ReadDir` reads its entries with `getdents64(2)`, 32 KiB at
  a time, on the blocking pool, and ahead: it keeps two buffers, and while
  a task takes the entries of one batch the pool reads the next into the
  other, so a task that takes the entries as fast as they come waits for
  the pool once, for the first batch, which `read_dir` starts as it opens.
  One read is in flight at a time, so the entries come in the directory's
  order, and the read that finds the end costs a job that returns at once,
  as a short batch does not say the directory has ended on every file
  system. A batch is one job and no allocation, where tokio's reader
  spawns a job for every 32 entries and allocates each. Before each batch
  after the first, the reader yields once, so that a large directory does
  not hold up the other tasks, which the budget alone would not see to, a
  batch being some eight hundred entries of work between polls. A reader
  dropped with a read in flight leaves it to finish on its own, the
  directory staying open for it. Entries share the directory's descriptor, and
  their status comes from statx relative to it, so it is the status of
  the entry in the directory read, wherever the directory has moved; the
  type comes from the directory, or from statx where the file system
  gives none.
- Files implement `io::AsyncRead` and `io::AsyncWrite` at their position,
  and are spliced from and to with `io::splice`, from an offset and for a
  length; see [Networking](#networking).

## Processes

`ruio::process` has `Command`, `Stdio`, `Child`, and the pipes
`ChildStdin`, `ChildStdout` and `ChildStderr`; a `Child` and every future
in it are `Send`.

- `Command` wraps the standard library's, with its settings and defaults,
  and spawns as it does: with `posix_spawn(3)`, a clone that shares the
  parent's memory until the child execs, unless `pre_exec`, a user, a group
  or a `PATH` of the child's own for a bare program name forces a fork,
  which costs the more the more memory the parent maps. `process_group`
  keeps the fast way. The child's pidfd is opened at once; unreaped, the
  child cannot have given its number to another process.
- A stream is given as a `Stdio` of ruio's. Whatever converts to the
  standard library's converts to it and is the standard library's still,
  which keeps what it holds to itself; one made by ruio's own `piped`,
  `null`, `inherit` or `fd` says what it is. A command takes either, and
  hands the standard library its own.
- A child that leads a session (`setsid`), takes the terminal on its input
  as the session's (`controlling_terminal`), is sent a signal as its
  parent dies (`parent_death_signal`) or runs in a class of its own
  (`qos`) is one the standard library could only fork, through
  `pre_exec`. On Linux ruio spawns it itself, with the clone `posix_spawn`
  makes, `CLONE_VM | CLONE_VFORK | CLONE_PIDFD`: the child shares the
  parent's memory and holds the spawning thread until it has execed, and
  the clone returns its pidfd. The child does what the command says with
  system calls alone, from a plan the parent laid out, strings and
  descriptors made: its streams, directory and group, the session and its
  terminal, the signal to die by and its class, then the exec of each
  path `execvp(3)` would try. An error is left in the plan, and the child
  reaped before the spawn returns it.
- The signal a child dies by is `PR_SET_PDEATHSIG`'s, which the kernel
  sends as the thread that spawned the child exits, with its process or
  before it. A parent that died before the kernel was asked would send
  nothing, so the child looks for it once it has asked, and does not exec
  without it. Its class is the one `Qos::enter_for_exec` puts a process
  in (see [Executor](#executor)), which what it starts runs in
  too.
- That child must not run a handler of the parent's, in the parent's
  memory, so the parent blocks every signal around the clone. The child
  asks how each signal is handled and ignores what the parent handles
  until it has the thread's own blocked signals back, which drops a signal
  sent meanwhile, as a forked child's copy of the handler would have taken
  it; then it gives each its default action, and `SIGPIPE` its own, as the
  standard library does. glibc's `posix_spawn` has the kernel reset the
  handlers in the clone, with `CLONE_CLEAR_SIGHAND`, and asks nothing: a
  handled signal sent to the group as a child is spawned kills that child.
- ruio spawns what `Command` has seen. The standard command says its
  program, arguments, directory and changes to the environment; `Command`
  notes the rest as it is set, and keeps a duplicate of a stream's
  descriptor. A command given a stream that is the standard library's,
  a `pre_exec` hook, a user or a group, or anything through `as_std_mut`,
  is refused with `InvalidInput` rather than forked after all. Every other
  command spawns through the standard library as before, which is the
  quicker for a child with nothing else to do.
- With 400 MiB mapped, on a Xeon 8488C, a session leader spawns in
  0.18 ms, where the fork for a `pre_exec` hook takes 7.5 ms; with nothing
  mapped, 0.18 ms and 0.31 ms. A child that leads no session spawns in
  0.08 ms through the standard library, and in 0.11 ms by ruio's clone,
  as one that is only to die with its parent does.
- `wait` closes the child's input, as the standard library does, then
  calls `try_wait` to reap with a nonblocking `waitid(2)` and cache the
  status. If the child is still running, `wait` uses a portable
  `IORING_OP_POLL_ADD` on the pidfd and retries the reap when notified.
  An already waitable child needs no ring, no thread blocks, and nothing
  handles `SIGCHLD`. The poll only notifies: dropping the wait before it
  handles the notification leaves the status for the next wait.
- Signals go through the pidfd, so they reach the child and no process that
  took its number. `signal_group` reaches the group the child leads, as one
  spawned with `process_group(0)` does, through the pidfd's `struct pid`:
  after the child has been reaped too, and no group at all, the parent's
  least of all, if the child leads none. `kill_on_drop` kills the group,
  then the child, as the `Child` is dropped, so a command's background jobs
  go with it, even once the command has exited.
- A child dropped before it exited is reaped as it exits by a thread of its
  own, started as the first is dropped, which polls the pidfds of such
  children: a thread rather than the ring of the runtime that dropped the
  child, so that the child outlives runtimes and their shutdowns.
- The parent's ends of the pipes are nonblocking, which touches no file of
  the child's, and are read and written with system calls made at once; a
  read that finds the pipe empty, or a write that finds it full, waits with
  a portable `POLL_ADD` and is made again. Through the ring, every read and
  write took a turn of the loop, and a read of an empty pipe failed in the
  kernel first, which allocated its retry's state, armed a poll and read
  again: with a `cat` answering 64 bytes at a time, profiled, the runtime's
  thread spent two fifths more CPU on each round trip than tokio's, and
  made 0.85 of its round trips. Made at once, the reads and writes make as
  many as tokio's. Each transfer that moves data spends a step of the
  task's budget, so that a child on another CPU that keeps a pipe full
  cannot hold up the loop, and one after a short one waits for the pipe
  first: the pipes are the portable sockets' kind of descriptor (see
  [Networking](#networking)).
- The pipes read and write the caller's buffers too, with `poll_read`,
  `poll_write` and `poll_write_vectored`, which keep their waits in the
  pipe from one poll to the next as the portable streams do, and
  `try_read`, `try_write`, `readable` and `writable`; `PortableCompat`
  gives them the poll-based traits (see [Compatibility](#compatibility)).
- `output` and `wait_with_output` read the output and the error at once, so
  a child that fills one pipe while the other is read cannot stall.
  `status` and `output` spawn as they are called, and return futures that
  borrow nothing.

Spawning `/bin/true` and waiting for it, and spawning `/bin/echo` and
collecting its output, run 1k a second on either runtime, the process's
creation and exit being nearly all of either, and 64 bytes go through a
`cat`'s pipes and back 273k times a second on either (see [The runtime
itself](#the-runtime-itself)).

## Compatibility

Most of the ecosystem takes its I/O through poll-based traits, tokio's
`AsyncRead` and `AsyncWrite` or those of futures-io, which lend the
caller's buffer for one call; the kernel cannot use it once the call
returns. `ruio_compat::Compat` adapts a `TcpStream` or a `UnixStream`, a
`File` at its position, or any descriptor in an `io::AsyncFd` to both
families, and `AsyncBufRead` besides, with buffers of its own; the sealed
`Adaptable` names the four, and each type's read and write operations, a
socket's receive and send and a file's read and write, which take the
descriptor rather than borrow the value, so the adapter is generic over
them and holds nothing pinned and boxes nothing. tokio's traits need none
of tokio's runtime.

- A read receives into the adapter's buffer, 16 KiB unless made
  `with_capacity`, and copies out what the caller's takes; the rest waits
  for the next read. The receive stays in flight between polls, so nothing
  that arrives while the caller does something else is lost; dropping the
  adapter cancels it. Made `with_pool`, an adapter receives into a pool
  instead, with one multishot receive kept armed from the first read, so
  that a read costs the ring no request, and a buffer goes back to the pool
  as soon as it has been read out. A connection then holds buffers only
  while data waits, but as many as that data fills: a pool shared by
  connections suits readers that read what arrives promptly, as hyper does.
- A write copies up to 256 KiB of the caller's bytes and sends them with an
  operation of the adapter's own: done, as far as the caller can tell, once
  the send is on its way. The send is submitted with a waker that wakes
  nothing, so its completion costs the task no wake-up, and its result waits
  in its slot of the driver's table until the next write, flush or close
  takes it; a write that finds the send before it still in flight leaves the
  task's own waker with it. The next write waits for it, and a failure fails
  the writes, flushes and closes after it, as for the stream's own writes
  behind. For writes up to 16 KiB each connection keeps a spare of its own.
  Larger buffers can return to a cache shared by the thread's writers:
  at most four spares and 256 KiB of capacity in total, not per connection.
  A dropped adapter leaves its send to finish; its buffer cannot be reused
  until the driver releases it.
- A flush has nothing to wait for, since the adapter holds nothing back: it
  reports a failure if one is known, as a socket's flush would. hyper
  flushes every response, and a flush that waited for the kernel would
  cost each another wake of its task (see [HTTP/1.1](#http11)). Closing
  (tokio's `shutdown`) waits for the send in flight, then shuts a
  connection's writing half down; a file or a descriptor has no half to
  shut, so its close is the wait alone, and it stays open for more.
- A write the kernel cuts short, as it may a write to a pipe with less room
  than the write, is carried on with the rest of the buffer, behind as the
  first was, so the bytes the caller was told were taken all arrive; a
  socket's send, asked to carry on through short sends, stops short only
  when the connection breaks.
- The adapter runs its receives and its shutdown on the thread's ring,
  which it keeps from its first operation, so that a direct descriptor's
  slot always names the stream's file.

That is io_uring's adapter. On an engine whose reads and writes borrow
their stream, as the completion port's do, `Compat` is another type,
built on the traits of `io` and a stream socket's `write_all`, with the
same traits and, as far as a caller can tell, the same behaviour: a read
kept in flight into a buffer of its own, writes copied and started
without waiting, a flush that waits for nothing, a close that waits for
the write. It adapts a `TcpStream` or a `File`, has `new`,
`with_capacity`, `get_ref` and `buffer`, and supports `with_pool` for TCP.
A write in flight as it is dropped is seen out by a task (see [Engines](#engines)).

With the `hyper` feature, on by default, an adapter has hyper's own I/O
traits, `hyper::rt::Read` and `Write`: a read copies what the adapter has
received into hyper's buffer cursor through the cursor's own `put_slice`,
and a write is vectored, so hyper hands a response's head and body over at
once. So `Compat::with_pool(&pool, stream)` is a connection hyper serves,
or a client's, with nothing between them, where hyper-util's `TokioIo` was
in between before, turning hyper's cursor into tokio's `ReadBuf` for each
read; the HTTP/1.1 benchmark read the same without it, within its noise,
hyper on ruio spending five sixths of its time in the kernel. tokio-rustls
runs TLS over an adapter as it is, and its streams have tokio's traits,
which `TokioIo` still gives hyper's to. `ruio_compat::Executor` is a
`hyper::rt::Executor` that spawns on the thread's runtime, which hyper's
HTTP/2 needs to run each stream of a connection as a task: the tasks are
ruio's, on the core that serves the connection, and need not be `Send`, so
hyper's HTTP/2 server and client run on one core as its HTTP/1.1 does,
with nothing shared between cores (see [HTTP/2](#http2)). The examples of
`ruio-compat` serve HTTP/1.1, HTTP/2 and HTTPS so on every core.

The other traits the ecosystem builds on are `Stream` and `FusedStream` of
futures-core, which futures-util's combinators and everything else that
takes a stream of items want. With the `futures` feature of `ruio`, which
turns on the same feature of `ruio-executor` and `ruio-uring`, every
stream of the three crates implements them: `Incoming`, `RecvStream`,
`RecvFromStream`, `ReadStream`, `ReadDir`, `Readiness` and `Signal`; the
receivers of the bounded and unbounded channels, across cores and for one
thread, the broadcast receiver and `Interval`; and `MultiOp`,
`AcceptStream`, `RecvStream`, `RecvFromStream`, `ReadStream` and
`PollStream` of the driver. A watch
channel's values stream through `sync::watch::WatchStream`, each item a
clone of the latest value once one the receiver has not seen is there, as
tokio-stream's does. Each `poll_next` is one call to the type's own
`poll_next`, `poll_recv` or `poll_tick`, which the compiler inlines, so the
trait costs nothing over the method, and no pin projection is needed, as
the streams are `Unpin`: nothing the kernel uses is inside them. A stream
that never ends, of connections, readiness, signals or ticks, says it is
never terminated, so `select` takes it without a fuse; one that ends says
so once it has, through `is_ended` on the driver's and the crate's streams,
which also tells apart `next_ready`'s two `None`s, and through one `bool` a
receiver sets where its take finds the channel closed, as futures-channel's
receivers do, since telling from the state alone whether an unbounded
channel is drained takes the walk of its blocks that a pop takes. The
broadcast receiver yields a lag as an error and ends, rather than yielding
`Closed`, as tokio-stream's wrapper does; `ReadDir`'s items are its entries
with the reader's `Option` and `Result` turned about. In `ruio-bench micro`
the `unbounded channel` round trip driven through `StreamExt::next` reads
as the one through `recv` does, 11.1M a second against 10.9M, and a
thousand values folded through `take(1000).fold` as the loop over `recv`
does, 32k thousands a second against 31k (see [The runtime
itself](#the-runtime-itself)). The feature is off unless asked for, so a
program that wants none of it pulls in neither futures-core nor the
implementations; the CI check runs with every feature on.

hyper's timeouts, such as the one for reading a request's head, need a
timer, whose sleeps hyper boxes as `Send` and `Sync`. `ruio_compat::Timer`,
behind the `hyper` feature, is one whose sleeps are ruio's: hyper polls
them in the task serving the connection, so their timers go in the wheel of
that task's runtime, and a reset moves a sleep's deadline in place. The
time it tells hyper, which hyper counts a deadline from, is the runtime's
(`time::now`), so that under a paused clock hyper's timeouts are on that
clock too, as hyper-util's timer has them on tokio's. Given the timer,
hyper's server cuts off a client that takes longer than 30 seconds,
unless set otherwise, to send a request's head, as the examples' servers
do. hyper's upgrades need `Send` streams, which the thread's are not and
the portable ones are.

`ruio_compat::PortableCompat` adapts the portable streams of
[Networking](#networking), a child's pipes and the portable file to
tokio's, futures-io's and hyper's traits with no buffers of its own. The
sealed `PortableReader` and `PortableWriter` say which way each goes: a
stream and a file both, a child's standard output and error only reading,
and its standard input only writing. On Unix a stream's and a pipe's
reads and writes are system calls made at once, so a read goes into the caller's
buffer, uninitialized memory included, and a write comes from the caller's
buffers, a vectored one as one `sendmsg(2)` or `writev(2)`, hyper's head and
body together, with no copy either way. A flush has nothing to wait for,
and a shutdown shuts a connection's writing half down at once, and is
ready at once for a child's standard input, which closes as it is dropped.
On Windows a child pipe stages up to 64 KiB: flush, shutdown and close
wait for the accepted write and report any deferred error. None closes
stdin or waits for the child to read the bytes. A file reads and writes
through its own poll methods,
whose buffer is the file's: a flush waits for its write gone behind, a
shutdown flushes, and tokio's and futures-io's `AsyncSeek` seek it, so code
written for tokio's `File`, made with `File::create` or with `create_new`,
runs on ruio's wrapped in the adapter. The adapter is `Send`, `Sync` and
`Unpin`, as what it adapts is, and its waits are kept until it is polled
again, on whichever thread.

With the `tokio-reactor` feature, `ruio_compat::TokioReactor` is tokio's
reactor as ruio's foreign one (see [Portable
operations](#portable-operations)): set with `set_foreign_reactor`, the
portable streams and listeners and a child's pipes polled on the threads
of a tokio runtime register with that runtime's reactor, as a tokio
socket does, an `AsyncFd` of the descriptor's number, and make their
calls under its `poll_read_ready` and `poll_write_ready` through
`try_io`, clearing the readiness where a call would block or moved less
than it could, as tokio's `PollEvented` does. A wait so costs what it
costs a tokio socket, where on the foreign ring it cost two wakes across
threads. Whether a thread is one of tokio's asks `tokio::task::try_id`,
a thread-local, and only where it finds no task, as in the future of
`block_on`, the runtime's handle, whose clone touches a count every
worker shares. The registration is with the runtime the descriptor first
waited on, and lasts until it closes; as for a tokio socket, a runtime
without I/O enabled cannot take it, and making it there panics. The
feature brings tokio's `net` and `rt`, and is off unless asked for.

With the `client` feature, `ruio_compat::client` runs hyper-util's legacy
client on them. `Connector` is a `tower::Service<Uri>` that connects a
portable `TcpStream` to the URI's host, looked up on the blocking pool and
its addresses raced, with `TCP_NODELAY`, and gives it to the client through
`PortableCompat`, which has hyper-util's `Connection`; its future is boxed,
one a connection. `client::builder` gives the client ruio's `Executor`,
which runs each connection's task on the core that made it, and ruio's
`Timer`, for the pool. The client is `Send`, `Sync` and `Clone`, so one
client and its pool serve every core, a request from another core reaching
the connection's task through hyper's channels. Like hyper-util's own
connector, it refuses URIs that are not `http` unless told otherwise, for a
TLS connector that wraps it, as hyper-rustls's does; the tests run HTTPS
that way with tokio-rustls. hyper-util's pool races a new connection
against an idle one coming back, and keeps the one that loses, so requests
from many tasks at once open more connections than there are tasks as it
warms up. The feature brings hyper-util's `client-legacy`, and with it
tokio's `net` and `sync`, though not its runtime, and tower-service; it is
off unless asked for.

## API sketch

Illustrative only; names will change as the API is built.

```rust
#[ruio::main(cores = "all")]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind_reuseport("0.0.0.0:8080")?; // one listener per core
    let mut conns = listener.incoming();                           // multishot accept
    while let Some(conn) = conns.next().await {
        let conn = conn?;
        ruio::spawn(async move {
            let mut rx = conn.recv_stream();                       // multishot recv, provided buffers
            while let Some(chunk) = rx.next().await {              // chunk: BufLease
                conn.send_all(chunk?).timeout(Duration::from_secs(5)).await.0?;
            }
            Ok::<_, std::io::Error>(())
        });
    }
    Ok(())
}
```

The owned-buffer read and write traits are `io::AsyncRead` and
`io::AsyncWrite`, with `read_exact`, `read_to_end` and `write_all`, and
`io::copy` over them; `copy` between descriptors with `splice` is
`io::splice`. The sockets' own `read_exact` and `write_all` stay, and the
sketch's `send_all(chunk).timeout(d)` is `write_all(chunk).timeout(d)`;
`#[ruio::main(cores = "all")]` and `bind_reuseport` work as sketched.

## Verification

- **ABI test.** `ruio-sys` compiles a C program against the kernel's uapi
  header and compares every structure size, alignment, field offset and
  constant with the Rust definitions. It prefers the running kernel's header
  (`/usr/src/linux-headers-$(uname -r)`) over `/usr/include`; CI requires it
  to run.
- **Drop tests.** For each operation, poll it N times and then drop it, for
  every N up to completion, and drop pseudo-random mixes of operations on
  small queues. A tracked read's buffer asserts, when freed, that the kernel
  has finished with it. `ci/asan.sh` runs every test under AddressSanitizer
  with leak detection (nightly, `-Zbuild-std`). Miri cannot model io_uring,
  so this is the main safety net for kernel-owned memory.
- **Miri.** `bash ci/miri.sh` interprets the whole `ruio-sync` unit suite
  with all features, including cancellation, intrusive waiter unlinking,
  contended locks, payload drops, pool reuse and cooperative yielding.
  The park engine runs the local channel, stream, task, join-set, timer
  and paused-clock tests without native I/O; the portable buffer suite
  includes the local pool. The interpreter keeps isolation, borrow and
  leak checks and uses strict provenance. Stress tests run fewer
  iterations than in native CI, not a mock implementation.
  Install `rustup toolchain install nightly --component miri --component rust-src`;
  `RUIO_NIGHTLY` selects a different nightly.
- **Loom.** `bash ci/loom.sh` exercises the real handoff protocols with
  modeled synchronization. For channels (oneshot, bounded and unbounded
  MPSC, watch and broadcast) the models check registration versus
  publication or close, reservation transfer, final values and payload
  ownership; for the bounded and striped MPSC also batch drains against
  producers reusing slots, closing against a cancelled sender, and a
  stripe promotion against a competing sender. For `Mutex`, `RwLock`,
  `Semaphore`, `Notify`, `Barrier`, `OnceCell`, `CancellationToken` and
  `TaskTracker` they check selected races such as dropping a waiter
  during a grant, publishing initial data, cancelling a child and
  observing a completed generation. These assume the acquire/release
  contract of the internal wait-list lock; separate models run the real
  adaptive lock and its reader-to-writer handoff. `Mutex` locks its
  queue in its own state word, which its models run as it
  is, but with an exchange where the native build publishes the
  state with a plain store. The executor's models
  run a real runtime on a modelled park engine, with another thread on
  its remote task state word (replacing a join waker, dropping a handle,
  aborting), its task reference counts (the last reference going
  elsewhere), its remote wakes (coalesced against the poll that clears
  the flag), a spawn against shutdown, and the timers a remote sleep
  posts against the owner's turn and the clock's publication against
  shutdown. Others check the blocking pool's queue (idle wake credits
  against retirement, the spinner's handoff) and job completion, the
  park engine's unpark handshake, the sticky unpark permit that the
  kqueue, epoll and completion port engines share, the io_uring driver's unpark
  handshake with its work flag, its remote queue and foreign tickets,
  and `ruio`'s foreign registrations against reactor wakes and its
  signal handler's pending bits and eventfd. The first group runs on the
  park engine, the io_uring driver's and `ruio`'s on io_uring's, with
  fakes for the eventfd, signals and the ring. To run just the semaphore
  models, for example:
  `RUSTFLAGS='--cfg ruio_loom' cargo test --locked -p ruio-sync --lib semaphore::loom_tests::`.
  These are small, bounded schedules, not exhaustive verification of each
  API: the runtime's models allow two or three preemptions, as a turn has
  many scheduling points. Local-only channels and cooperative budgets
  belong to the Miri and native suites. Native parking, allocator reuse,
  time, which Loom lacks, so that a timer is registered but never fires,
  and OS I/O are not simulated. Normal builds do not depend on Loom.
- **Fault injection.** `ENOBUFS`, `EAGAIN` and `ECANCELED` completions, and
  tiny rings to force a full submission queue and completion overflow, and
  to end multishot accepts with a burst of connections. Tiny file tables
  force `ENFILE`, and zero-length linked timeouts time operations out at
  once.
- **Files.** File tests run on files in scratch directories under the
  temporary directory, including direct I/O, at the alignment the file
  system reports; a file system without direct I/O skips those.
- **Sockets.** Socket tests run over the loopback interface and Unix
  sockets. Blocking std sockets in them have read timeouts, and waits inside
  the runtime a deadline, so a missing reply fails a test rather than
  hanging it.
- **Adapters.** The tests of `ruio-compat` run both trait families over TCP
  and Unix sockets, reading into a buffer and into pools too small for
  what arrives. hyper serves hyper's client through the adapters, over TLS
  too, and blocking clients of the standard library's and of rustls's,
  which read to the end of the stream. Given ruio's timer, hyper serves
  requests whose heads come in time over a connection that outlasts the
  timeout, then times out a head that never ends. The tests that name
  nothing one adapter has run over the completion port's adapter too:
  on io_uring, under AddressSanitizer there, and on Windows.
- **Feature matrix.** Disable probed features to force the fallbacks, and run
  the 6.10 baseline in a VM (for example virtme-ng), since development hosts
  run newer kernels.

## Benchmarks

Compared against tokio (epoll), monoio, compio and glommio:

- TCP echo, 1 to 10k connections, 64 B to 64 KiB messages
- HTTP/1.1 plaintext
- 4 KiB `O_DIRECT` random reads, compared with fio
- a cold-cache read of a whole tree of files, compared with the standard
  library's `fs::read` by the device reads it costs
- timer churn

Measured: throughput, p99 latency, system calls per operation and CPU time per
request. A CI job fails on regressions.

### CPU cost of an echo

Compare the ordinary-descriptor servers with a single-threaded epoll
loop, without a runtime on the reference server. On Linux, for example,
on a machine where CPUs 2 and 4–11 are on separate cores:

```sh
RUSTFLAGS='--cfg ruio_engine="epoll"' cargo build --release -p ruio-bench
target/release/ruio-bench overhead --connections 256 --size 64 \
    --server-cpu 2 --client-cpus 4-11 --runs 5 --warmup 1 --seconds 3
```

The raw `epoll` server uses level triggering and one 16 KiB buffer per
connection, as large as tokio's. It watches for writes instead of reads
only while it has unsent bytes. It also runs in `echo`, or on its own
as `echo-server epoll ADDR`. The load generator verifies every reply.

`overhead` rotates the order of fresh server processes. It warms each
connection (at least one exchange), drains all replies, measures another
phase through its last reply and only then closes the connections. Rates
use actual elapsed time. CPU ns/echo is the server process CPU clock
difference, including kernel time charged to it, divided by completed
echoes. CPU vs epoll compares the median costs, not the rates. It can
be negative: ruio can batch reads and writes differently. This is not
an isolated measure of executor overhead. The p99 is client round-trip
time, not time from a kernel event to a task poll.

The idle memory estimate is the change in anonymous resident bytes in
`smaps_rollup` from before connecting to after warmup, divided by the
connection count. It includes pool and allocator effects, not kernel
socket buffers, allocation counts or untouched pages. Use many connections.

Where permitted, Linux perf counts cycles, userspace instructions and
`raw_syscalls:sys_enter` on the server thread per echo. A dash means a
reading was unavailable in at least one run, not zero. The syscall count
needs readable tracefs event IDs and tracepoint permission. Counting can
itself affect timings; compare runs with the same counters available.

### TCP echo

`ruio-bench echo` runs each server in a process of its own on one CPU, with
its SMT sibling idle, and the load generator, on tokio's multi-threaded
runtime, on 24 other CPUs. Each connection sends a message and waits for its
echo, again and again, for 3 seconds after 1 second of warm-up, and the
client checks every echo. The servers are single-threaded: tokio's
current-thread runtime reads into a 16 KiB buffer of each connection's and
writes back what it read; ruio receives into a pool of as many 16 KiB
buffers, up to 4096 (see below), gathers whatever has arrived and writes it
back behind, with one vectored send, or, with one connection, in segments.
Both set `TCP_NODELAY` on the listener. Round trips per second, medians of
three runs taken in turns, on a Xeon Platinum 8488C with Linux 7.0, over
loopback:

| Connections | Message | tokio | ruio | p99 tokio (µs) | p99 ruio (µs) |
|---:|---:|---:|---:|---:|---:|
| 1 | 64 B | 47k | 48k (1.02×) | 28 | 28 |
| 1 | 1 KiB | 45k | 45k (1.01×) | 28 | 28 |
| 1 | 16 KiB | 30k | 31k (1.01×) | 42 | 41 |
| 1 | 64 KiB | 17k | 20k (1.17×) | 76 | 57 |
| 16 | 64 B | 210k | 207k (0.98×) | 95 | 100 |
| 16 | 1 KiB | 200k | 195k (0.98×) | 102 | 106 |
| 16 | 16 KiB | 116k | 121k (1.04×) | 187 | 178 |
| 16 | 64 KiB | 42k | 46k (1.10×) | 559 | 468 |
| 256 | 64 B | 204k | 207k (1.02×) | 1320 | 1336 |
| 256 | 1 KiB | 194k | 199k (1.03×) | 1393 | 1396 |
| 256 | 16 KiB | 154k | 163k (1.06×) | 1818 | 1748 |
| 256 | 64 KiB | 49k | 49k (1.02×) | 5570 | 6192 |
| 1,024 | 64 B | 221k | 218k (0.99×) | 4792 | 5116 |
| 1,024 | 1 KiB | 222k | 231k (1.04×) | 4823 | 4668 |
| 1,024 | 16 KiB | 106k | 119k (1.13×) | 11932 | 12894 |
| 1,024 | 64 KiB | 36k | 40k (1.10×) | 29638 | 27406 |
| 10,000 | 64 B | 188k | 193k (1.03×) | 67675 | 59880 |
| 10,000 | 1 KiB | 177k | 178k (1.01×) | 69855 | 71134 |
| 10,000 | 16 KiB | 91k | 88k (0.97×) | 112809 | 117267 |
| 10,000 | 64 KiB | 32k | 35k (1.07×) | 314124 | 293676 |

ruio is ahead of tokio from 256 connections on, by up to 13%, bar 1,024
connections with 64 B messages (0.99×) and 10,000 with 16 KiB (0.97×), and
level at 1 and 16 connections, bar 16 connections with messages of a
kilobyte or less (0.98×) and the rows with 64 KiB messages, where it is
ahead by 10% to 17%. Its 99th percentile is within 7% of tokio's or better,
bar 1,024 connections with 64 B and 16 KiB messages and 256 with 64 KiB. The
rows up to 256 connections are from after the fifth performance pass,
medians of five runs; those from 1,024 on are from before the second, and
the passes since have not been on their path, bar the receive that the
64 KiB rows gained from, which the load there keeps the kernel's own.
Direct descriptors change nothing measurable. Runs
of the same load differ by up to a few percent on this host, which is
shared, and more while it is busy: in the run of the table the 10,000
connection rows came in such a spell, 64 B messages measuring 0.77× with the
server with direct descriptors, run in the same turns, at 0.92×, and 16 KiB
1.11×, so those four rows are a second run of their own, taken afterwards,
in which the server with direct descriptors measured 1.15× with 64 B
messages. A spinning server (`Builder::spin`, see [Executor](#executor))
changes the rows with one connection alone, where it is bound by latency:
with a budget of 50 µs, 96k round trips a second with 64 B messages
(2.05×, 99th percentile 13 µs against 29), 90k with 1 KiB (2.04×, 15 against
30), 45k with 16 KiB (1.44×, 29 against 41) and 21k with 64 KiB (1.22×, 52
against 75); with 16 connections nothing changes, the server being busy.

The listeners' backlog decides how long a run with many connections takes to
begin, not what it measures. tokio's servers ask for ruio's 1024, through a
`TcpSocket`: `tokio::net::TcpListener::bind` asks for 128, as the standard
library does, and of 10,000 connections made a hundred at a time the kernel
then turned away between 1,100 and 1,500, and of 1,024 between 100 and 200,
each to try again one, two or four seconds later. Runs with 10,000 took 3 to
22 seconds longer to begin and those with 1,024 one, and measured the same
once every connection was there: the rates within 1% and the 99th
percentiles within 4%. With 1024 tokio's listener still turns away some 450
of 10,000, which come faster than its loop accepts them, where ruio's turns
away none.

Loaded, both servers spend 95% or more of their CPU in the kernel: over
loopback a server's CPU runs the transmit path of every echo and the receive
processing of the client's socket too, and the network stack and copying take
most of it (connection tracking included, which this host has on, and zeroing
every page it allocates). What the runtimes themselves spend is a few percent
each: tokio's epoll, system calls and user space against ruio's io_uring
bookkeeping and user space.

What got ruio here, in order of effect:

- **Bundles and vectored sends.** A message larger than a buffer took a
  receive, a send and a trip through the loop per buffer, and ruio ran at
  0.53× to 0.74× of tokio with 64 KiB messages; it now takes a receive or two
  and one send.
- **Writing behind.** An echo took two polls of its task, one for the data and
  one for the send's completion, where tokio's write completes within its one
  poll; with 10,000 connections that state is cold, and ruio's user-space
  share rose from 5% to 15%. A detached send needs no poll, which took 10,000
  connections from 0.79× to 1.02× and the 99th percentile from half as long
  again as tokio's to about the same, each echo waking its task once.
- **A pool no larger than the load.** A pool's ring hands out buffers in the
  order they came back, so every buffer of the pool is in use in turn, and a
  pool larger than its load spreads the copies over more memory than the
  cache holds. With echoes written behind, a buffer goes back once its data
  is sent, and data a pool has no room for waits in the socket, so a buffer
  per connection is more than enough: with 1024 connections and 64 KiB
  messages, 8192 buffers where 1024 do cost a fifth of the throughput, and
  with 10,000 connections and 64 KiB messages, 4096 buffers (64 MiB, which
  the last-level cache holds) beat a buffer per connection by a tenth, from
  0.96× to 1.01×, where a send's copy reads what a receive wrote up to forty
  receives earlier. Fewer starve: with 2048, the sends to 10,000 clients hold
  more buffers than that while the clients' acknowledgements are on their
  way, and the throughput fell by a third with some echoes taking seconds.
- **Segmented writes while idle.** tokio's echo is cut-through: it writes
  each 16 KiB as soon as it has read it, so the client receives while the
  server still reads. The kernel receives a whole 64 KiB message for ruio in
  one pass, and ruio sent it back in one send, which the kernel copies whole
  before it transmits any of it; with one connection, which is bound by
  latency, that cost a fifth (0.78×), and given 64 KiB buffers, so that it
  too echoed whole messages, tokio did the same as ruio. A write behind of
  more than 32 KiB now goes as a chain of linked sends while the thread is
  waiting on one peer at a time, the first of 32 KiB each, so the client
  receives the first while the server copies the rest: 0.94×. Only while the
  ring's last turn delivered a single completion: a send costs a transmit and
  the client a wake-up, and with 16 connections, where the server is busy
  throughout, four 16 KiB sends per echo cost 40% (48k round trips a second
  fell to 28k). 32 KiB segments do as well as 16 KiB ones with one
  connection and cost a sixth less CPU, and 8 KiB ones lost all of the gain:
  the kernel issues each link of a chain from its deferred work, so a chain
  of four takes two or three entries into the kernel.

What is left:

- With 10,000 connections and large messages, tokio's 16 KiB stays in the
  first-level cache between read and write, where ruio's 64 KiB, received
  up to forty receives earlier, comes back from the last-level cache, and
  its sends' copies cost several times as much. Each entry into the kernel
  runs up to 20 items of deferred work, such as receives, and a turn of the
  ring two entries' worth, before the tasks run and the sends go.
- Sends reach the kernel at the end of a loop pass, after up to 64 tasks have
  run, which costs a few microseconds of latency with few connections.

Four experiments did not pay. Submitting after every task brings the 99th
percentile at 16 connections to tokio's, but costs 4% to 6% of the
throughput. Submitting a send within the poll of its write costs 8% to 12%
with small messages and 38% with 10,000 connections: every extra entry into
the kernel runs everyone's pending work and breaks up the batching; writing
behind removed the second poll instead. A shallow ring, holding only as many
buffers as the load needs and refilled with the ones returned last, turns
starvation into the common case: 10,000 connections fell to 0.12× while the
pool woke every waiting stream for each buffer that returned, and each of
them asked the kernel again for the one buffer. The pool now wakes one, the
first to have asked, which makes starvation cheaper but not quick: the
woken stream's receive is re-armed at the end of the pass, by when a receive
that was armed, with data waiting, has taken the buffer, and with demand
beyond the pool some streams wait seconds. Huge pages for the pool
(`MADV_HUGEPAGE`, which the kernel granted) changed nothing measurable.

The second performance pass read the kernel's io_uring for Linux 7.0 and
tried four more. With `DEFER_TASKRUN` an entry into the kernel that asks for
events runs up to 20 items of deferred work, such as receives, in the submit
path and up to 20 more in the wait, which is why submitting after every task
cost what it did: a submission without `IORING_ENTER_GETEVENTS` runs none,
and sends over loopback complete inline either way, so one every 4, 8 or 16
queued entries, or every 3 µs of a pass, is a pure flush. It left the 99th
percentile at 16 connections where it was and cost 0.5% to 4% of the round
trips; ending the pass early when the ring's flags showed work pending
brought that percentile to tokio's but halved the throughput at 10,000
connections with 64 KiB messages, so sends stay at the end of the pass. A
park woken by one completion runs one item of deferred work and returns, the
rest waiting for the next entry; a park that waits for several
(`min_complete` with a bounded minimum wait, `IORING_FEAT_MIN_TIMEOUT`,
6.12) was meant to deliver a batch per wake instead, but the loaded server
never sleeps: at 16 connections and beyond a park's entry finds work pending
and returns at once, eight echoes an entry at 16 connections and forty at
256, whichever wait was asked for, and nothing moved but a 5% loss with one
connection, whose every turn it batched. `IORING_SETUP_SQ_REWIND` (7.0),
which spares each entry the submission queue's head and tail, changed
neither the microbenchmark's turns nor the echo rows. And asking the kernel
to map four buffers for every receive, so that a 64 KiB message takes one
call into the socket rather than two, gained 3% with one connection and
64 KiB messages and cost 1% to 1.5% with messages that fit one buffer, so it
was an option rather than the default; measured again in the fifth pass it
gained 0.4% to 1.6% and cost 0.6% to 1.3%, within the host's noise. What
did pay there was the opposite: a receive asked for a buffer less than
its messages take, so that the kernel hands over all but the last buffer
as soon as it has them, and the server echoes them while the kernel
copies the rest, as tokio's echo does (see [Networking](#networking)).
With one connection and 64 KiB messages that took ruio from 0.95x of
tokio to 1.12x, 16412 to 20258 round trips a second against tokio's
18156, medians of seven runs in turns with the server on one CPU and the
client on fourteen, the 99th percentile 57 us against 65 before and
tokio's 72, and every run ahead; a fixed ask of three buffers measured
the same, 20682, and of two 17180, so the gain is the one-buffer tail. The
split is gated on the thread waiting on one peer at a time: a fixed ask of
three cost 10% at 16 connections with 64 KiB messages, 42708 against
47391, where the gated ask, which stays the kernel's own under load, left
that row and the rows with small messages within 0.5%.

Across two machines the server no longer does the client's receive
processing, which leaves the runtime a larger share of its time. How
runtimes on several cores fare is under
[Scaling across cores](#scaling-across-cores).

#### Comparing copied and zero-copy TCP sends

Run `cargo build --release --locked -p ruio-bench` on two Linux hosts.
Use the same revision, with a physical NIC between them, and enough
locked memory on the server for the ring and outstanding zero-copy sends.
For example, with `ADDR` set to the server's NIC address and port:

```sh
# Server, A: ordinary detached sends.
target/release/ruio-bench echo-server ruio "$ADDR" --cpu 2 --buffers 4096
# Server, B: restart in place of A, changing only the send policy.
target/release/ruio-bench echo-server ruio "$ADDR" --cpu 2 --buffers 4096 --zc-min-bytes 16384
# Client on the other host, identical for A and B.
target/release/ruio-bench echo-client "$ADDR" --cpus 4-11 --connections 256 --size 65536 --warmup 5 --seconds 20
```

The threshold is an experimental input, not a default. It applies to
the bytes actually gathered for a write, not the client's message size.
Both servers keep the same receive batching and idle-stream segmentation.
Only a write that already fits one untimed send can request zero-copy.
The send result orders the next write; the kernel release notification
returns the buffers, which can be much later on a real network.

Alternate A and B for at least five pairs at each load. Include 64-byte
messages as a control, 16 and 64 KiB messages at 256 and 1024 connections,
and a smaller pool at the same load to expose starvation. Keep CPU/IRQ
placement, NIC configuration and pool size fixed within each pair. Report
median goodput (`rate` × message bytes), p99 RTT (µs), and server CPU
seconds per echoed GiB: sample the server PID's user + system CPU time over
the same steady-state interval. At line rate, CPU per byte can discriminate
even when throughput cannot. Keep NIC interrupt CPU separate.

In separate diagnostic runs, trace the server ring's
`io_uring:io_uring_complete` events. Count receive completions with
`res == -ENOBUFS` (pool exhaustion, normally hidden by automatic rearming).
Count releases with `cflags & IORING_CQE_F_NOTIF`, and how many have
`res & IORING_NOTIF_USAGE_ZC_COPIED` (bit 31): these are sends for which
the kernel reports copying, not a count of copied bytes. A run without
release notifications did not exercise successful zero-copy requests.
Compare these counts per million echoes. Do not select a threshold from
loopback, failed sends, or a gain that costs p99 or starves the pool.

### Random reads with direct I/O

`ruio-bench randread PATH` compares 4 KiB random reads with direct I/O
against the io_uring engine of fio 3.43, each in a process of its own pinned
to the same CPU, three runs each in turns, and reports the medians; with
`--polled` both sides poll the device for completions instead of waiting
for its interrupts (below). The device is the kernel's null block device
(`null_blk`, 16 GiB, 4 KiB blocks, completing reads inline with
`irqmode=0`), which moves no data, so what the comparison measures is what
each spends per read. fio runs at its best:
registered buffers and files, no latency statistics (`gtod_reduce`), and
reads submitted up to 32 at a time; by default it enters the kernel for every
read, and reads about 1.3M a second whatever the depth. ruio's reader runs a
task per outstanding read, each reading a registered buffer at a random
offset of a file opened for direct I/O as a direct descriptor. Reads per
second, on a Xeon Platinum 8488C with Linux 7.0:

| Depth | fio | ruio |
|---:|---:|---:|
| 1 | 1.27M | 1.44M (1.13×) |
| 4 | 1.81M | 2.09M (1.15×) |
| 16 | 2.23M | 2.55M (1.14×) |
| 32 | 2.34M | 2.71M (1.16×) |
| 64 | 2.40M | 2.73M (1.14×) |
| 128 | 2.40M | 2.71M (1.13×) |

ruio is ahead of fio at every depth, by 13% to 16%, and reads as fast at
depth 128 as at 32. When the comparison was first made, at the end of M5,
it was within 5% of fio at every depth: level with it up to 32, and 3% to
5% behind at 64 and above (2.42M to fio's 2.51M at depth 64, 2.28M to
2.41M at 128). It had started at 0.82× at depth 1 and 0.93× at 32, where
its user space took 29% of the CPU; four things were in the way, all of
them the runtime's:

- Waking and running a task took six locked instructions, which serialize
  the pipeline. On the task's own thread four of them went first (see
  [Executor](#executor)), which gained 5% at depth 32; the two that
  remained, cloning the waker an operation keeps and dropping the
  scheduler's reference after a run, went with the local references of the
  second performance pass, and the park's four with it (see
  [The runtime itself](#the-runtime-itself)).
- With a timer pending, as the benchmark's own measuring sleep is, a pass
  read the clock twice, walked the wheel twice, and parked with a timeout the
  kernel copied in on every wait: a tenth of a read at depth 1, where every
  read is a pass. The ring's timer now does it with one kernel timeout.
- Each pass took the lock of the remote wake queue twice, to find it empty.
- Each operation on a direct descriptor searched the thread's drivers for
  its ring.

The second and third performance passes took more of the runtime's own
costs away (see [The runtime itself](#the-runtime-itself)). fio was off the
host for the second; ruio before and after it, run in turns on the same
device, medians of three runs of four seconds: depth 1, 1.17M to 1.38M
reads a second (1.18×), where every read is a turn of the loop and a park;
depth 4, 1.90M to 2.00M (1.06×); depth 16, 2.31M to 2.42M (1.05×); depth
32, 2.27M to 2.37M (1.04×); depth 64, 2.26M to 2.36M (1.04×); depth 128,
2.25M to 2.35M (1.04×). After the third, ruio was 13% ahead of fio at depth
16 and 32 but only 9% at 64 and 128, where it read 2.64M and 2.62M a second
to its 2.72M at 32, while fio's rate stayed flat.

What held depth 64 and above back was how many reads an entry into the
kernel submitted: 32 at depth 32, by the driver's counts, and 40 at 64 and
128. An entry runs at most 40 items of deferred work, such as these reads'
completions, unless it is asked to wait for more: 20 as it submits, and 20
before it would wait (`IO_LOCAL_TW_DEFAULT_MAX`). With every read completing
inline, a turn of the ring so settled at 40 reads in and 40 completions
out, the rest of the depth waiting in the kernel's list of deferred work.
And the kernel plugs the block layer for each entry that submits reads: the
plug sets the requests of its first 32 up in one batch, is flushed as the
33rd comes, and sets every request after that up one by one, each with a
reference on the queue and a tag of its own (`BLK_MAX_REQUEST_COUNT`), 8
reads in each of these entries. fio's engine, as the harness runs it,
submits 32 to an entry. The ring now submits reads and writes in batches of
32 (see [Submission and completion](#submission-and-completion)): a pass of
64 reads takes two entries of 32, and each entry gets back the completions
of what it submitted. Five runs of each in turns, before and after: depth
64, 2.61M to 2.74M reads a second (1.05×); depth 128, 2.62M to 2.73M
(1.04×); depth 1 and 32 unchanged within 1%.

Measured and not adopted: capping each entry at 32 and leaving the rest
queued for the next pass, which leaves reads unsubmitted while the ring
waits, and a scheduler pass of 32 tasks, which changes every workload's
pass, each gained 4%; batches of 20, whose completions all fit in the work
an entry runs as it submits, lost 4% at depth 32 to the entries they cost.

The table is from after the plug batches, with fio 3.43 built from source.
The host was shared with other work, which both sides of the comparison
share; its load was between 2 and 5 as the table was measured. Two runs
while it was higher, up to 19, put ruio 9% to 29% ahead.

Polled I/O (`IORING_SETUP_IOPOLL`; see [Kernel features](#kernel-features))
spares each read its interrupt and the softirq that completes it: the
thread that submitted the read finds it done by asking the device, in the
same entry into the kernel when the device is as quick as this one. For
this comparison the device is loaded with a poll queue beside its one
submit queue and completing through a softirq otherwise
(`null_blk nr_devices=1 queue_mode=2 irqmode=1 gb=16 bs=4096 memory_backed=0
submit_queues=1 poll_queues=1 hw_queue_depth=1024`), so that a polled read
completes only in `null_poll` and an unpolled one only through the softirq.
`ruio-bench randread PATH --polled` runs ruio's reader on a file opened
with `OpenOptions::polled`, a plain descriptor installed into the polled
ring's file table, with the same registered buffers, against fio with
`hipri=1`, its own polled mode, with registered buffers and files as
before. Reads per second on the same host, Linux 7.0, CPU 28, with ruio and
fio in turns, 5 s runs after 1 s of warm-up; medians of three runs, and of
five at depth 64, whose first three had fio at 2.10M in one of them, with
the host's load between 4 and 9; the ratios are ruio against fio, and ruio
polled against fio polled:

| Depth | fio | fio `--hipri` | ruio | ruio polled |
|---:|---:|---:|---:|---:|
| 1 | 1.26M | 1.22M | 1.41M (1.12×) | 1.44M (1.18×) |
| 4 | 1.78M | 1.96M | 2.04M (1.14×) | 2.23M (1.14×) |
| 16 | 2.21M | 2.43M | 2.43M (1.10×) | 2.67M (1.10×) |
| 32 | 2.36M | 2.58M | 2.62M (1.11×) | 2.90M (1.13×) |
| 64 | 2.37M | 2.58M | 2.65M (1.12×) | 2.89M (1.12×) |
| 128 | 2.37M | 2.61M | 2.55M (1.08×) | 2.90M (1.11×) |

Polling gains ruio 9% to 14% from depth 4 up, 2.04M to 2.23M at depth 4
and 2.55M to 2.90M at 128, and 2% at depth 1, where each read is a turn of
the loop whichever way it completes; it gains fio 9% to 10% from depth 4
up and nothing at depth 1. ruio polled stays ahead of fio polled at every
depth, by 10% to 18%, as ruio is ahead of fio by 8% to 14%. Three things
were measured on the way, each as medians of three runs of 2 s of ruio's
reader alone, in turns with the variant it is compared with:

- The polled ring's file table. Without it a polled file is a plain
  descriptor, which the kernel looks up, and takes and drops a reference
  to, on every read; with the table the open installs the descriptor into
  a slot there, as fio's `registerfiles` does, and the reads name the
  slot. The non-polled reader with plain descriptors in place of direct
  ones read 2% fewer at depth 1 (1.40M to 1.43M) and 4% to 5% fewer at
  depth 32 and 128 (2.53M to 2.65M, 2.52M to 2.64M); the polled reader
  with plain descriptors, measured against fio polled in three runs of 5 s
  before the table was added, read 1.44M, 2.15M, 2.55M, 2.72M, 2.75M and
  2.79M at the six depths, 4% to 7% less than with it from depth 4 up.
- `IORING_SETUP_HYBRID_IOPOLL` (6.13), which sleeps, before polling for a
  request, for half the time the ring has seen a request take, so that a
  slow device does not cost a spinning CPU. On this device, which has
  completed before the poll begins, the sleep is pure cost: 436k reads a
  second against 1.43M at depth 1, 1.78M against 2.77M at depth 32 and
  1.61M against 2.74M at depth 128. The polled ring is set up without it;
  a device slow enough for the sleep to pay would want a measurement of
  its own.
- How a park waits with polled reads in flight. The benchmark's own
  measuring sleep keeps the wake timer armed, so its parks poll a pass at
  a time and look at the main ring between passes; forced to wait inside
  the kernel instead (one entry until a completion), or to poll a pass at
  a time whatever is in flight, the reader measured the same within 1% at
  depth 1, 32 and 128 (1.43M, 1.44M and 1.45M at depth 1). The null block
  device completes a read in the pass that follows its submission, so
  every policy takes one entry per turn there; they part on a device with
  latency, where the kernel's wait spins without entries and the passes
  cost one each.

### Cold reads of a tree

`ruio-bench cold-read DIR` reads every file of a tree whole from a cold
cache, with `std::fs::read` on the measuring thread and with
`ruio::fs::read` on a runtime there, in turns, and counts what each cost
the block device the tree is on in its `/sys/dev/block/MAJ:MIN/stat`:
reads completed and merged, sectors, and so the size of a read. Before each
reader it writes back and drops every file's pages with `fdatasync` and
`POSIX_FADV_DONTNEED`, so that the device delivers all the data, which the
report shows, and needs no root nor the global `drop_caches`. Other I/O on
the device counts too, so it wants a quiet host and several runs.

The kernel's readahead sizes the device's reads from the reads it is asked
for. The standard library takes the file's size and reads it whole with one
read, which lets readahead go to its full window from the first page.
`fs::read` started with an 8 KiB buffer and doubled it, so each file's first
reads were small and readahead grew its window from them. On a copy of the
files under 8 MiB of the host's `/usr/lib/x86_64-linux-gnu`, 3,418 files and
449 MiB on ext4 on an NVMe device with `read_ahead_kb` and `max_sectors_kb`
at 128, medians of three runs:

| Reader | reads | KiB a read | ms |
|---|---:|---:|---:|
| `std::fs::read` | 6,364 | 73.5 | 3,973 |
| `ruio::fs::read`, doubling from 8 KiB | 10,377 | 45.1 | 5,244 |
| `ruio::fs::read`, sized from the file | 6,366 | 73.4 | 3,977 |

Sized from the file, as [Files](#files) describes, ruio's read makes the
reads std's does, of the same size, in the same time.

### Batched small-file scans

`ruio-bench tree-scan DIR` measures the I/O part of a Linux `regex_search`
workload: one pinned reading thread and ring, up to eight files per batch,
and 64 KiB buffered reads. Both readers scan the same sorted paths, reuse
their buffers, read on after a full chunk and check every file's length.
The walk, regex matching, runtime setup and page eviction are not timed.
Use an immutable tree on one block device. Each reader gets a data-page-cold
pass as for `cold-read`, followed immediately by a warm pass; metadata
stays warm. The readers rotate which pair goes first.

With fresh direct slots, each file needs an open, its reads and a close.
A scanner can instead keep the `DirectFd` from each lane and use
`OpenAt::new(next)?.replace_and_read(slot, buf)` for the next file. The
open replaces the previous file; the linked read looks up the slot **after**
the open (`IORING_FEAT_LINKED_FILE`, part of ruio's baseline). Only the
last file in each lane needs a separate close. Neither reader uses `O_DIRECT`.

`cargo run --release -p ruio-bench -- tree-scan crates --runs 21 --cpu 4`
on Linux 7.0, ext4 on NVMe, 470 files (5.36 MiB; 466 shorter than 64 KiB),
gave these medians:

| Data cache | Direct slots | Open + read ops/file | All SQEs/file | Enters/file | ms | Files/s |
|---|---|---:|---:|---:|---:|---:|
| Warm | Fresh | 2.009 | 3.009 | 0.262 | 1.864 | 252,084 |
| Warm | Reused | 2.009 | 2.026 | 0.138 | 1.878 | 250,207 |
| Cold | Fresh | 2.009 | 3.009 | 0.577 | 51.127 | 9,193 |
| Cold | Reused | 2.009 | 2.026 | 0.940 | 48.368 | 9,717 |

SQEs count entries the kernel took, including the final closes. Enters
count `io_uring_enter` calls, including waits that submit nothing. Slot
reuse removed 33% of SQEs without changing the open/read count. Warm
wall time was essentially unchanged; cold time fell 5.4% despite more
enters. The device read counter advanced by 6.34 MiB per cold pass and
zero per warm pass at the median. These are scan I/O times, not
end-to-end search times.

A batch cannot start its ninth file until all of its first eight finish.
The `Rolling` rows instead let each lane take the next path as soon as it
finishes its file. Both policies have at most eight buffers and eight
direct slots on the same ring. On the same tree and CPU, medians of
20 runs with each slot and window policy in the same binary:

| Slots | Window | SQEs/file | Warm ms | Cold ms | Cold enters/file |
|---|---|---:|---:|---:|---:|
| Fresh | Batch | 3.009 | 1.876 | 52.026 | 0.543 |
| Fresh | Rolling | 3.009 | 2.029 | 37.523 | 1.504 |
| Reused | Batch | 2.026 | 1.890 | 47.538 | 0.860 |
| Reused | Rolling | 2.026 | 1.931 | 36.604 | 1.554 |

With reused slots, refilling lanes cut cold scan time by 23% without
removing any requests. It did not improve warm time, and the cold scan
entered the kernel more often. This scheduling choice belongs to the
reader: it needs another path available when a lane finishes. A consumer
that must publish results in path order also needs to bound how far it
reads ahead of its oldest unfinished file.

`OpenAt` shares two immutable `open_how` arguments for ordinary read-only
opens: one with `O_CLOEXEC` for a plain descriptor, one without for a
direct slot. Custom flags and lookup constraints still go through
`OPENAT2` with an owned argument. In a separate Heaptrack run of
`tree-scan crates --runs 1 --cpu 4`, process allocations fell from
11,986 to 8,226: one allocation saved on each of 470 opens in each of
eight passes. The pathname still needs its own storage.

For timings without the profiler, the two release binaries took turns
running four rounds each, six times, reversing build order each time.
Warm medians changed by at most 1.4% and cold results went in both
directions; the repeatable benefit is the allocation count. This run
also shows why the rolling window is a comparison, not a recommended
default: even in the unchanged binary its median cold time with reused
slots was 63.74 ms versus 46.78 ms for batches, reversing the earlier
result. Both still read 6.34 MiB from the device at the median.

The linked open/read pair no longer needs a heap allocation for its list
of operations: typed links stage up to four member references inline on
first poll. A successfully queued link also skips checking for completions
before its SQEs have reached the kernel. This does not suppress either
member's wake, CQE or error.

`tree-scan DIR --reuse-paths` additionally keeps an `ops::OpenPath` in
each lane. `names.open(path)` or `names.at(dirfd, path)` produces a normal
`OpenAt`, with its usual flags and result. Only the pathname storage is
reused: an overlapping open gets private storage rather than overwriting
a name the kernel may still need. No file contents or lookups are cached.

Linux 7.0, ext4, 472 files (5.39 MiB), CPU 4. Heaptrack counts are for the
whole process with `tree-scan crates --runs 1 --cpu 4` (eight scans).
Times are **untraced**, for fixed batches and reused slots: medians of
24 scans in each cache state. The three configurations ran four rounds
per invocation, in all six orders.

| Configuration | Allocations | Warm ms | Cold ms | SQEs/file |
|---|---:|---:|---:|---:|
| Before | 8,256 | 1.966 | 48.35 | 2.025 |
| Short links, private paths | 6,400 | 1.947 | 48.09 | 2.025 |
| Short links, `--reuse-paths` | 2,835 | 1.958 | 48.74 | 2.025 |

The 1,856 removed member lists correspond to four scans with a linked
replacement for every file after the first eight. With a pathname buffer
per lane, storage grows as needed instead of allocating on each of the
3,776 opens. Together these removed 66% of process allocations, but did
not materially speed up the fixed-batch scan: the same opens and reads
still go to the kernel.

### Scaling across cores

`ruio-bench scale` runs a load on more and more cores, every core loading
itself: the echo benchmark's server on a port of its own, and 32
connections of its own to it, each sending a 64 B message and waiting for
its echo, again and again, for 3 seconds after 1 second of warm-up.
Nothing crosses from core to core, so what the cores together lose comes
from what they share. ruio runs on `Cores`, and tokio, as a reference, on a
current-thread runtime per core, on a thread pinned to it; each run is a
process of its own, and the runtimes take turns. Round trips per second,
medians of three runs, on the Xeon Platinum 8488C with Linux 7.0, over
loopback, on CPUs 0 up: CPUs n and n + 48 are the two hardware threads of
one of its 48 cores. Scaling is the rate per core against one core's:

| Cores | tokio | Scaling | ruio | Scaling | Busy loop |
|---:|---:|---:|---:|---:|---:|
| 1 | 214k | 100% | 242k (1.13×) | 100% | 100% |
| 2 | 429k | 100% | 484k (1.13×) | 100% | |
| 4 | 850k | 99% | 962k (1.13×) | 100% | |
| 8 | 1.70M | 99% | 1.92M (1.13×) | 99% | |
| 16 | 3.34M | 97% | 3.76M (1.13×) | 97% | 97% |
| 24 | 4.82M | 94% | 5.46M (1.13×) | 94% | 94% |
| 32 | 5.98M | 87% | 6.61M (1.10×) | 85% | 90% |
| 48 | 7.95M | 77% | 8.62M (1.08×) | 74% | 80% |
| 64 | 8.45M | 62% | 8.82M (1.04×) | 57% | 58% |
| 96 | 8.71M | 42% | 9.14M (1.05×) | 39% | 39% |

The last column is what the host itself gives a busy loop on each core,
a Python loop in a process pinned to each CPU, sharing nothing: with 48
cores busy, 80% as much per core as with one, although the hypervisor
reports no time stolen and the clock it reports falls by only 4%; and
past 48, as the cores' second hardware threads join in, hardly more for
all of them together. ruio scales linearly up to 16 cores, and from there
keeps within 8% of what the busy loop gets, level with it from 64 cores
on: the host is what stops it. Past 48 cores the second hardware threads
add 5% to 6% for both runtimes. tokio keeps a few points closer to the busy
loop at 32 and 48 cores, for a reason still to find, and ruio's lead over
it narrows from 12% to 13% up to 16 cores to 3% to 5% from 48 on.

### HTTP/1.1

`ruio-bench http` runs hyper 1.11 serving HTTP/1.1 on one CPU as the echo
benchmark runs its servers, with the same load generator: each connection
sends a GET and waits for the response, a 13-byte plaintext body with its
head, again and again, for 3 seconds after 1 second of warm-up, and the
client checks every response. The server's code is the same on both
runtimes: on ruio through `Compat` and hyper-util's `TokioIo`, each
connection receiving into a buffer of its own, or into a pool of a buffer
per connection; and on tokio's current-thread runtime, through `TokioIo`.
Neither gives hyper a timer, so neither has hyper's timeouts. Requests per
second, medians of runs taken in turns, on the Xeon Platinum 8488C with
Linux 7.0, over loopback: five runs up to 256 connections, three with 1,024
and five with 10,000, where a run of this host's gives either runtime a fifth
more or less from one run to the next, and three runs in a noisier spell had
put the pool at 0.93×:

| Connections | tokio | ruio | ruio, pool | p99 tokio (µs) | p99 ruio (µs) | p99 ruio, pool (µs) |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 46k | 45k (0.98×) | 46k (1.01×) | 27 | 28 | 27 |
| 16 | 191k | 177k (0.93×) | 187k (0.98×) | 103 | 120 | 115 |
| 256 | 178k | 175k (0.98×) | 186k (1.04×) | 1536 | 1573 | 1494 |
| 1,024 | 184k | 183k (0.99×) | 191k (1.04×) | 5926 | 6068 | 5633 |
| 10,000 | 156k | 163k (1.05×) | 168k (1.08×) | 82736 | 83222 | 67270 |

Receiving into a pool, hyper on ruio is level with hyper on tokio with one
connection, and from 256 connections on 4% to 8% ahead, with a 99th
percentile as short or shorter; at 16 connections it is 2% to 3% behind.
Loaded,
both spend about 83% of their CPU in the kernel, 13% in hyper and the
runtime, and 4% in the C library; the adapters' copies, of a request out
of the pool's buffers and of a response into a buffer for the kernel, add
little to that. The kernel does the same for each request under both: one
receive, one send, one segment each way and one wake-up of the client,
counted with probes.

Four things got the adapters there:

- **A flush that does not wait.** hyper flushes every response. Waiting for
  the kernel to finish the send woke the task again for each, as a write
  that waited did in the echo benchmark: 0.76× at 10,000 connections,
  with a 99th percentile four times as long, 259 ms.
- **A multishot receive into a pool.** Reading into a buffer of its own, a
  connection submits a receive for each read, which the kernel, finding
  nothing waiting so soon after the last response, parks on a poll; a
  multishot receive stays armed. That is worth 4% to 6% from 16
  connections on.
- **A write buffer kept.** The adapter copies each response into a buffer
  of its own for the kernel to send, and the buffer now comes back to it
  once the send is done, so a response allocates nothing where it allocated
  twice, and is copied into memory still in the cache: a percent or so,
  with the C library's allocator a third of what it was in the profile.
- **Less bookkeeping a request.** The adapter's send is an operation of its
  own, submitted with a waker that wakes nothing, whose result waits in its
  slot of the driver's table until the next write takes it, and the buffer
  with it. Written behind the stream, as before, the send was detached, and
  the driver copied the operation, 168 bytes with its slot's vtable, into
  the slot, out again when it completed and once more to finish it: a tenth
  of the C library's copying in the profile, more than the response itself.
  The pool's reader keeps the lease it reads from and the bundle's own
  iterator rather than a deque of leases, and a bundle of one buffer is made
  without collecting an empty vector. Together they take 330 instructions
  and some 200 cycles off the 8,450 instructions and 3,050 cycles a request
  took in user space, a percent of the request; seven runs of each binary in
  turns put the pool at 187k against 186k before, and the connections with
  buffers of their own at 177k against 176k, within the rows' noise.

What is left: at 16 connections a turn of the ring delivers 16 completions,
as `epoll_wait` returns 14 events, so what a turn costs is spread as thin
under both, and the kernel does the same for each request bar how the server
learns of it. ruio's CPU goes where tokio's does except for io_uring's own
share, some 900 cycles a request: the deferred work that runs a receive when
its socket wakes, and the poll bookkeeping around it, against epoll's
readiness list and the system calls' entry and exit, which come to more
under tokio. Yet the kernel takes 500 cycles a request more under ruio, in
fewer instructions, and the processor's counters put the difference in
cache lines taken from another core's cache: 49 a request under ruio to 45
under tokio, each worth a couple of hundred cycles on this host. The
multishot receive's request holds the deferred work's list node, the poll's
reference count and its stashed result, which the client's CPU writes when
the socket wakes and the server's CPU then reads, where epoll's callback
writes its entry's link into the ready list and little else; the two
functions that first touch the request, `llist_reverse_order` and
`io_poll_check_events`, take 580 cycles a request between them. The adapters
cannot reach that: it is the price of a wake-up through io_uring's poll.

### HTTP/2

`ruio-bench http2` runs hyper serving HTTP/2 on one CPU as the HTTP/1.1
benchmark does, the connections HTTP/2 from the start: on ruio through
`Compat`, which has hyper's traits, with `ruio_compat::Executor` running
each stream as a task of the core, each connection receiving into a buffer
of its own or into a pool; and on tokio's current-thread runtime through
hyper-util's `TokioIo` and `TokioExecutor`. The load generator is hyper's
HTTP/2 client on tokio's multi-threaded runtime, each connection keeping 32
streams going at once, each a GET and its response again and again, every
response checked. The pool has a buffer per connection and one more per
eight of its streams, as a connection receives its streams' requests in
bursts: with 256 connections, 1024 buffers put the pool's 99th percentile
at 28 ms where 256, which ran dry under the bursts, put it at 58. Requests
per second and 99th percentile, medians of three runs of 2 s taken in
turns, on the host of the other measurements:

| Connections | tokio | ruio | ruio, pool | p99 tokio (µs) | p99 ruio (µs) | p99 ruio, pool (µs) |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 86k | 85k (0.99×) | 86k (1.00×) | 528 | 465 | 468 |
| 16 | 327k | 321k (0.98×) | 324k (0.99×) | 1957 | 1772 | 1837 |
| 256 | 304k | 300k (0.99×) | 301k (0.99×) | 30635 | 28262 | 28197 |

hyper on ruio is level with hyper on tokio in throughput, within the runs'
noise, with a tail 6% to 12% shorter. HTTP/2 batches its streams' frames
into fewer reads and writes than HTTP/1.1 takes for as many requests, so
the adapters' copies and the ring's requests are spread over more requests
each, and what is left is h2's framing and HPACK, the same under both
runtimes, and the kernel's work on the sockets: the runtime's share is
small, and the executor's, a spawn and a join a stream, smaller. The pool
buys nothing here, as a read already brings a batch of frames in.

### The runtime itself

The benchmarks above measure the runtime together with the kernel's work on
sockets and files, which takes most of the time, so a change to the
runtime's own paths shows in them only faintly. `ruio-bench micro` measures
those paths on their own: each is a loop of one small step, run on one CPU
for a second, and the result is steps per second, on ruio and, where tokio
has the same thing, on its current-thread runtime, the runtimes taking turns.
`nop 1` is a task awaiting no-ops one at a time, each a turn of the loop:
queue, enter the kernel and wait, deliver, wake, run. `nop 64` is 64 such
tasks, so that a turn delivers a batch. `spawn` spawns a task that does
nothing and awaits it; `yield` yields to the scheduler; `channel` sends a
value to another task through a bounded channel and gets one back, and
`local channel` does the same through the channels for one thread;
`remote` sends one to a thread of its own, which sends one back through
the runtime's channel, so the task is woken from outside and the ring
parked and unparked; `timer` arms a timer by polling a sleep once and drops
it;
`sleep` is a thousand tasks each sleeping a millisecond at a time, bound by
the millisecond; `mutex` locks and unlocks an uncontended async mutex.
Steps per second, medians of three runs, before and after the second
performance pass, on the Xeon Platinum 8488C with Linux 7.0:

| Step | tokio | ruio before | ruio after |
|---|---:|---:|---:|
| nop 1 | | 3.37M | 3.95M (1.17×) |
| nop 64 | | 14.1M | 17.9M (1.27×) |
| spawn | 2.2M | 6.7M | 9.1M (1.36×) |
| yield | 3.8M | 21.4M | 25.9M (1.21×) |
| channel | 2.0M | 5.8M | 6.3M (1.09×) |
| remote | 189k | 194k | 199k (1.03×) |
| timer | 3.1M | 10.7M | 10.7M (1.00×) |
| sleep | 460k | 500k | 500k (1.00×) |
| mutex | 24.8M | 29.4M | 28.3M (0.96×) |

What the pass changed, in order of effect:

- **Local references.** Every operation a task awaited cost two locked
  instructions on the task's own thread, the driver cloning the waker into
  its table and the scheduler dropping the run queue's reference after the
  run, and a wake by reference from a task's own poll, as yielding does,
  cloned and dropped once more: with 64 no-ops in flight these were a third
  of the user-space time. The task's references from its own thread are now
  counted in a plain cell, and the driver holds the executor's wakers by
  one of them (see [Executor](#executor)): `nop 64` gained a fifth,
  `spawn` and `yield` as much.
- **The park.** A park took four locked instructions before its system
  call, cloning and dropping the `Arc` of the unpark state, which lived
  behind the driver's cell, and a compare-and-exchange and a swap for the
  park's beginning and end; in the profile of `nop 1` most of the cycles of
  the park sat on them. The state lives beside the cell now, and the park
  swaps it once and stores it back: one locked instruction, which `nop 1`
  shows.
- **The table.** The table built each new slot's state on the caller's
  stack and copied all 64 bytes into the slot, where the copy stalled behind
  the smaller stores that built it, ran drop glue for states that own
  nothing, and moved an operation's state out and back in to find out that
  it had not completed; a turn of the ring swapped the flag of the slots
  other threads ask it to close, and every pass of `block_on` swapped the
  main future's flag. All of these go: a few percent each of `nop 64`.
- **Detached operations.** A write behind allocated for the operation it
  detached, and freed it when the send completed; it now goes straight into
  an orphaned slot, inline. The echo server with 16 connections allocates
  nothing per echo where it allocated once, and the adapter's flush, which
  registered a noop waker and allocated for it, asks without registering.

The `mutex` row is within the host's noise, the two runs before the pass
differing by as much between themselves. In the echo benchmark these show
as a percent or two where the server is busy, in the random reads (see
[Random reads with direct I/O](#random-reads-with-direct-io)) as the
user-space share of each read, and in the spin as the turn of the loop that
a spinning thread makes for every echo.

The third pass began with what the runtime's own costs were made of
between its crates. Nothing in the workspace was marked `#[inline]` and
nothing builds it with link-time optimization, so every non-generic
function of the driver's that an operation touches was a call that the
executor, and the futures compiled in the user's crate, could not inline:
the same code built with fat LTO and one codegen unit ran these loops 7%
to 16% faster. Before and after the third pass, medians of five runs taken
in turns, on the Xeon Platinum 8488C with Linux 7.0, with tokio's
current-thread runtime for reference:

| Step | tokio | ruio before | ruio after |
|---|---:|---:|---:|
| nop 1 | | 4.06M | 4.51M (1.11×) |
| nop 64 | | 17.6M | 20.4M (1.16×) |
| spawn | 2.2M | 9.1M | 15.2M (1.67×) |
| yield | 3.8M | 25.6M | 63.9M (2.50×) |
| channel | 2.0M | 6.4M | 8.1M (1.27×) |
| remote | 186k | 196k | 196k (1.00×) |
| timer | 3.1M | 10.7M | 11.0M (1.03×) |
| sleep | 455k | 500k | 500k (1.00×) |
| mutex | 24.8M | 28.8M | 53.0M (1.85×) |

What the pass changed, in order of effect:

- **One borrow a turn.** A turn of the ring borrowed the driver's state
  five times and moved six vectors out and back whether or not anything
  was in them, and the scheduler borrowed the state three times more a
  pass, for the wake timer. A turn borrows it once now, and the timer's
  state is in cells beside it. Reaping reads the completion queue's tail
  once, the submission queue's head is read once an entry into the kernel
  rather than twice an operation, and a completion hands the driver's
  reference to its task straight to the run queue: `yield`, whose step is
  a turn, 1.56×, `spawn` 1.21×, `nop 1` 1.12×.
- **The semaphore's free permits in an atomic.** An uncontended lock and
  unlock of a `Mutex` took the semaphore's standard mutex twice, four
  locked instructions, and takes two compare-and-exchanges now: `mutex`
  1.60×.
- **The main future's waker.** The future given to `block_on` had an
  `Arc` waker of its own, which the driver could not tell from any other:
  every operation it awaited cloned and dropped it, and every wake stored
  a flag with a full barrier, which the loop took with a swap, four locked
  instructions for an operation and two for a wake. It has a task's
  header now: `yield` 1.29×, `spawn` 1.08×.
- **A task's atomics, and the executor's inlining.** A task awaiting
  another's handle is held by a local reference, the share goes without a
  read-modify-write when it is the last reference, and the executor's hot
  paths are marked `#[inline]`: `spawn` 1.30×, `yield` 1.19×, `mutex`
  1.12×.
- **The driver's inlining.** The driver's small functions on the paths of
  an operation, a stream and a lease, marked `#[inline]`: `nop 64` 1.13×
  and `nop 1` 1.05×, as much as the LTO build gave them.
- **Timers without a clone of the runtime.** Arming and disarming a sleep
  reached the runtime by cloning its `Rc`, under a borrow, and now by the
  thread's pointer to it: `timer` 1.06×.
- **Parks out of iowait.** Every park was counted as waiting for a disk.
  The echo server with one connection showed CPU 0 waiting for I/O half
  its time, and shows none now; its round trips are within the runs'
  noise.

The benchmarks that the kernel dominates move by as much as the
runtime's share of them allows, and none moved back. Medians of five runs
taken in turns, before and after the pass: the echo benchmark with one
connection and 64 B messages 47.5k and 47.4k round trips a second, with
16 connections 205k and 206k, with 256 and 1 KiB messages 197k and 197k,
and with 1,024 and 16 KiB messages 152k and 152k; hyper, receiving into a
pool, 45.0k and 45.1k requests a second with one connection, 182k and
183k with 16, its 99th percentile 123 µs and 118, and 177k and 179k with
256.

The pass closed a hole that safe code could reach, too. Every task's
wakers share one vtable, which is how the driver tells them, and a task's
waker sent to another thread and used there to poll an operation of that
thread's ring made the driver count references to the task from the
wrong thread. The executor's retain hook now counts one only for a task
of the runtime running on the thread, which costs `nop 64` at most a
percent and a half. And a run, and `block_on`, clear a remote wake's flag
with a swap rather than a store, which on x86 was an `xchg` already, but
which the memory model needs for the poll to see what every waker that
found the flag set woke it for.

Measured and not adopted: putting a task's small fields before its
future rather than after made no difference, and inlining the release of
the share into every drop of a local reference only moved code about, as
did leaving the executor's inlining out of either half. Reaching the
runtime without a clone of its `Rc` for `spawn` and the driver measured
within the runs' noise, and the code does so anyway, as the sleeps and
the wakes do.

The fourth pass took up four costs the third left. Before and after it,
medians of five runs taken in turns, on a host busier than for the
third's, with tokio's current-thread runtime for reference:

| Step | tokio | ruio before | ruio after |
|---|---:|---:|---:|
| nop 1 | | 4.54M | 4.38M (0.97×) |
| nop 64 | | 20.6M | 20.3M (0.98×) |
| spawn | 2.2M | 15.3M | 17.7M (1.16×) |
| yield | 3.9M | 59.8M | 63.1M (1.06×) |
| channel | 1.7M | 8.1M | 10.8M (1.33×) |
| remote | 184k | 193k | 191k (0.99×) |
| timer | 3.0M | 11.0M | 11.0M (1.00×) |
| sleep | 464k | 500k | 500k (1.00×) |
| mutex | 20.0M | 53.0M | 53.0M (1.00×) |

- **A spawn without an atomic reference.** A task held an `Arc` of its
  scheduler's shared part, which its wakes from other threads reach,
  cloned as it was spawned and dropped as it was freed: the last two
  locked instructions of a spawn and its join on the task's thread. It
  holds the part by a count of the runtime's thread now, and by an atomic
  reference of its own only from when it may be freed on another thread:
  `spawn` 1.16×.
- **Channels without a lock.** In a ping-pong between two tasks, each
  value's way took the channel's standard mutex three times, for the send,
  for the receive that found nothing and kept its waker, and for the one
  that took the value, six locked instructions; and the receive cloned its
  waker into the channel, which the send took out and woke by value, two
  more. The values wait in a ring of stamped slots now, which a send
  claims with one compare-and-exchange and the receiver frees with one
  store, and the receiver's waker stays registered and is woken by
  reference: `channel` 1.33×. A wake from another thread, which `remote`
  measures, costs what it did.

`nop 1` and `nop 64` read 2% to 3% fewer steps a second after the pass,
with the same instructions per step, about 905 for `nop 1`, in more
cycles: the channels' change adds no code to their path, and with the
spawn's change alone they read as before, so it is where the code was
placed. The network benchmarks were not run again: their servers spawn a
task per connection rather than per message, and send nothing through a
channel; `Handle::spawn`, from another thread, is what hands its output
back through a `oneshot`.

Measured and not adopted:

- **Completions held back.** An entry into the kernel runs at most
  `max(20, min_complete)` items of deferred completion work in each of
  its two halves, and under load the echo server settled at 80
  completions an entry, with 256 connections and with 1,024. The kernel
  counts the completions an entry waits for from the head it was given,
  so a ring that keeps the slots of the completions it read until its
  next entry, and asks that entry for that many more, waits no longer but
  has the kernel run more of the work. It did, 115 and 124 completions an
  entry, but the benchmark made 5% and 13% fewer round trips, with a 99th
  percentile 1.6 and 2.1 times as long, whether a quarter of the
  completion queue was held back or 64 slots of it.
- **Other table slots.** A slot of the operation table is 184 bytes,
  most of it room for an orphaned operation, which every operation's poll
  and completion reach past. Slots twice the size left the echo benchmark
  at 1,024 and 10,000 connections within 1%, so their size costs nothing
  that the table's footprint shows, and slots with room for 48 bytes of
  an orphan rather than 160 did no better on the driver's own loops: the
  larger and the smaller both read 3% fewer `nop 1` steps a second than
  slots of this size.

The fifth pass took up the timers, the spawn's allocation, and channels
for one thread, and the echo benchmark's one connection with 64 KiB
messages (see [TCP echo](#tcp-echo)). Before and after it, medians of
five runs taken in turns, on a quiet host, with tokio's current-thread
runtime for reference:

| Step | tokio | ruio before | ruio after |
|---|---:|---:|---:|
| nop 1 | | 4.40M | 4.40M (1.00×) |
| nop 64 | | 20.5M | 20.6M (1.00×) |
| spawn | 2.2M | 17.6M | 19.2M (1.09×) |
| yield | 3.8M | 63.2M | 61.2M (0.97×) |
| channel | 2.0M | 10.8M | 10.7M (1.00×) |
| local channel | | | 18.6M |
| remote | 189k | 188k | 195k (1.04×) |
| timer | 3.1M | 11.0M | 16.5M (1.50×) |
| sleep | 456k | 500k | 500k (1.00×) |
| mutex | 25.0M | 53.0M | 53.0M (1.00×) |

- **Timers without atomic operations.** Arming a sleep and dropping it
  took four atomic operations and two readings of the clock: the wheel
  cloned the task's waker and dropped it, the sleep cloned the `Arc` of
  its runtime's shared part and dropped it, and each poll read the clock
  after the sleep had read it to set its deadline. The wheel holds a task
  by a local reference, the sleep names its runtime by address and id and
  finds it again through a registry of live runtimes only when dropped
  away from its thread, and a poll takes the clock as the pass read it:
  `timer` 1.50×, of which the local references give 1.03×.
- **A task's memory kept.** malloc and free were a sixteenth of a spawn
  and its join in the profile, and the traffic they cause more; the
  scheduler keeps the memory of the tasks freed on its thread, by layout,
  for its spawns: `spawn` 1.09×. In the scheduler itself the cache's 200
  bytes moved the fields every pass reads across cache lines and cost the
  no-op loops 7%, so it is boxed.
- **Channels for one thread.** The cross-thread channels' send takes two
  locked instructions, to claim its slot and to see whether the receiver
  waits, and that is the floor: between a store and a load that another
  thread may reorder stands a barrier, which costs what a locked
  instruction does, so a send that skipped the compare-and-exchange when
  nobody waits would need a fence in its place. `sync::local` has the
  same channels for the tasks of one thread, on `Rc` and cells, with the
  receiver's waker kept registered and woken by reference: `local
  channel` makes 1.69× the round trips of `channel`, and 9.2× tokio's
  channel's.
- **A large message's last buffer.** A receive asked for a buffer less
  than its messages take gets the kernel to hand over all but the last
  as soon as they have arrived, so the server echoes them while the
  kernel copies the rest: one connection with 64 KiB messages 1.17× tokio,
  from 0.96×, its 99th percentile 57 µs from 66, and the rows with small
  messages within a point of what they were.

Two things were looked at and left. Waking rings with `MSG_RING` rather
than the eventfd had been measured in the second pass and lost across
physical cores (see [Kernel features](#kernel-features)); and asking for
the whole of a large message per receive, which the second pass had made
an option, measured within the host's noise either way and gave way to
the ask of a buffer less. `yield` reads 3% fewer steps a second after the
pass with the same instructions per step, as the no-op loops did after the
fourth: where the code was placed, which this pass did not pursue.

The primitives that `sync` and `time` gained after the sixth pass, an
unbounded channel, across cores and for one thread, broadcast and watch
channels, a barrier and a cancellation token (see [Executor](#executor)),
were measured as they came, on the same host, medians of five runs taken
in turns, with tokio's current-thread runtime for reference and
tokio-util's token for `cancel`, and `channel` and `local channel` as
they read in the same runs. `unbounded channel` and `local unbounded
channel` are `channel` and `local channel` through the unbounded ones;
`broadcast` is a value to another task and one back through broadcast
channels with one receiver each, and `watch` through watch channels, each
way a send and a wait for the change; `barrier` is two tasks meeting at a
barrier again and again; and `cancel` arms a wait for a token's
cancellation by polling it once and drops it, as a loop selecting between
a token and its work does with every turn:

| Step | tokio | ruio |
|---|---:|---:|
| channel | 2.06M | 10.9M (5.29×) |
| local channel | | 17.6M |
| unbounded channel | 2.33M | 11.0M (4.71×) |
| local unbounded channel | | 23.3M |
| broadcast | 1.90M | 5.80M (3.05×) |
| watch | 1.29M | 5.16M (3.99×) |
| barrier | 2.15M | 13.5M (6.28×) |
| cancel | 11.1M | 25.1M (2.27×) |

- **The unbounded channel** makes the round trips of the bounded one: a
  send claims its position with one atomic add and publishes its value
  with one more, where the bounded send claims a slot with a
  compare-and-exchange, and the receiver reads a value with one load in
  either; the list of blocks, recycled, allocates nothing in a steady
  state, as the ring does not. The one for one thread makes 1.33× the
  round trips of the bounded local channel, having no room to check and
  no senders to wake for it.
- **Broadcast and watch** pay for what they carry. A broadcast round trip
  takes the tail's lock for each send and the slot's lock twice, for the
  write and the read, where the bounded channel takes none, and makes
  half its round trips; a watch round trip takes the value's write lock
  for each send and its read lock for each look, and the wait for the
  change costs one load. Both still make three to four times tokio's.
- **The barrier** costs each round the leader's lock and the other
  task's one load, and a wake and a run each way: 6.28× tokio's, whose
  barrier waits on a watch channel behind a mutex.
- **The token's wait** clones the waker, takes the waiters' lock to
  register and again to leave, and allocates nothing after the first:
  25.1M arms and drops a second, from 14.8M with the wakers in a
  `BTreeMap`, whose one node was allocated and freed each time, and the
  waiters' bit of the state set as the first registered and cleared as
  the last left, two atomic operations a wait that the bit, set once and
  left set, spares, at the price of one lock for the one cancellation of
  a token that has been waited on.

`join set`, added with the `JoinSet`, spawns a task that does nothing into
a set and takes its output from it, as `spawn` spawns the task and awaits
its handle; medians of five runs taken in turns: `spawn` 19.3M a second on
ruio and 2.24M on tokio, `join set` 16.9M and 1.65M. The set costs ruio
13% of a spawn, the reporter around the future, the push of the output and
the wake, and the pop and the slab's bookkeeping as the output is taken,
and tokio 26% of its; ruio's set runs 10.2× tokio's.

`blocking`, added with the blocking pool, runs a closure that does nothing
through `spawn_blocking` and awaits it: a job handed to a thread of the
pool, and the task woken from it, each a wake through the kernel when the
other side waits; `blocking spin` runs the same on a pool of one thread
that spins for its next job, pinned to another core, and a runtime that
spins before it parks. Medians of five runs taken in turns: `blocking` 409k
round trips a second on ruio and 141k on tokio, 2.9×, and `blocking spin`
858k, a round trip of 1.2 µs with no system call on the path; `remote`,
which sends a value to a thread through a standard channel and gets one
back through the runtime's, read 196k in the same runs. tokio's round trip
hands the job to its pool through a mutex and a condition variable as
ruio's does, and pays a task cell of its own for each job, and its
wake-ups for the completion go through its atomically counted waker and
the runtime's driver, where ruio's job is one allocation handed over
through one word, and the completion wakes the task through the remote
queue and the eventfd, as any wake from another thread.

`cargo bench -p ruio-executor --bench blocking_queue` times a short job
on a warm pool capped at two threads, with spinning off. The probe counts
newlines in 1 KiB. The competing scan counts them in the same 8 MiB of
memory whether it uses one worker or two workers scanning disjoint halves.
The probe is submitted as the scan workers leave a barrier: an arrival
at the start of a scan, not a random arrival during one. The task awaiting
the probe records its resume time before joining any scan shards.

Submit → start includes submission and thread scheduling up to closure
entry. The body is timed on the worker; finish → resume runs from just
before the closure returns until the awaiting task next runs with its
result. At a `read_file`, code search or SQLite call site, time spent
reading, parsing or waiting on a database lock **inside** the closure
belongs in the body, not in the pool wait. This benchmark does no file
or database I/O.

Linux 7.0, io_uring, Xeon Platinum 8488C, Rust 1.97.1, with
`taskset -c 32,34,36`: median of five runs' p50 / p99. Each case has 32
warmups and 1,024 attempts per run. If any scan shard finished
before submission, the probe missed the intended load and is excluded
(79 two-worker and 106 one-worker misses out of 5,120 arrivals each).
Whole scan is wall time from the first shard's entry to the last exit.

| Scan workers | Submit → start (µs) | Probe body (µs) | Finish → resume (µs) | Whole scan (ms) |
|---|---:|---:|---:|---:|
| None | 2.72 / 2.97 | 0.46 / 0.48 | 3.17 / 3.41 | — |
| Both | 1,428 / 1,688 | 0.40 / 0.53 | 7.39 / 24.29 | 1.44 / 1.99 |
| One | 3.99 / 6.54 | 0.51 / 0.59 | 3.54 / 5.43 | 2.86 / 3.10 |

Leaving a worker free traded scan completion time for short-job latency.
It did not guarantee a deadline: in one of the five runs with a worker
free, submit-to-start p99 was still 3.23 ms. Where interactive jobs share
the pool with scans, limit scan concurrency before submitting the scans,
not by shrinking the whole pool or waiting for a permit on a pool thread.
If a permit limits outstanding scans, hold it in the closure: dropping the
awaiting handle does not stop a running scan.

The `memchr` cases change only the 8 MiB scan body. Rather than summing the
matches with a slice iterator, `memchr::memchr_iter(b'\n', bytes).count()`
uses a specialized byte counter. The benchmark checks that both return the
same count. The 1 KiB probe keeps its original body in every case.

Five more runs with the same command and CPU set, measuring both counters in
each invocation (median p50 / p99). The last column counts probes submitted
before any shard finished, out of 5,120 attempts per row:

| Scan workers | Counter | Whole scan (ms) | Probe submit → start (µs) | Probes retained |
|---|---|---:|---:|---:|
| Both | Iterator | 1.558 / 3.416 | 1,549 / 1,710 | 4,735 |
| Both | memchr | 0.148 / 0.157 | 142.65 / 150.26 | 4,786 |
| One | Iterator | 3.093 / 3.396 | 4.17 / 7.48 | 5,004 |
| One | memchr | 0.261 / 0.282 | 4.89 / 9.80 | 5,039 |

With a worker left free, the same scan finished 11.9× faster at p50.
With both workers occupied, finishing sooner also shortened the probe's wait.
The gain is in counting bytes in warm memory, not in the blocking pool;
it does not imply shorter file reads, parsing or SQLite queries.

`blocking_burst` measures the pool instead of the scan. When a batch
reserves every existing worker from the idle count, and needs at least
two, one condition-variable broadcast replaces a wake per worker. The
reservation is made under the queue lock; the wake is sent after unlocking.
A partial burst, or one arriving with a worker busy, spinning or already
notified, does not broadcast. Workers still dequeue one job at a time in
FIFO order.

`taskset -c 24-40 cargo bench -p ruio-executor --bench blocking_burst`,
Linux 7.0, io_uring, Xeon Platinum 8488C: median p50 / p99 in µs from
eight interleaved runs per build. The pool is warm, spin is off and the
submitter waits 250 µs between bursts. Each job timestamps entry before
meeting its peers at a barrier, so the last start measures dispatch to
distinct workers, not one worker draining no-ops. Submit is time inside
`spawn_batch`, including preparing the jobs.

| Jobs / workers | Submit, individual wakes | Submit, group if full | Last start, individual wakes | Last start, group if full |
|---|---:|---:|---:|---:|
| 1 / 4 | 1.15 / 1.80 | 1.17 / 1.83 | 3.86 / 7.02 | 3.87 / 7.07 |
| 2 / 4 | 1.81 / 2.53 | 1.84 / 2.54 | 4.24 / 7.82 | 4.25 / 7.71 |
| 4 / 4 | 3.26 / 4.41 | 2.51 / 3.67 | 5.58 / 9.49 | 4.87 / 8.86 |
| 1 / 16 | 1.06 / 1.43 | 1.06 / 1.40 | 4.02 / 6.79 | 4.02 / 6.91 |
| 8 / 16 | 6.22 / 7.61 | 6.26 / 7.73 | 8.71 / 12.65 | 8.88 / 13.13 |
| 16 / 16 | 12.60 / 15.73 | 8.26 / 10.82 | 15.19 / 20.57 | 10.99 / 15.75 |

This reduces the cost of waking a group, not the wait behind a running
closure. With no barrier or quiet interval, submitting and joining batches
of 128 no-ops gave 3.83M → 3.69M jobs/s with four workers and 2.52M →
2.66M with sixteen: not a uniform throughput gain.

`read dir`, added as the directory reads moved to the pool, lists a
directory of a thousand empty files: opened through the ring, its entries
read in batches on the blocking pool and every entry taken, against
`tokio::fs::read_dir`. `resolve` resolves `("127.0.0.1", 80)` through
`lookup_host`, which parses it, so the step costs no lookup and no pool on
either runtime and guards the literal path. Medians of five runs taken in
turns: `read dir` 6k listings a second on ruio and 3k on tokio, 2.4×, and
`resolve` 27M against 21M. A listing on ruio is some 170 µs, of which the
kernel's `getdents64` of the thousand entries is 114, measured apart with
the bare system calls, and taking the thousand entries, an `OsString` and a
reference to the directory each, most of the rest; tokio's reader spawns a
job for every 32 entries and allocates each entry twice. At ten thousand
entries, ten batches, ruio lists in 1.54 ms where the synchronous
`std::fs::read_dir` takes 1.92 and the bare system calls 1.34: the pool
reads a batch while the task takes the entries of the one before, so the
task's work hides behind the kernel's.

`copy`, `splice` and `sendfile`, added with the io module, relay a stream:
a task writes 64 KiB chunks into one connection as fast as it takes them, a
relay task moves them into another, with `io::copy` or with `io::splice`,
and the sink reads them out a chunk at a time, a step being a chunk out,
against tokio's `io::copy`; `sendfile` splices a cached megabyte file into
a connection that a thread on another CPU drains, as a server sends a
file, against tokio's `io::copy` from its `File`, which reads it on tokio's
blocking pool. Medians of five runs taken in turns: `copy` 60k chunks a
second on ruio, 3.9 GB/s, against 43k; `splice` 84k, 5.5 GB/s; `sendfile`
13k megabytes a second, 13.6 GB/s, against 1k. The relay's own reads and
writes are what `splice` saves: the feeder's and the sink's copies on the
same thread, 64 KiB each way per chunk, set a ceiling near 100k, and
`splice` moves the relay's share of the work into the kernel's workers,
where `copy` adds two more copies of every byte on the thread. The file is
sent without any copy on the sending side: the kernel moves the file's
cached pages into the pipe and the pipe's into the socket, and the one copy
left, the sink's, is on its own core.

`readiness`, `readiness stream` and `signal`, added with `AsyncFd` and the
signal module, measure the paths onto the ring for what is not ruio's own.
`readiness` writes to an eventfd, waits for it to be readable through
`AsyncFd::readable`, one poll request a wait, and reads it, against tokio's
`AsyncFd`, whose guard's readiness is cleared after each read, as a driver
that read until `WouldBlock` would leave it, so that each of its waits is a
wait too; `readiness stream` does the same with the waits on one multishot
poll kept armed; `signal` raises a signal and waits for a listener to
receive it, ruio listening for `SIGUSR1` and tokio for `SIGUSR2`, so that
neither pays the other's handler. Medians of five runs taken in turns:
`readiness` 1.59M a second against 1.23M, `readiness stream` 1.68M, and
`signal` 420k against 314k. Each readiness step is three system calls on
either runtime, the write, the wait and the read, so both are near the
floor, and the ring's completion path is what ruio gains by; the stream
saves the request's preparation and the kernel's arming of a poll a wait,
some five per cent. A signal's round trip is the raise's own calls, its
signal frame and return, the handler's write and the wait, on either
runtime, and ruio's dispatch, one swap and one send, is a small part of it.

`sockopt`, `sockopt direct`, `write read`, `sockopt direct in turn` and
`sockopt direct batched`, added with the options through the ring, measure
what an option costs by each path. `sockopt` sets `TCP_NODELAY` on a plain
stream, on and off in turn, a `setsockopt(2)` on either runtime; `sockopt
direct` sets it on a direct descriptor, which only the ring can set an
option on. `write read` writes a byte to the peer and reads it back, on a
direct pair on ruio and a plain one on tokio, as the baseline the last two
add their option to: `sockopt direct in turn` sets the option, writes the
byte and reads it, each awaited before the next, and `sockopt direct
batched` polls the option and the write together, so that one submission
takes both to the kernel, as a loaded runtime's turn submits every task's
requests together; tokio's stream is plain, and its option a system call,
in both rows. Medians of five runs taken in turns: `sockopt` 5.85M a second
against 5.96M, `sockopt direct` 2.53M, `write read` 280k against 316k, 3.57
against 3.16 µs for a byte each way on one task, `sockopt direct in turn`
247k and `sockopt direct batched` 259k against 297k. Over the baseline, the
direct option costs 0.48 µs awaited alone and 0.29 batched, where tokio's
system call costs 0.21: batching saves the request its `io_uring_enter`,
and leaves the kernel's work on the option and the ring's bookkeeping of
the request. The measurement is why a plain descriptor's option stays a
system call: a system call is the cheaper path either way, and the ring is
for the descriptor that has no other. The byte's round trip on one task is
where ruio trails, at 0.88×: each of its two operations is queued, yielded
on, submitted and woken for, where tokio's two system calls return with
their result, a cost that a loaded runtime spreads over every task's
operations in a turn and a single task pays in full.

`stream next`, `drain` and `stream fold`, added with the `futures` feature,
measure the `Stream` implementations against the methods they forward to.
`stream next` is the `unbounded channel` round trip with both receivers
driven through futures-util's `StreamExt::next` rather than their own
`recv`, on ruio through the trait the feature gives its receivers and on
tokio through tokio-stream's `UnboundedReceiverStream`; `drain` sends a
thousand values into an unbounded channel and takes them out with `recv`
one after another, a step being the thousand; `stream fold` takes the same
thousand out through `take(1000).fold`, the combinators over the trait
against the loop over the method. Medians of five runs taken in turns:
`stream next` 11.10M round trips a second on ruio against `unbounded
channel`'s 10.86M, and 2.27M against 2.27M on tokio; `stream fold` 32k
thousands a second on ruio against `drain`'s 31k, 32M values a second, and
18k against 16k on tokio. The trait reads as the method does on both
runtimes, within the runs' noise: each implementation is one call the
compiler inlines, and the combinators add a counter and an accumulator to
the loop a program would write. ruio takes a value out of its unbounded
channel at twice tokio's rate, with or without the trait, and makes the
round trip at 4.9 times it.

`metadata`, `symlink`, `hard link`, `read link`, `fallocate` and `advise`,
added with the links and the file advice, measure the file system's
operations on names and status by the path each takes. `metadata` stats a
file by path, statx through the ring in an io-wq worker against tokio's
`stat` on its pool; `symlink` and `hard link` each make a link and remove
it, two operations a step, against tokio's two pool calls; `read link`
reads where a link points, on the pool of either runtime, as io_uring has
no operation for it; `fallocate` allocates 4 KiB of a file and punches the
hole back, two operations in io-wq workers, which tokio has no call for;
`advise` gives `POSIX_FADV_SEQUENTIAL`, which sets a mode on the file and
completes on the ring with no worker, so it shows the ring's bare round
trip beside the others. The files are on ext4, so the links and the
allocation do real journaled work. Medians of five runs taken in turns:
`metadata` 463k a second against 188k, 2.5×; `symlink` 95k pairs against
56k, 1.7×; `hard link` 133k against 78k, 1.7×; `read link` 283k against
193k, 1.5×; `fallocate` 128k pairs; `advise` 3.97M. A statx system call on
the thread would beat the ring for a cached inode, but blocks the thread
for a cold one, which the runtime must never do; the ring's hand-off to an
io-wq worker keeps the thread free and still makes 2.5 times the round
trips of tokio's hand-off to its pool. Where both runtimes use their pool,
`read link` runs at the pools' own ratio less the `readlink` call, which
is the same on both.

`spawn on`, `spawn on spin`, `abort on` and `join set on`, added as a spawn
from another thread became one task, run two cores, the runtime's CPU and
the one `remote` and `blocking spin` use, the first spawning onto the
second and the second serving it. `spawn on` spawns a task that does
nothing onto the second core and awaits it; `spawn on spin` does the same
with both cores spinning before they park; `abort on` spawns a task that
never finishes, aborts it through its `RemoteAbortHandle` and awaits the
cancellation; `join set on` spawns through a `JoinSet` and takes the output
from the set. tokio runs two current-thread runtimes on threads pinned the
same way, the one spawning onto the other through its `Handle` and its
`JoinSet::spawn_on`, and has no spin. Medians of five runs taken in turns:
`spawn on` 184k round trips a second on ruio and 166k on tokio, 1.11×,
`abort on` 181k and 167k, `join set on` 176k and 155k, 1.13×, and `spawn
on spin` between 830k and 940k across sets of runs, a round trip of 1.1 to
1.2 µs with no system call on the path; `remote` read 189k against 185k in
the same runs. The same rows built against the executor before the change
read 166k, 171k and 580k to 625k. With both cores parking, a step is an
eventfd written and an `io_uring_enter` returned on each side, wakes
through the kernel that take most of the 5.4 µs of a round trip and that
no runtime's user space can shorten, so the two runtimes are within 10%
there, as they are on `remote`; with both spinning, the user-space work of
a round trip, which is what the task's design changes, went from 1.7 µs to
1.2. The rows name their two CPUs rather than take them from `Cores::all`,
which inside the benchmark gives only the CPU its main thread is pinned
to: a first version did, ran both cores on one CPU without knowing, and
read 10k a second, the two threads taking the CPU in turns of the spin
budget.

`taskset -c 34,36 cargo bench -p ruio-executor --bench cross_worker`
splits a `Handle::spawn` round trip at the remote task's only poll.
The first leg starts just before spawn; the second ends when the
ordinary task awaiting the handle resumes. An idle worker is free to
park. A busy worker has one other task doing 16 spin hints per yield.
Runtime startup and the first 1,024 handoffs are outside the samples.

On Linux 7.0, io_uring, Xeon Platinum 8488C, these are microseconds
(p50 / p99), comparing a fixed 64-poll budget with the shorter turns
after a handoff. Each column takes the median of four invocations per
build, interleaved ABBA then BAAB, with 32,768 handoffs per case:

| Busy worker | Submit → poll, fixed | Submit → poll, adaptive | Poll → joined, fixed | Poll → joined, adaptive |
|---|---:|---:|---:|---:|
| Neither | 2.70 / 2.97 | 2.69 / 2.98 | 2.89 / 3.15 | 2.78 / 3.06 |
| Target | 8.15 / 8.79 | 2.00 / 2.07 | 2.82 / 10.38 | 2.72 / 2.89 |
| Waiter | 2.58 / 14.17 | 2.51 / 2.73 | 8.43 / 9.25 | 2.27 / 2.52 |
| Both | 5.64 / 10.48 | 1.89 / 3.17 | 5.83 / 10.75 | 1.93 / 3.27 |

The gain is in repeated handoffs. A first arrival can still wait out a
full turn, and the scheduler cannot preempt a long poll. The local
`task yield 1`, `task yield 64`, `task handoff` and `local channel` micro
rates on CPU 32 changed by −1.6% to +2.8%. Fan-in is a different trade:
with four producers on CPUs 25–28 each issuing 64 tasks to CPU 24 and
waiting for all to run before sending again, wake throughput went from
2.67 to 2.53 million/s and spawn throughput from 2.16 to 2.29 million/s.
For a single producer the p99 time just to issue 64 wakes rose from
5.35 to 8.52 µs in that set and from 4.75 to 4.98 µs in a repeat.

`recv from`, `recv from stream`, `datagrams in`, `datagrams in stream` and
`datagrams in without senders`, added with `recv_from_stream`, measure
datagrams. `recv from` sends a 64-byte datagram from a client to an echo
task on the same runtime, which takes it with `recv_from`, a request a
datagram, and sends it back with `send_to`, and receives the echo; `recv
from stream` has the echo task take its datagrams and their senders from
`recv_from_stream`, both against tokio's echo through its `recv_from` and
`send_to`. The other three time how fast one socket takes datagrams in: a
thread on another core fills the socket's receive buffer with 128
datagrams of 64 bytes in one `sendmmsg(2)`, and the runtime takes them,
again and again, only the taking timed, with `recv_from` in `datagrams
in`, from `recv_from_stream` in `datagrams in stream`, and from
`recv_stream`, which leaves the senders out, in `datagrams in without
senders`, against tokio's `recv_from`, and its `recv` in the last. Medians
of five runs taken in turns: `recv from` 206k round trips a second against
163k, and `recv from stream` 201k against 164k; `datagrams in` 534k
datagrams a second against 751k, `datagrams in stream` 936k against 754k,
1.24×, and `datagrams in without senders` 968k against 858k. A datagram
taken from the stream costs 1.07 µs, most of it the kernel's: profiled,
the drain spends its time in `udp_recvmsg`, in the copy out of an skb that
another core wrote and in the deferred free of the skb back to that core,
as datagrams from a network card whose interrupts another core serves
would, and ruio's own work in user space is about an eighth of it. tokio
pays the same and a system call a datagram, and ruio's `recv_from` an
entry into the kernel a datagram and a request whose header and iovec the
kernel copies in, neither of which the stream pays; its addresses cost 3%
over `recv_stream`'s none, where tokio's `recv_from` costs 14% over its
`recv`. A first version flooded the socket from threads that sent as fast
as they could, and measured the senders until there were eight, and from
then on eight cores contending for one socket's queue. The round trips
read the same through either receive: the kernel's sends and receives on
the loopback, its conntrack and AppArmor hooks included, are most of
their time.

`portable nop 1`, `portable nop 64`, `read file`, `write file`, `spawn
wait`, `spawn output` and `child pipes`, added with portable operations and
child processes, measure those. The first two run `nop 1`'s and `nop 64`'s
loops with each no-op a `PortableOp`. `read file` reads a 4 KiB file whole
by path, and `write file` writes 4 KiB to one, emptied each time, on tmpfs:
ext4 writes back a file emptied and written again as it closes, which took
a millisecond on either runtime and was all the row measured on the host's
disk. `spawn wait` spawns `/bin/true` and waits for it, `spawn output`
spawns `/bin/echo` and collects its output, and `child pipes` writes 64
bytes to a `cat` that runs the whole time and reads them back, against
`tokio::fs` and `tokio::process`; the children inherit the runtime's CPU on
either runtime. Medians of five runs taken in turns, with other work
loading the host (a load average of 84 on its 96 CPUs):

| Step | tokio | ruio |
|---|---:|---:|
| nop 1 | | 3.24M |
| portable nop 1 | | 3.18M |
| nop 64 | | 13.98M |
| portable nop 64 | | 12.70M |
| metadata | 133k | 319k (2.40×) |
| read file | 107k | 300k (2.79×) |
| write file | 96k | 108k (1.13×) |
| spawn wait | 1k | 1k (1.01×) |
| spawn output | 1k | 1k (1.00×) |
| child pipes | 273k | 273k (1.00×) |

With 64 in flight a portable no-op costs some 7 ns more than an `Op`'s, and
with one as much as the noise. `metadata`, a portable operation now, reads
2.40× tokio's, where it read 2.5× through an `Op` on a quieter host. `child
pipes` read 0.85× tokio's when the pipes were read and written through the
ring; [Processes](#processes) has what its profile showed.

`spawn session`, added with the children ruio spawns itself, is `spawn
wait` with a child that leads a session, in a process with 256 MiB mapped,
as one that runs its tools so has: ruio's by its own clone, tokio's with a
`pre_exec` hook that calls `setsid`, for which the standard library forks.
Medians of five runs taken in turns, on an idle core:

| Step | tokio | ruio |
|---|---:|---:|
| spawn wait | 3k | 3k (1.01×) |
| spawn session | 198 | 2k (12.15×) |

The fork copies the page tables of all that is mapped, and its spawn and
wait take 5.1 ms, where the clone's take 0.4 ms and those of a child that
leads no session 0.3 ms; [Processes](#processes) has the spawn alone.

`select ready`, `select recv`, the two `select` round trips, `join ready`,
`try join ready` and the `task local` rows, added with the macros, set
each against tokio's, over its own runtime's channels and cancellation
token. `select ready` and `join ready` are the macros alone, over futures
that are ready when first polled; `select recv` takes a message that is
there from a channel, with a token's cancellation as the branch after it.
The round trips are `unbounded channel` with that select in the echo
task, which has to wait for each message: `select round trip` makes the
token's wait anew each time round, and `select kept round trip` pins it
outside the loop and selects on a reference to it. `task local poll`
polls a scope whose future reads the value, of 8 bytes and of 128, and
`task local read` reads one inside a scope. Medians of five runs taken
in turns, on an idle core of a Xeon 8488C:

| Step | tokio | ruio |
|---|---:|---:|
| unbounded channel | 2.10M | 7.52M (3.58×) |
| select ready | 74.36M | 123.33M (1.66×) |
| select recv | 11.37M | 26.09M (2.29×) |
| select round trip | 1.74M | 5.85M (3.37×) |
| select kept round trip | 1.89M | 7.38M (3.91×) |
| join ready | 63.85M | 105.34M (1.65×) |
| try join ready | 51.91M | 99.52M (1.92×) |
| task local poll | 199.57M | 451.52M (2.26×) |
| task local poll 128 | 62.98M | 431.20M (6.85×) |
| task local read | 604.91M | 1072.87M (1.77×) |

A step of `select ready` and `join ready` is mostly the timing loop's
own. In a loop of nothing else, a select of two futures whose first is
ready takes 1.9 ns against 12.5 for tokio's, which draws a random branch
to begin with, and a join of three ready futures 7.5 ns against 12.3,
where awaiting the three in turn takes 7.3: a poll that finds every
future ready compiles to the same instructions as the awaits. In
`select recv` the random branch is the token's every other time, whose
wait tokio's select arms and drops for nothing. The round trips are the
runtimes' and the channels' before they are the macros': against
`unbounded channel`, the same echo without a select, the select costs
ruio 22% with the token's wait made each time round and 2% with it kept,
and tokio 17% and 10%. A task-local's poll costs tokio the more the
larger the value, which it moves into a thread-local and out again, and
ruio the same two writes of a pointer.

`portable write read`, `round trip`, `portable round trip`, `hyper get` and
`hyper get 16`, added with the portable sockets, measure them. `portable
write read` is `write read` on a pair of portable streams, whose send and
receive find room and the byte, and never enter the ring. The round trips
send 64 bytes over TCP to an echo thread on another core and wait for them
back, through a stream of the ring's and a portable one. `hyper get` sends
GETs one at a time through hyper-util's legacy client to a server thread on
another core that answers each with five bytes, ruio's through
`ruio_compat::client` and tokio's through its `HttpConnector`, both with
`TCP_NODELAY`; `hyper get 16` sends them from 16 tasks through one client,
to a thread a connection on eight other cores. The peers are blocking
threads of the standard library's, the same for either runtime. Medians of
five runs taken in turns, with the host quiet (a load average of 17):

| Step | tokio | ruio |
|---|---:|---:|
| write read | 314k | 278k (0.89×) |
| portable write read | 314k | 314k (1.00×) |
| round trip | 43k | 44k (1.02×) |
| portable round trip | 43k | 44k (1.01×) |
| hyper get | 36k | 37k (1.01×) |
| hyper get 16 | 108k | 106k (0.98×) |

The round trips are the echo thread's wakes, and a portable stream's
reads and writes cost what the thread's do. Before a read after a short
one waited for its poll first, `hyper get 16` read 0.96× tokio's, its
client making two reads a request; with one, it reads 0.98× in these runs
and 1.01× in another pass of three, the same as tokio's within the noise.
The rest of a request is hyper's, and its pool's, on either runtime.

`foreign nop` and `foreign round trip`, added with the foreign ring,
measure portable I/O polled where no runtime runs. `foreign nop` polls
portable no-ops one at a time on a plain thread, with a runtime on a third
core as the foreign ring: the entry goes there and the completion comes
back, each way a wake of the other thread. `foreign round trip` is
`portable round trip` polled by tokio's current-thread runtime, against
tokio's own stream. Medians of five runs on CPU 40:

| Step | tokio | ruio |
|---|---:|---:|
| portable round trip | 50k | 50k (1.00×) |
| foreign nop | | 172k |
| foreign round trip | 50k | 44k (0.89×) |

A foreign no-op is some 5.8 µs, the two wakes across cores; a wait of a
portable stream on tokio's thread costs that over tokio's own, and the
round trip keeps nine tenths of tokio's rate. Three passes of the other
rows taken in turns with the commit before the foreign ring read the same
within the noise, the portable no-ops 1 to 2 percent lower in each pass,
which may be what the foreign path costs an operation that stays on its
ring's thread, or the noise.

`read file 1 MiB`, `reactor round trip` and `reactor child pipes`, added
with the sized whole-file read and the foreign reactor, measure those.
`read file 1 MiB` reads a cached file of 1 MiB whole by path, which one
read fills. `reactor round trip` is `foreign round trip` with
`ruio_compat::TokioReactor` set as the foreign reactor and no foreign ring,
its waits on tokio's reactor on the thread itself, and `reactor child pipes` is `child
pipes` polled by tokio's current-thread runtime so, against tokio's own
pipes: what an MCP server on a child's standard streams costs a tokio
program. Medians of five runs on CPU 6, with the host quiet (a load
average of 1.2), the commit before the sized read and the foreign reactor
beside them:

| Step | tokio | ruio before | ruio |
|---|---:|---:|---:|
| read file | 164k | 423k | 443k (2.70×) |
| read file 1 MiB | 17k | | 26k (1.51×) |
| child pipes | 398k | 395k | 394k (0.99×) |
| portable round trip | 51k | 49k | 50k (0.98×) |
| foreign round trip | 50k | 42k | 42k (0.84×) |
| reactor round trip | 50k | | 50k (1.00×) |
| reactor child pipes | 395k | | 386k (0.98×) |

A 4 KiB file's read skips a turn of the ring and pays a `FIONREAD`, and
reads 5% more often. On tokio's reactor the round trip runs as tokio's
own stream does, a fifth more than through the foreign ring. The pipes
run as they did through the foreign ring, 387k to 388k in passes taken in
turns with this one: `cat` answers on the same CPU before the read looks,
so their reads seldom wait, and a read that finds data costs the reactor
nothing. A first version made every read and write under the reactor's
readiness, and the pipes ran 1.5% slower than through the foreign ring;
what they lack against tokio's own pipes is ruio's owned-buffer futures
over the system calls, the same on the foreign ring.

`pin`, added with `ruio::pin!`, measures the copy that pinning a future in
the place it is made in saves. The future is 4 KiB that nothing has
written, as a task's buffer is before its first poll, and is ready at
once; it comes from a function the compiler cannot see into, as it cannot
into a library's that builds a connection's future, and a task pins it
with the runtime's `pin!` in its `let` form and awaits it. Medians of
fifteen runs taken in turns, on CPU 6, with the host quiet (a load average
of 6):

| Step | tokio | ruio |
|---|---:|---:|
| pin | 38.2M | 567M (14.83×) |

A step takes 1.8 ns with ruio's macro, the call and the poll, and 26 ns
with tokio's, which has the function write the future into the poll's
stack frame and copies its 4 KiB from there into the task's state; three
such passes put tokio's at 37M to 42M and ruio's at 567M to 576M. The gain
is the copy, so it is as large as the future: 2 ns for 64 bytes and 100 ns
for 16 KiB, in a harness of its own. There is none where the compiler sees
into the constructor, as it does into an `async fn`'s, and builds the
future in the task's state under either macro, though a debug build
copies there too; and none for a value pinned by its name, `pin!(name)`,
which both macros move once.

### Portable TCP receive

`cargo run --release --locked -p ruio-bench -- portable-tcp --cpu 2 --samples 4000`
times hostname lookup and fresh numeric TCP connect separately. The lookup
uses the system resolver for `localhost`, not an uncached Internet DNS query.
The warm rows reuse a loopback connection and an 8 KiB receive buffer, with
one 64-byte chunk outstanding. The peer either writes after the read returns
`Pending` (so the time includes the write and wake), or writes before the
read (the peer write and receive-queue check are outside the timer). Neither
row times HTTP, TLS or WebSocket framing.

Median of six paired runs in alternating order, in µs (p50), on a Xeon
Platinum 8488C running Linux 7.0. The polling thread ran on CPU 2, the
foreign ring on CPU 4. Setup figures are
for the bounded predictor; warm figures compare the unconditional short-read
hint with the bounded one, through `PortableCompat`'s Tokio read trait.

| Wait target | Lookup | Connect | Prequeued, before → after | Waiting, before → after |
|---|---:|---:|---:|---:|
| Worker ring | 8.51 | 12.55 | 1.98 → 1.63 | 3.59 → 3.63 |
| Off-worker, foreign ring | 8.26 | 17.81 | 17.56 → 1.64 | 10.99 → 9.06 |
| Off-worker, Tokio reactor | 8.19 | 9.46 | 2.19 → 1.63 | 3.82 → 3.84 |

The prequeued rows went from parking on every measured read to parking
on none, including through the owned-buffer API (1.63–1.65 µs after).
The largest saving is the avoided trip to another thread. A real wait
still costs that trip on the foreign ring, with more run-to-run variation
than on the worker or Tokio reactor. Probing occasionally has a cost on an
empty stream: waiting p99 rose from 3.68 to 3.97 µs on the worker and
from 3.96 to 4.20 µs on the Tokio reactor.

The `connect literal` row also isolates the cost of parking for a handshake
that has already finished. Below are medians of eight paired runs with the
same command and CPU placement, before and after checking the socket once
before parking. The reported first-poll pending rate went from 100.0% to
0.0% on loopback.

| Wait target | Connect p50, µs | Connect p99, µs |
|---|---:|---:|
| Worker ring | 12.35 → 7.90 | 20.36 → 13.91 |
| Off-worker, foreign ring | 17.75 → 7.89 | 30.97 → 15.67 |
| Off-worker, Tokio reactor | 9.32 → 7.88 | 18.12 → 15.45 |

On Tokio this also defers registering the socket until it actually needs
to wait. A remote handshake still in progress costs one extra nonblocking
poll before the wait; this does not reduce network RTT or DNS time.

## Milestones

| # | Scope | Done when |
|---|---|---|
| M0 | Workspace, lint policy, CI, `ruio-sys` ABI and system calls, capability probe | CI passes; the ABI test passes against the 7.0 header; the probe prints a report |
| M1 | Driver: ring mapping, SQ/CQ, operation table, `Op<T>`, cancel on drop, orphaned operations, batching, shutdown drain | Drop tests pass under AddressSanitizer |
| M2 | Executor: `block_on`, `spawn`, `JoinHandle`, timer wheel, cross-thread wake, macros | Scheduling and timer tests pass |
| M3 | Buffers: `IoBuf` traits, `BufResult`, slices, registered buffers, provided-buffer pools | Pool exhaustion and re-arm tests pass |
| M4 | Net: TCP, UDP, Unix sockets, multishot, zero-copy send, direct descriptors | Echo benchmark ahead of tokio |
| M5 | Fs: open, read, write, fsync, statx, `O_DIRECT`, aligned buffers | Within about 5% of fio on 4 KiB `O_DIRECT` random reads |
| M6 | Multi-core: builder, CPU pinning, `spawn_on`, cross-core channels, descriptor passing | Close to linear scaling up to 96 cores |
| M7 | Compat adapters, hyper and rustls examples, documentation | A hyper server runs through the adapters |

M0 to M7 are done. M4 built linked timeouts and the `.timeout(d)`
combinator, bundles on the 6.10 baseline and writing behind, and the echo
benchmark finds ruio ahead of tokio from 256 connections on, and level with
fewer and at 10,000, bar one connection with 64 KiB messages, where tokio's
echo is cut-through (see [TCP echo](#tcp-echo)). M5 built
`ruio::fs` and buffers aligned for direct I/O, and ruio's direct reads keep
within 5% of fio at every queue depth (see
[Random reads with direct I/O](#random-reads-with-direct-io)). M6 built
thread per core: `Cores`, which runs a runtime on a thread pinned to each
CPU and lets the cores reach each other (`spawn_on`, `handle_of`,
`Handle::spawn_with`), `#[ruio::main(cores = ...)]`, channels between
cores, a listener on each core with `bind_reuseport`, and streams that
move between cores, direct descriptors with `MSG_RING`. With every core
loading itself, ruio scales linearly up to 16 cores, and up to 96 keeps
within 8% of what the host gives a busy loop (see
[Scaling across cores](#scaling-across-cores)). M7 built `ruio-compat`:
`Compat`, which gives ruio's TCP and Unix streams the `AsyncRead`,
`AsyncBufRead` and `AsyncWrite` of `tokio::io` and of futures-io, reading
into a buffer of its own or into a pool with one multishot receive, and
writing behind, with a flush that need not wait for the kernel; examples
that serve HTTP/1.1 with hyper and HTTPS with rustls on every core; and an
HTTP/1.1 benchmark, in which hyper on ruio, receiving into a pool, is
level with hyper on tokio with one connection and 1% to 3% ahead from 256
on (see [HTTP/1.1](#http11)). On the way, plain descriptors came to close
through the ring, after the operations queued on them, as direct ones do:
a stream dropped just after a write behind lost what it wrote.

Since M7:

- Sleeps are `Send` and `Sync`, and `ruio_compat::Timer` gives hyper
  ruio's timers, for its timeouts (see [Compatibility](#compatibility)).
- A cooperative budget keeps a task that always finds its channel or lock
  ready from holding up the others, and `sync` has semaphores, mutexes,
  reader-writer locks and `Notify` (see [Executor](#executor)).
- Multishot reads stream what arrives on pipes, FIFOs and character
  devices (`File::read_stream`), and `read_dir` reads directories (see
  [Files](#files)).
- Operations link into chains (`Op::link`, `FileOp::link`).
- Streams read into buffers the kernel consumes incrementally (6.12,
  probed), on request.
- Waking rings with `MSG_RING` was measured against the eventfd, and lost
  across physical cores, so it was not adopted (see
  [Kernel features](#kernel-features)).
- A performance pass: a large write behind goes as a chain of segments
  while the thread waits on one peer, so that the peer receives the first
  while the rest is copied (`Driver::detach_chain`, which leaves a chain to
  finish with nobody waiting), which took one connection with 64 KiB
  messages from 0.78× to 0.94× of tokio; a pool wakes one waiting stream
  per buffer that returns rather than all; the echo benchmark's pool stops
  at 4096 buffers, which took 10,000 connections with 64 KiB messages from
  0.96× to 1.01×; and `Compat` keeps its write buffer for the next write
  (see [TCP echo](#tcp-echo) and [HTTP/1.1](#http11)).
- A second performance pass, on the runtime's own costs, which
  `ruio-bench micro` measures apart from the kernel's (see
  [The runtime itself](#the-runtime-itself)): a park takes one locked
  instruction where it took four, and waking and running a task on its own
  thread takes none, the driver holding the executor's wakers by a counted
  local reference rather than a clone; the table writes its slots in place
  and drops nothing that owns nothing; a detached operation goes straight
  into its slot, inline, so a write behind allocates nothing; an adapter's
  flush asks how the writes went without registering, and a socket keeps
  its ring. `Builder::spin` has a runtime poll before it parks while its
  waits are short, which doubles the round trips of a single connection. A
  stream whose messages run to several buffers can ask the kernel to map
  that many per receive (`RecvStream::buffers`), and a send of several
  buffers names its vector in the entry (`IORING_SEND_VECTORIZED`, probed).
  Measured and not adopted: a mid-pass submission that runs no completion
  work, a park that waits for a batch, `IORING_SETUP_SQ_REWIND`, and the
  larger receive ask as the default.
- A third performance pass, on calls across the crates and on the
  runtime's own atomics and borrows (see
  [The runtime itself](#the-runtime-itself)): the hot paths are marked
  `#[inline]`, which nothing was; the main future's waker is a task's; a
  task awaiting a handle is held by a local reference, and a finished one
  freed without a read-modify-write; a turn of the ring borrows the driver
  once; an uncontended semaphore, and so a `Mutex`, takes and gives back
  its permits with a compare-and-exchange; sleeps and spawns reach the
  runtime without cloning it; and parks leave iowait out. It also made the
  driver hold a task's waker by reference only on the task's own thread,
  which a waker sent to another thread could have it do from there. After
  it, reads and writes went to the kernel in batches of 32, a block plug's,
  which made random reads at depth 64 and above as fast as at 32.
- A fourth performance pass (see
  [The runtime itself](#the-runtime-itself)): a task holds its scheduler's
  shared part by a count of the runtime's thread, so a spawn and its join
  take no locked instruction; and the channels carry values without a
  lock, the receiver's waker kept registered. Measured and not adopted:
  completions held back so that an entry into the kernel runs more of
  their work, and table slots smaller or larger than an orphaned write
  behind needs.
- A fifth performance pass (see
  [The runtime itself](#the-runtime-itself)): the wheel holds tasks by
  local reference and a sleep names its runtime rather than holding it,
  so arming and dropping a timer take no atomic operation, and a pass
  reads the clock once for the timers polled in it; a scheduler keeps the
  memory of its freed tasks for its spawns; `sync::local` has channels for
  the tasks of one thread, which take no atomic operation; and a receive
  stream whose thread waits on one peer asks for a buffer less than its
  messages take, so that the server answers a large message while the
  kernel still copies its last buffer, which took one connection with
  64 KiB messages from 0.95x of tokio to 1.12x.
- A sixth performance pass. The adapters send a response through an
  operation of their own, polled with a waker that wakes nobody, rather
  than a write behind whose payload was copied three times a response,
  and the pool's reader keeps a lease and the bundle's own iterator in
  place of a queue: 4% fewer instructions a request in user space, and the
  HTTP benchmark at 16 connections where it was, 0.97x of tokio, the rest
  of that gap being cache lines the client's core writes into the
  receive's request and the server's core reads, which no user-space
  change reaches (see [HTTP/1.1](#http11)). The receive stall of the fifth
  pass did not reproduce in 40 runs of its exact scenario and over a
  hundred benchmark runs without `IORING_RECVSEND_POLL_FIRST`, and the
  cancel, the restart and the kernel's two issue paths read sound, so the
  flag stays as a precaution and the stall is an open question. And
  polled I/O came: a second ring set up with `IOPOLL`, which files opened
  with `OpenOptions::polled` read and write through, with a file table of
  its own and the main ring's buffers; on null_blk with a poll queue it
  reads 9% to 14% more a second than the main ring from depth 4 up, and
  stays 10% to 18% ahead of fio's polled engine (see
  [Random reads with direct I/O](#random-reads-with-direct-io)).
  `IORING_SETUP_HYBRID_IOPOLL` measured far slower and was not adopted.
- `time::interval` ticks at a period, and `sync` has unbounded channels,
  across cores and for one thread, broadcast and watch channels, a
  `Barrier` and a `CancellationToken` (see [Executor](#executor)), each
  built as the primitives before them: hot paths without a lock, a flag
  that says whether anyone waits, wakers woken outside every lock, and a
  step of the task's budget for each that is ready at once. In
  `ruio-bench micro` a round trip through the unbounded channels makes
  4.7× the round trips of tokio's and through the unbounded channels for
  one thread 23.3M a second, through broadcast channels 3.1× tokio's and
  through watch channels 4.0×, two tasks meet at a barrier 6.3× as often,
  and arming a wait for a token's cancellation and dropping it runs 2.3×
  as fast as tokio-util's, which a slab for the waiters' wakers, in place
  of a map that allocated a node for each, took from 1.3× (see [The
  runtime itself](#the-runtime-itself)).
- An `AbortHandle` aborts a task without its join handle, a `JoinSet`
  gives tasks' outputs as they finish, at 13% over a spawn and 10.2×
  tokio's set, and the runtime's builder sets the shutdown timeout, which
  only the driver's did (see [Executor](#executor) and [The runtime
  itself](#the-runtime-itself)).
- `spawn_blocking` runs a closure that would block on a thread of a pool
  the process shares, or of a `blocking::Pool` of the program's own, a job
  being one allocation handed over through one word of state; a round trip
  makes 2.9× tokio's, and 858k a second with the pool and the runtime
  spinning (see [Executor](#executor) and [The runtime
  itself](#the-runtime-itself)).
- Nothing blocks the runtime's thread any more: `TcpStream::connect` takes
  `net::ToSocketAddrs`, which resolves a literal at once with no
  allocation and a host name on the blocking pool, `lookup_host` resolves
  for anything else, and `ReadDir` reads its batches on the pool and
  ahead, two buffers taking turns, so a task that takes the entries as
  they come waits for the pool once; `JoinSet::spawn_blocking` collects
  blocking jobs as tasks. A thousand entries list 2.4× as fast as through
  tokio's reader, and ten thousand faster than the standard library lists
  them synchronously (see [Networking](#networking), [Files](#files) and
  [The runtime itself](#the-runtime-itself)).
- `io` has the owned-buffer `AsyncRead` and `AsyncWrite` the sockets and
  files share, with generic associated future types so generic code costs
  nothing, `copy` with two buffers in flight, and `splice`, which relays
  between descriptors through a pipe without a byte in user space, each
  splice behind a linked poll so no io-wq worker waits on an idle socket;
  the driver gained the `Splice`, `Tee` and `PollAdd` operations. A relay
  moves 1.4× as many chunks with `splice` as with `copy`, and twice
  tokio's; a cached file goes into a socket at 13.6 GB/s, 14× tokio's (see
  [Networking](#networking) and [The runtime itself](#the-runtime-itself)).
- `io::AsyncFd` waits for any descriptor's readiness, once with one poll or
  for ever on one multishot poll, and reads and writes it through the ring;
  `signal` delivers signals to tasks on every runtime through one handler,
  an atomic word, an eventfd and a `watch` channel a kind, chaining the
  handler it replaces; the driver gained `PollMulti` and `PollStream`. A
  readiness wait runs 1.3× tokio's `AsyncFd` and a signal 1.3× tokio's,
  both near the floor of their system calls (see [Networking](#networking)
  and [The runtime itself](#the-runtime-itself)).
- `Compat` adapts a `File` and any descriptor in an `AsyncFd` beside the
  stream sockets, through the sealed `Adaptable`, which names each type's
  own operations so the adapter stays generic with nothing boxed, and has
  hyper's own I/O traits, so hyper serves it with nothing between them;
  `Executor` runs hyper's HTTP/2, a stream a task of the core. hyper on ruio
  serves HTTP/2 level with hyper on tokio, with a tail 6% to 12% shorter
  (see [Compatibility](#compatibility) and [HTTP/2](#http2)). The ring
  setup's account of `SQPOLL` and NAPI now says what the code does: the
  first is refused, the second not registered.
- With the `futures` feature, every stream of the three crates implements
  the `Stream` and `FusedStream` of futures-core, each `poll_next` one call
  to the type's own, and a watch channel's values stream through
  `WatchStream`; a channel round trip and a fold of a thousand values read
  the same through the trait as through the method (see
  [Compatibility](#compatibility) and [The runtime
  itself](#the-runtime-itself)).
- A direct stream's options and addresses are reached: options through
  `URING_CMD` requests on the ring, which the driver has as `SetSockOpt`,
  `GetSockOpt`, `UnreadBytes` and `UnsentBytes`, and addresses and the
  options the kernel does not read there through a descriptor installed
  for the call with `InstallFd`; `into_plain` makes a direct stream a plain
  one for good. A plain stream's options stay system calls, which the
  measurement found cheaper than the ring even batched, and every option
  method is async for both (see [Networking](#networking) and [The runtime
  itself](#the-runtime-itself)).
- The file system is complete against the standard library's: `symlink`
  and `hard_link` through the ring, which the driver has as `SymlinkAt` and
  `LinkAt`; `File::allocate`, `fallocate`, `sync_range`, `start_sync_range`
  and `advise` through `Fallocate`, `SyncFileRange` and `Fadvise`;
  `try_exists` on statx; and `read_link`, `canonicalize`,
  `set_permissions`, `copy` and `remove_dir_all` as one job of the blocking
  pool each, as io_uring has no operation for them. A direct file has its
  metadata through a descriptor installed for the call, and `into_plain`
  and `into_std` make it a plain one or the standard library's. Statx
  through the ring makes 2.5 times the round trips of tokio's pool, the
  links 1.7 and `readlink` on the pool 1.5 (see [Files](#files) and [The
  runtime itself](#the-runtime-itself)).
- A spawn from another thread is one task, made where it is spawned and
  taken in through the runtime's remote queue, its output handed back
  through a word of state in the task, where it was a boxed closure, a
  `oneshot`, two `Arc`s and a relay task beside the task; `RemoteJoinHandle`
  says whether its task has finished, `RemoteAbortHandle` aborts a remote
  task from any thread, and `JoinSet::spawn_on` and `spawn_remote` collect
  tasks on other cores in a set. A round trip to a second core and back
  takes 1.2 µs of user-space work, from 1.7, and with both cores parking
  between steps makes 184k a second against tokio's 166k (see
  [Executor](#executor) and [The runtime itself](#the-runtime-itself)).
- A UDP socket that is not connected takes its datagrams and their
  senders off one multishot `recvmsg` (`UdpSocket::recv_from_stream`, the
  driver's `RecvFromStream`): each datagram takes one buffer, a header and
  the sender's address before the payload, and comes as a `Datagram` that
  reads the address straight from the buffer and hands the payload over
  as a lease to send back. A socket takes 936k datagrams a second so, 1.24×
  tokio's `recv_from` and 1.75× ruio's request a datagram, its addresses
  costing 3% over none (see [Networking](#networking) and [The runtime
  itself](#the-runtime-itself)).
- Futures that must be `Send` can do I/O on the ring: a `PortableOp` runs
  its operation on the ring of the thread that first polls it, found as the
  thread's current driver, which the runtime enters as it runs, and goes
  back to that ring if its future moves; a `PortableFd` closes in order on
  the ring its operations ran on. The path functions of `ruio::fs` run on
  them, a file read whole 2.70× as often as through tokio's `fs::read`, and
  a portable no-op costs what an `Op`'s does alone and 7 ns more with 64 in
  flight (see [Portable operations](#portable-operations) and
  [Files](#files)).
- `ruio::process` spawns child processes as the standard library does, with
  a pidfd each, and those that lead a session itself, without the fork the
  standard library needs for one. It reaps them without a ring request if
  already waitable, otherwise polling the pidfd for exit without consuming
  the status. It signals them and the groups they lead through their
  pidfds, kills the group on drop if asked, and reaps
  dropped children on a thread of its own; its pipes are nonblocking, read
  and written at once and waited for with portable polls, as fast as
  tokio's (see [Processes](#processes)).
- Sockets and files that are `Send`: the TCP and Unix streams and
  listeners of `ruio::net::portable` read and write with system calls made
  at once on whichever thread polls them, waiting with polls on that
  thread's ring when they would block or recent transfers predict it;
  `fs::portable::File` runs its operations as portable ones;
  `ruio_compat::PortableCompat` gives the
  streams the poll-based traits with no buffers, and `ruio_compat::client`
  runs hyper-util's client on them, one client for every core, as fast as
  on tokio (see [Networking](#networking), [Files](#files) and
  [Compatibility](#compatibility)).
- Portable I/O where no runtime runs: a portable operation first polled on
  a thread with no driver, one of tokio's say, sends its entry to the
  foreign ring the embedder sets, keeping the operation, and fails with
  `Unsupported` where none is set; signals reach listeners made there;
  the pipes have poll methods, and `PortableCompat` adapts them and the
  portable file, whose poll methods read, write behind and seek as tokio's
  file does; `io::portable::AsyncFd` is a `Send` `AsyncFd` shaped as
  tokio's; and `read_dir` is `Send` (see [Portable
  operations](#portable-operations), [Files](#files) and
  [Compatibility](#compatibility)).
- `fs::read` sizes its buffer from the file, with `FIONREAD`, which never
  waits on a file server, and reads the file and the end past it in one
  submission: a cold read of a tree makes the device reads the standard
  library's does, where it made 1.63 times as many, and a cached file is
  read in one turn of the ring (see [Files](#files) and [Cold reads of a
  tree](#cold-reads-of-a-tree)).
- Portable sockets and pipes wait on another executor's reactor from its
  threads, once the embedder sets it as the foreign one, with a
  registration made as a descriptor first would wait, and its calls made
  under the reactor's readiness only when they would block, or when the
  last had to wait or stopped short; `ruio_compat::TokioReactor` is
  tokio's, on which a portable round trip from tokio's runtime runs as
  tokio's own stream does, where through the foreign ring it kept 0.84 of
  it (see [Portable operations](#portable-operations) and
  [Compatibility](#compatibility)).
- The cooperative budget is public as `ruio::coop`, for the primitives of
  other crates that can be ready every time they are polled (see
  [Executor](#executor)).
- The executor drives its engine through the contract of a new crate,
  `ruio-engine`, by type and at no cost to io_uring, and runs on the park
  engine, which runs no I/O, off Linux and when built with
  `--cfg ruio_engine="park"`: the first step toward engines for macOS and
  Windows (see [Engines](#engines)).
- The I/O API names each method's future after the method, as an alias
  of the io_uring future it was (`net::Read`, `fs::SyncAll` and the
  rest), and pools go on the thread's current driver
  (`BufPool::new(count, size)`), so that no signature an engine is to
  offer names an operation of io_uring's (see [Engines](#engines)).
- `ruio` builds on any engine. On macOS it offers local TCP and UDP, descriptor
  readiness and blocking-pool file I/O. See [Engines](#engines) for the
  current subset and the roadmap.
- The buffer traits, slices and aligned buffers moved out of the driver
  into `ruio-buf`, which every engine shares, and `ruio::buf` has them on
  every engine; pools stay each engine's own (see [Engines](#engines)).
- The executor runs on an I/O completion port on Windows, and
  `ruio-iocp` reads and writes files, named pipes and TCP and UDP
  sockets through it with owned buffers, accepting with `AcceptEx` and
  connecting with `ConnectEx`: a proof of concept, which CI runs on
  Windows (see [Engines](#engines)).
- `ruio::net` and `ruio::fs` are on Windows in part, on the completion
  port and the blocking pool, under io_uring's names and signatures, and
  three of `ruio`'s test files run on both engines (see
  [Engines](#engines)).
- `ruio::io`'s traits and `copy` are on Windows, and `ruio-compat` has a
  second `Compat` there, built on them rather than on the ring, so that
  hyper and rustls run on the completion port; io_uring's adapter is the
  one it was, and CI runs the new one on Windows and on io_uring (see
  [Engines](#engines)).
- The completion port has a pool of its own, `BufPool`, `BufLease` and
  `BufBundle` with io_uring's API, and what `net` and `fs` build on one
  and beside it: a stream's `recv_stream`, vectored writes, writes
  behind with `flush`, and `linger`; a file's `read_stream`, `allocate`,
  `set_permissions` and `as_std`; and `symlink`. The tests of them that
  name no engine run on both (see [Engines](#engines)).
- The completion port's timers fire on time, from a high-resolution
  timer of the engine's own; an operation that succeeds as it starts is
  finished there, with no turn of the port; a turn asks the port for
  nothing when it can hold nothing; and `Cores` pins its threads on
  Windows. A timing example and two scripts report an engine's speed,
  and what failed, in the annotations of a run of CI (see
  [Engines](#engines)).
- On the completion port, a stream that receives into a pool yields to
  the other tasks as an operation that finishes as it starts does;
  dropping the engine frees what has completed however short its
  timeout; a pool's line holds a task once; an accept reads its peer's
  address from what `AcceptEx` wrote; IPv6 sockets reach IPv4 addresses,
  as on Linux; a named pipe's server end waits for its client; and a
  write at the position of a file opened to append leaves the position
  at the file's end (see [Engines](#engines)).
- On the completion port, the `Send` I/O of io_uring's build: the
  sockets of `net::portable`, which wait on the foreign reactor where no
  runtime runs, the file of `fs::portable` with
  `OpenOptions::open_portable`, and `io::portable::Interest`, built on
  the waits of `ruio_iocp::portable`, which any thread may hold;
  `process`, whose children are waited for, and whose pipes are read and
  written, on whichever thread polls them; and `signal`, which delivers
  the console's control events, Ctrl+C among them (see
  [Engines](#engines)).

## Open questions

- License. Crates are `publish = false` until one is chosen.
- Batching the portable sockets' transfers. A portable stream makes a
  system call for every read and write that moves data, as tokio's does,
  so hyper's client runs on it as fast as on tokio and no faster. Through
  the ring, the sends and receives of many connections would go to the
  kernel with one `io_uring_enter`, but a receive would need a buffer of
  the stream's that the kernel fills after the poll returns, and a copy out
  of it into the caller's, and a send through the ring a write behind whose
  order holds when the stream moves between rings; whether that beats a
  system call made at once, and from how many connections, is unmeasured.
- Portable datagram transfers. `net::portable::UdpSocket` supports readiness
  around the caller's own send/receive calls on an adopted IP socket.
  It does not implement the local socket's owned-buffer or pooled receive
  APIs. Portable Unix datagrams are a separate question.
- The receive stream's stall. While the ask of a buffer less (see
  [Networking](#networking)) was built, the test of many re-arms once hung
  within a few hundred cycles: a capped receive, issued at submission
  while data waited and the peer still wrote, posted its capped completion
  (`IORING_CQE_F_SOCK_NONEMPTY` set) and nothing more, with data in the
  socket; issued from poll (`IORING_RECVSEND_POLL_FIRST`) it never did, so
  the flag stayed. The cause was not found. In Linux 7.0's io_uring, a
  receive issued at submission that the cap stops short posts its
  completion and returns `IOU_RETRY` (net.c, `io_recv_finish`);
  `io_queue_async` (io_uring.c) arms poll on the socket, which
  `__io_arm_poll_handler` (poll.c) finds readable, so it takes ownership
  of the request and queues its task work with the mask, and
  `io_poll_task_func` receives the rest in the same entry into the kernel,
  whose task work runs after its submissions (io_uring.c,
  `__do_sys_io_uring_enter`; tw.c, `__io_run_local_work`). Issued from
  poll, the same receive returns `IOU_REQUEUE` and `io_poll_task_func`
  queues itself again with no mask, so the next run polls the socket
  first. Both leave the request in the cancellation table, owned by queued
  task work, with its wait entry on the socket, and a wake-up meanwhile
  adds a reference that makes `io_poll_check_events` loop once more. The
  restart's cancellation cannot miss it: `__io_poll_cancel` finds the
  request by `user_data` in the table, where it stays until it completes,
  marks it cancelled and kicks or joins its task work, and nothing but the
  ring's thread runs that work (`IORING_SETUP_DEFER_TASKRUN`); `ENOENT`
  means the request has ended, and its last completion re-arms the
  stream, which drops the cancellation's own result. Traced with the
  io_uring tracepoints, the tcp test of the ask ran the exact scenario:
  the restarted receive completed capped 5 µs after its submission, before
  its poll arm, and the rest followed from the task work the arm queued.
  Without the flag that test passed 40 runs of 40, the test of many
  re-arms 300 of 300, a harness that ran that test's cycle over 30 million
  times across eight pool geometries, re-arming the receive 3 million
  times, never stalled, and the echo benchmark did not stall in 35 runs with one
  connection and 64 KiB messages, 42 with 16 and 30 with 2, where the ask
  changes some ten times a run, on 7.0.0-1012-aws. One connection with
  64 KiB messages measured the same with the flag and without, medians of
  five runs in turns 16.9k and 16.8k round trips a second on a host whose
  noise ran from 16.4k to 19.7k. The flag bears only on a receive's first
  issue, so it costs nothing measurable, and stands until the stall is
  seen again or explained. `ReadStream` and `AcceptStream` take the same
  path from submission to poll, and single-shot receives have no cap; none
  has shown a stall.
- What the epoll engine's I/O leaves to io_uring's. Its build has every module
  the others have and `cfg(ruio_io)` with them, and what an io_uring build has
  beyond it is mostly the ring's own: registered buffers, direct descriptors,
  zero-copy sends and receives, linked and vectored file operations, `splice`.
  Some is not. Its local sockets adopt none of the standard library's, where
  the portable ones do, and its file is not handed back to it (`from_std`,
  `into_std`); `io::AsyncFd::new` registers its descriptor at once, and so can
  fail, where the ring's cannot; and `ruio-compat`'s `Compat` receives into no
  pool (`with_pool`), which is why the crate's examples build for io_uring and
  the completion port alone. Whether the readiness engines should take those
  names too, with what they cost there, is undecided. Its children are waited
  for by a thread of the process's and kept by their IDs, as Darwin's are,
  where Linux from 5.3 on could keep each by a pidfd, as the io_uring build
  does: a wait would then be woken by its own engine, and `Child::signal`,
  `signal_group` and the sessions ruio spawns itself would come to this build
  on the kernels that have them, for a second way of holding a child. Its
  files still open, write and report a status through the blocking pool:
  `openat2` with `RESOLVE_CACHED` opens a file whose path is cached, or says
  that it is not, as the ring asks before it hands an open to a worker. Its
  timers are another question: a wait for descriptors ends a thousandth of
  its length late, a second's by a millisecond, where io_uring's timeout and
  the park engine's wait end within the thread's slack. A timerfd in the
  instance, or a wait cut short by that thousandth and then finished, would
  end them on time, for a system call or a wake more. And a write that has
  waited once stays watched, which on a datagram socket reports every
  datagram taken from then on: unwatching it when a report finds no wait
  would cost two `epoll_ctl`s for each time a send blocks.
