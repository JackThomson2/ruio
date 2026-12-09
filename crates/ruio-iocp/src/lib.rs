//! The I/O completion port engine of ruio, for Windows: a proof of concept.
//! Elsewhere this crate is empty, but for the tests of what needs nothing of
//! Windows', such as the bookkeeping of a stream's writes.
// A build the gate empties keeps the attributes above it and none below, so
// what the crate documents of its items comes after it. `test` is for the
// modules any system can test: those that need Windows say so themselves.
#![cfg(any(windows, test))]
//!
//! `Iocp` keeps the contract of `ruio-engine` on an I/O completion port,
//! the queue to which Windows posts the completions of the operations on
//! the handles associated with it, as io_uring's completion queue holds
//! those of the ring's on Linux. A park waits on the port with
//! `GetQueuedCompletionStatusEx`, an unpark posts a packet of its own to
//! it, and the engine's one deadline timer is a high-resolution waitable
//! timer, whose expiry a wait completion packet posts to the port, so
//! that a park ends within a fraction of a millisecond of its deadline.
//! The park's own timeout stands behind it, which Windows counts in
//! milliseconds and ends at a tick of its timer, some 15 ms apart, and
//! stands alone before Windows 10's version 1803, and for a window the
//! wake may come anywhere within (`Engine::wake_between`) that has room
//! for a tick, or, on an engine built to coalesce its timer
//! (`Builder::coalesce_timer`), any window: the system then wakes the
//! thread at the tick, together with the other timers due by then, its own
//! and other programs'.
//!
//! Files (`fs::File`), named pipes (`pipe::NamedPipe`) and TCP and UDP
//! sockets (`net::TcpListener`, `net::TcpStream`, `net::UdpSocket`) read
//! and write through the port
//! with owned buffers, as ruio's I/O does on io_uring: an operation takes
//! its buffer and hands it back with the result, and the system may use the
//! buffer until the operation's completion comes, so a dropped operation is
//! cancelled, and its buffer freed only once the cancellation's completion
//! has come. An operation may have a timeout, by which the engine cancels
//! it if it has not completed, as a linked timeout does on io_uring: its
//! future then fails with `ERROR_TIMEOUT` and hands its buffer back. The
//! first of those deadlines ends a park, as the engine's own does.
//!
//! `buf::BufPool` is a pool of buffers for readers to take from as data
//! arrives, which is the thread's, as a port has none for the system to
//! pick from. A stream receives into it (`net::RecvStream`), holding no
//! buffer while it waits for data, as a UDP socket receives its datagrams
//! (`net::RecvFromStream`), and a file reads into it (`fs::ReadStream`).
//! A stream also writes several buffers as one, leaves a write behind it
//! for the engine to finish, and moves to the port of another engine, on
//! another thread (`net::TcpStream::send_off`). A listener that the
//! engines of a process share (`net::SharedListener`) is on no port, and
//! each engine's thread accepts from it onto its own.
//!
//! A stream's socket and a file on a disk ask the system to queue no
//! completion for an operation that succeeds during the call that starts
//! it. Such an operation is finished by the poll that started it, and
//! costs no turn of the port; and a turn that would not wait asks the port
//! for nothing while no operation or wait is outstanding and no wake has
//! been posted. While tasks remain runnable, an empty dequeue also lets the
//! engine space out further probes briefly, even with I/O in flight.
//! Explicit submits and parks do not defer to that pacing.
//!
//! `portable` has what any thread may hold and poll, for the I/O that is
//! `Send`: a wait for a handle to be signaled (`HandleWait`), delivered
//! to the selected port by a native wait packet or a system-pool wait,
//! and one for a socket to be ready (`ReadyWait`), a poll of the
//! AFD driver's that completes to that port; a nonblocking socket
//! (`Socket`); reads and writes of a handle that no port has (`read_at`,
//! `write_at`), with an event of their own; and a pipe's end that no port
//! has (`Pipe`), which keeps a read and a write of its own in flight.

mod behind;
#[cfg(windows)]
/// Thread-local pools for the completion port's readers.
pub mod buf {
    pub(crate) use ruio_buf::pool::Claim;
    pub use ruio_buf::pool::{BufBundle, BufLease, BufPool};
}
#[cfg(windows)]
mod engine;
#[cfg(windows)]
pub mod fs;
mod gather;
#[cfg(windows)]
mod handle;
mod interests;
#[cfg(windows)]
pub mod net;
#[cfg(windows)]
mod op;
#[cfg(windows)]
pub mod pipe;
#[cfg(windows)]
pub mod portable;
#[cfg(windows)]
mod sys;
mod udp_cmsg;

#[cfg(windows)]
pub use engine::{Builder, Entered, Iocp, Unparker};
#[cfg(windows)]
pub use op::{Read, ReadExact, Write, WriteAll};
