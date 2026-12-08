//! I/O that any thread may hold: waits, operations and pipes whose futures
//! are `Send` and `Sync`, for handles that belong to no one engine's port.
//!
//! The rest of the crate's I/O belongs to the engine whose port its handle
//! is associated with, as a handle can be associated with one port alone,
//! and to that engine's thread. What a future that moves between threads
//! waits for runs instead on the port selected as the wait starts, which
//! then wakes its task wherever it runs:
//!
//! - [`HandleWait`] waits for a handle to be signaled, as a process is once
//!   it has exited, or an event once an operation that names it has
//!   completed. The port receives a native wait packet or, where that API
//!   is absent, a notification posted by a Windows thread-pool wait.
//! - [`ReadyWait`] waits for a socket to be ready, with a poll of the AFD
//!   driver's that completes to the port, through a handle of the driver's
//!   that each engine opens: so a socket that no port has, read and written
//!   with calls that do not wait, waits for its readiness wherever it is
//!   polled.
//! - [`read_at`] and [`write_at`] read and write a handle that no port has,
//!   a file opened for overlapped I/O, with owned buffers, through
//!   operations that name events of their own, which a [`HandleWait`] waits
//!   for.
//! - [`Pipe`] reads and writes a pipe's end that no port has, with calls
//!   that do not wait, as a nonblocking descriptor is read on Unix, keeping
//!   a read and a write of its own in flight, whose completions make it
//!   ready.
//! - [`Socket`] reads and writes a TCP socket that no port has, made
//!   nonblocking, with Winsock's calls made at once, and connects and
//!   accepts the same way; a [`ReadyWait`] waits for it to be ready.
//!
//! Without a current engine, either wait can start on the port installed
//! by [`set_foreign_handle_port`]. With no such live port it fails with
//! [`io::ErrorKind::Unsupported`](std::io::ErrorKind::Unsupported).

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::Waker;

mod deadline;
mod overlapped;
mod pipe;
mod port;
pub(crate) mod ready;
mod socket;
#[cfg(test)]
mod test_pipe;
pub(crate) mod wait;

pub use overlapped::{ReadAt, WriteAt, read_at, write_at};
pub use pipe::Pipe;
pub use port::{clear_foreign_handle_port, set_foreign_handle_port};
pub use ready::{ReadyWait, base_socket, events};
pub use socket::{Socket, ready_now};
pub use wait::HandleWait;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn notify(waker: Waker) {
    // The waker may belong to an unrelated executor. Do not unwind past
    // packets already removed from the port, or interrupt its shutdown.
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake())) {
        // Even dropping a user-supplied panic payload can unwind. On a
        // failed relay this boundary can be inside a Win32 callback.
        std::mem::forget(payload);
    }
}
