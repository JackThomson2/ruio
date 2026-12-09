//! Descriptor readiness and the owned-buffer I/O traits on macOS, iOS and
//! watchOS.

use std::future::poll_fn;
use std::io;
use std::os::fd::AsFd;

// The engine's runtime on its thread, which `foreign` asks for.
use ruio_kqueue::Handle as Native;
use ruio_kqueue::{Handle, Interest, Registration as NativeRegistration};

mod descriptor;
#[path = "../../shared/io/foreign.rs"]
pub(crate) mod foreign;
pub(crate) mod kqueue_portable;
#[path = "../../shared/io/portable.rs"]
pub mod portable;
#[path = "../../shared/io/traits.rs"]
mod traits;

pub use crate::net::portable::{
    PortableRead, PortableReadExact, PortableWrite, PortableWriteAll, PortableWriteAllVectored,
};
pub use foreign::{
    Reactor, Registration, clear_foreign_reactor, foreign_reactor, set_foreign_reactor,
};
pub use ruio_kqueue::{clear_foreign_kqueue, set_foreign_kqueue};
pub use traits::{AsyncRead, AsyncWrite, Copy, ReadExact, ReadToEnd, WriteAll, copy};

/// Unix descriptor readiness.
pub mod unix {
    pub use super::AsyncFd;
}

pub(crate) fn current() -> io::Result<Handle> {
    Handle::current().ok_or_else(|| io::Error::other("no current kqueue runtime"))
}

/// A nonblocking descriptor registered with the current runtime. Registration
/// duplicates the descriptor once; do not replace the inner descriptor or
/// change its blocking mode while registered. Filter support depends on the
/// descriptor and is checked when a wait is polled.
///
/// Readiness is a hint to retry I/O, not an event mask. One read and one
/// write wait can be pending together; another wait in the same direction
/// fails with `AlreadyExists`. Dropping a pending wait cancels it.
///
/// [`AsyncRead`] and [`AsyncWrite`] transfer owned buffers on sockets,
/// anonymous pipes and character devices that honor nonblocking I/O.
/// They wait for readiness only when the syscall would
/// block; the buffer is never lent to the kernel across a wait. Other
/// descriptor types return `Unsupported` for nonempty transfers; use
/// [`crate::fs::File`] for regular files.
/// Pipe I/O enables `F_SETNOSIGPIPE` when supported. This flag also
/// applies to duplicates, including the descriptor returned by
/// [`into_inner`](Self::into_inner); do not clear it while registered.
/// Without that flag, writes require the process to keep `SIGPIPE` ignored.
#[derive(Debug)]
pub struct AsyncFd<T> {
    inner: T,
    registration: NativeRegistration,
    descriptor: owned_fd::Descriptor,
}

impl<T: AsFd> AsyncFd<T> {
    /// Registers `inner` without changing its flags. Fails outside a kqueue
    /// runtime or if `inner` does not have `O_NONBLOCK` set.
    pub fn new(inner: T) -> io::Result<Self> {
        let handle = current()?;
        descriptor::nonblocking(inner.as_fd())?;
        let registration = handle.register(inner.as_fd())?;
        Ok(Self {
            inner,
            registration,
            descriptor: Default::default(),
        })
    }

    /// Borrows the registered descriptor for nonblocking I/O.
    pub fn get_ref(&self) -> &T {
        &self.inner
    }

    /// Returns the original descriptor, still nonblocking.
    pub fn into_inner(self) -> T {
        self.inner
    }

    /// Waits until a read is worth retrying, including at EOF.
    pub async fn readable(&self) -> io::Result<()> {
        self.registration.readable().await
    }

    /// Waits until a write is worth retrying, including on socket errors.
    pub async fn writable(&self) -> io::Result<()> {
        self.registration.writable().await
    }

    /// Makes `f`, a nonblocking call on the descriptor in the direction of
    /// `interest`, [`READABLE`](portable::Interest::READABLE) or
    /// [`WRITABLE`](portable::Interest::WRITABLE), until it does not fail
    /// with [`WouldBlock`](io::ErrorKind::WouldBlock) or
    /// [`Interrupted`](io::ErrorKind::Interrupted), and gives what it
    /// returns.
    ///
    /// A [`readable`](Self::readable) wait arms the read filter anew each
    /// time. This waits instead on the readiness the registration keeps:
    /// `f` is not called while a read is known to block, and once the read
    /// filter is installed, waiting on it asks nothing of the kernel. So
    /// `f` must fail with `WouldBlock` when its call would block, as the
    /// call itself does, which records that the descriptor would.
    ///
    /// # Errors
    ///
    /// What `f` returns, or what the wait reports. Any other interest is
    /// `Unsupported`.
    pub async fn async_io<R>(
        &self,
        interest: portable::Interest,
        mut f: impl FnMut(&T) -> io::Result<R>,
    ) -> io::Result<R> {
        let interest = if interest == portable::Interest::READABLE {
            Interest::Readable
        } else if interest == portable::Interest::WRITABLE {
            Interest::Writable
        } else {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "async_io waits in one direction, READABLE or WRITABLE",
            ));
        };
        let mut wait = None;
        poll_fn(|cx| {
            kqueue_op::poll_retry(cx, &mut wait, &self.registration, interest, || {
                f(&self.inner)
            })
        })
        .await
    }
}

pub(crate) mod kqueue_op;
pub(crate) mod kqueue_pipe;
mod owned_fd;
pub use owned_fd::{FdRead, FdWrite};
