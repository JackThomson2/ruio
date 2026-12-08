//! Descriptor readiness and the owned-buffer I/O traits on macOS and iOS.

use std::io;
use std::os::fd::AsFd;

use ruio_kqueue::{Handle, Registration as NativeRegistration};

#[path = "kqueue/descriptor.rs"]
mod descriptor;
pub(crate) mod foreign;
#[path = "kqueue/portable.rs"]
pub(crate) mod kqueue_portable;
#[path = "portable.rs"]
pub mod portable;
#[path = "traits.rs"]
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
}

#[path = "kqueue/op.rs"]
pub(crate) mod kqueue_op;
#[path = "kqueue/pipe.rs"]
pub(crate) mod kqueue_pipe;
#[path = "kqueue/owned_fd.rs"]
mod owned_fd;
pub use owned_fd::{FdRead, FdWrite};
