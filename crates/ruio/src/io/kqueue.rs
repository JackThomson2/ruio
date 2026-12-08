//! Descriptor readiness and the owned-buffer I/O traits on macOS.

use std::io;
use std::os::fd::{AsFd, AsRawFd};

use ruio_kqueue::{Handle, Registration as NativeRegistration};

pub(crate) mod foreign;
#[path = "interest.rs"]
pub mod portable;
#[path = "traits.rs"]
mod traits;

pub use crate::net::portable::{
    PortableRead, PortableReadExact, PortableWrite, PortableWriteAll, PortableWriteAllVectored,
};
pub use foreign::{
    Reactor, Registration, clear_foreign_reactor, foreign_reactor, set_foreign_reactor,
};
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
#[derive(Debug)]
pub struct AsyncFd<T> {
    inner: T,
    registration: NativeRegistration,
}

impl<T: AsFd> AsyncFd<T> {
    /// Registers `inner` without changing its flags. Fails outside a kqueue
    /// runtime or if `inner` does not have `O_NONBLOCK` set.
    pub fn new(inner: T) -> io::Result<Self> {
        let handle = current()?;
        // SAFETY: F_GETFL only queries the live descriptor's flags.
        let flags = unsafe { libc::fcntl(inner.as_fd().as_raw_fd(), libc::F_GETFL) };
        if flags == -1 {
            return Err(io::Error::last_os_error());
        }
        if flags & libc::O_NONBLOCK == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "blocking fd"));
        }
        let registration = handle.register(inner.as_fd())?;
        Ok(Self {
            inner,
            registration,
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
