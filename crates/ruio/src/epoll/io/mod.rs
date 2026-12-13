//! Descriptor readiness and owned-buffer I/O on Linux epoll.

use std::io;

use ruio_epoll as engine;

#[path = "../../shared/io/async_fd.rs"]
mod async_fd;
#[path = "../../shared/io/descriptor.rs"]
mod descriptor;
#[path = "../../shared/io/pipe.rs"]
pub(crate) mod pipe;
#[path = "../../shared/io/portable.rs"]
pub mod portable;
#[path = "../../shared/io/readiness_op.rs"]
pub(crate) mod readiness_op;
#[path = "../../shared/io/traits.rs"]
mod traits;

pub use async_fd::{AsyncFd, FdRead, FdWrite};
pub use ruio_epoll::{clear_foreign_epoll, set_foreign_epoll};
pub use traits::*;

/// Unix descriptor readiness.
pub mod unix {
    pub use super::AsyncFd;
}

fn current() -> io::Result<engine::Handle> {
    engine::Handle::current().ok_or_else(|| io::Error::other("no current epoll runtime"))
}
