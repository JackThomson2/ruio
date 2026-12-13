//! Descriptor readiness and owned-buffer I/O on Linux epoll.

use std::io;

use engine::Handle as Native;
use ruio_epoll as engine;

#[path = "../../shared/io/async_fd.rs"]
mod async_fd;
#[path = "../../shared/io/descriptor.rs"]
mod descriptor;
#[path = "../../shared/io/foreign.rs"]
pub(crate) mod foreign;
#[path = "../../shared/io/pipe.rs"]
pub(crate) mod pipe;
#[path = "../../shared/io/portable.rs"]
pub mod portable;
#[path = "../../shared/io/readiness_op.rs"]
pub(crate) mod readiness_op;
#[path = "../../shared/io/readiness_portable.rs"]
pub(crate) mod readiness_portable;
#[path = "../../shared/io/traits.rs"]
mod traits;

pub use crate::net::portable::{
    PortableRead, PortableReadExact, PortableWrite, PortableWriteAll, PortableWriteAllVectored,
};
pub use async_fd::{AsyncFd, FdRead, FdWrite};
pub use foreign::{
    Reactor, Registration, clear_foreign_reactor, foreign_reactor, set_foreign_reactor,
};
pub use ruio_epoll::{clear_foreign_epoll, set_foreign_epoll};
pub use traits::*;

/// Unix descriptor readiness.
pub mod unix {
    pub use super::AsyncFd;
}

pub(crate) fn current() -> io::Result<Native> {
    Native::current().ok_or_else(|| io::Error::other("no current epoll runtime"))
}
