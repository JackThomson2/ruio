//! Owned-buffer I/O traits and `wasi:io/poll` readiness helpers on WASI
//! Preview 2.

use std::io;

use ruio_wasip2::wasip2::io::poll::Pollable;
use ruio_wasip2::wasip2::io::streams::StreamError;
use ruio_wasip2::wasip2::sockets::network::ErrorCode;
use ruio_wasip2::{Handle, Ready};

#[path = "../../shared/io/traits.rs"]
mod traits;

pub use traits::{AsyncRead, AsyncWrite, Copy, ReadExact, ReadToEnd, WriteAll, copy};

pub(crate) fn current() -> io::Result<Handle> {
    Handle::current().ok_or_else(|| io::Error::other("no current WASI Preview 2 runtime"))
}

/// Registers a WASI Preview 2 [`Pollable`] on the current runtime and returns a
/// future that completes when the host marks it ready.
///
/// Dropping the returned [`Ready`] future drops `pollable` immediately so that
/// child-before-parent WASI resource drop order is preserved.
///
/// # Errors
///
/// If the calling thread is not inside a WASI Preview 2 ruio runtime.
pub fn ready(pollable: Pollable) -> io::Result<Ready> {
    Ok(current()?.ready(pollable))
}

/// Awaits a WASI Preview 2 [`Pollable`] on the current runtime.
///
/// # Errors
///
/// If there is no current WASI Preview 2 runtime or the engine shuts down
/// before the pollable becomes ready.
pub async fn wait(pollable: Pollable) -> io::Result<()> {
    ready(pollable)?.await
}

pub(crate) fn map_stream_error(err: StreamError) -> io::Error {
    match err {
        StreamError::Closed => io::Error::from(io::ErrorKind::BrokenPipe),
        StreamError::LastOperationFailed(e) => io::Error::other(e.to_debug_string()),
    }
}

pub(crate) fn map_net_error(err: ErrorCode) -> io::Error {
    let kind = match err {
        ErrorCode::AccessDenied => io::ErrorKind::PermissionDenied,
        ErrorCode::NotSupported => io::ErrorKind::Unsupported,
        ErrorCode::InvalidArgument | ErrorCode::InvalidState | ErrorCode::NotInProgress => {
            io::ErrorKind::InvalidInput
        }
        ErrorCode::OutOfMemory => io::ErrorKind::OutOfMemory,
        ErrorCode::Timeout => io::ErrorKind::TimedOut,
        ErrorCode::WouldBlock => io::ErrorKind::WouldBlock,
        ErrorCode::AddressNotBindable => io::ErrorKind::AddrNotAvailable,
        ErrorCode::AddressInUse => io::ErrorKind::AddrInUse,
        ErrorCode::ConnectionRefused => io::ErrorKind::ConnectionRefused,
        ErrorCode::ConnectionReset => io::ErrorKind::ConnectionReset,
        ErrorCode::ConnectionAborted => io::ErrorKind::ConnectionAborted,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, err.name())
}
