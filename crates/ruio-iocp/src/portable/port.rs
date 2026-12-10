//! Port selection for a new portable wait. An armed wait keeps its own port.

use std::io;
use std::sync::{Arc, Mutex, Weak};

use super::lock;
use crate::engine::{Iocp, Shared};

static FOREIGN: Mutex<Weak<Shared>> = Mutex::new(Weak::new());

/// Makes the current engine's completion port the process-wide fallback
/// for portable socket readiness and handle waits. Call this inside a ruio
/// runtime that will keep driving its port. The setting neither keeps the
/// runtime alive nor starts a thread.
///
/// A local engine always takes priority. At the ruio socket layer, an
/// applicable foreign reactor also takes priority over this fallback.
/// Replacing or clearing the setting affects new waits only. If the
/// dispatcher shuts down, pending waits wake to select a live port again.
///
/// # Errors
///
/// `Unsupported` if no engine is current; the setting is unchanged.
pub fn set_foreign_handle_port() -> io::Result<()> {
    let engine = Iocp::current().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::Unsupported,
            "select the foreign completion port inside its ruio runtime",
        )
    })?;
    *lock(&FOREIGN) = Arc::downgrade(engine.shared());
    Ok(())
}

/// Stops routing new off-runtime waits to the selected port.
pub fn clear_foreign_handle_port() {
    *lock(&FOREIGN) = Weak::new();
}

pub(super) fn closed() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "the wait's completion port has shut down",
    )
}

/// Runs `f` with the current engine's port (without cloning its `Rc` or
/// `Arc`), or with the process's foreign handle port if no engine is current.
#[inline]
pub(super) fn with_current_or_foreign<R>(
    f: impl FnOnce(&Arc<Shared>) -> io::Result<R>,
) -> io::Result<R> {
    let mut f = Some(f);
    if let Some(result) = Iocp::with_current(|engine| {
        let f = f.take().expect("closure invoked once");
        f(engine.shared())
    }) {
        return result;
    }
    // This selects the port, not permission to submit: each registry
    // checks admission under the same lock its dispatcher closes.
    let foreign = lock(&FOREIGN).upgrade().ok_or_else(|| {
        io::Error::new(io::ErrorKind::Unsupported, "no ruio completion port is set")
    })?;
    f.expect("closure not invoked when no engine is current")(&foreign)
}
