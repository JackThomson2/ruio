//! Synchronization primitives for the handoffs exercised by Loom.
//! Process statics keep their standard library types.

#[cfg(all(test, ruio_loom))]
pub(crate) use loom::sync::{Mutex, MutexGuard, atomic};
#[cfg(not(all(test, ruio_loom)))]
pub(crate) use std::sync::{Mutex, MutexGuard, atomic};
