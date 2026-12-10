//! Synchronization in the handoffs exercised by Loom.

#[cfg(all(test, ruio_loom))]
pub(crate) use loom::sync::atomic;
#[cfg(not(all(test, ruio_loom)))]
pub(crate) use std::sync::atomic;
