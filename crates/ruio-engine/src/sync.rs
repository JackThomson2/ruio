//! The synchronization primitives of the park engine: the standard library's,
//! or Loom's when the build is a model, so that the executor's models run
//! on a parker whose handoffs Loom explores.

#[cfg(ruio_loom)]
pub(crate) use loom::sync::{Arc, Condvar, Mutex, atomic::AtomicBool};
#[cfg(not(ruio_loom))]
pub(crate) use std::sync::{Arc, Condvar, Mutex, atomic::AtomicBool};
