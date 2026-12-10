//! The synchronization primitives of the parking protocols: the standard library's,
//! or Loom's when the build is a model, so that the executor's models run
//! on a parker whose handoffs Loom explores.

#[cfg(ruio_loom)]
pub(crate) use loom::sync::{
    Arc, Condvar, Mutex,
    atomic::{AtomicBool, AtomicU8},
};
#[cfg(not(ruio_loom))]
pub(crate) use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU8},
};
#[cfg(all(not(ruio_loom), not(ruio_single_threaded)))]
pub(crate) use std::sync::{Condvar, Mutex};
