//! The synchronization primitives of the cross-thread handoffs: the standard
//! library's, or, in the models `ci/loom.sh` runs, Loom's, which explores
//! the interleavings of their operations and checks every access to a cell.
//!
//! A model creates its primitives inside the model, so what lives in a
//! static keeps the standard library's type.

#[cfg(all(test, ruio_loom))]
pub(crate) use loom::{
    cell::UnsafeCell,
    sync::{Condvar, Mutex, MutexGuard, atomic},
};
#[cfg(not(all(test, ruio_loom)))]
pub(crate) use {
    cell::UnsafeCell,
    std::sync::{Condvar, Mutex, MutexGuard, atomic},
};

#[cfg(not(all(test, ruio_loom)))]
mod cell {
    /// The standard library's cell with Loom's access, which keeps each
    /// access inside a closure so that Loom can track its whole duration.
    #[derive(Debug)]
    #[repr(transparent)]
    pub(crate) struct UnsafeCell<T>(std::cell::UnsafeCell<T>);

    impl<T> UnsafeCell<T> {
        #[inline]
        pub(crate) const fn new(value: T) -> Self {
            Self(std::cell::UnsafeCell::new(value))
        }

        #[inline]
        pub(crate) fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
            f(self.0.get().cast_const())
        }

        #[inline]
        pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
            f(self.0.get())
        }
    }
}
