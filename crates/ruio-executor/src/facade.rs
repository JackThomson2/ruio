//! The synchronization primitives of the cross-thread handoffs: the standard
//! library's, or, in the models `ci/loom.sh` runs, Loom's, which explores
//! the interleavings of their operations and checks every access to a cell.
//!
//! A model creates its primitives inside the model, so what lives in a
//! static keeps the standard library's type.

#[cfg(all(not(all(test, ruio_loom)), not(ruio_single_threaded)))]
pub(crate) use std::sync::Condvar;
#[cfg(not(all(test, ruio_loom)))]
pub(crate) use {
    cell::UnsafeCell,
    std::sync::{Mutex, MutexGuard, OnceLock, atomic},
};
#[cfg(all(test, ruio_loom))]
pub(crate) use {
    loom::{
        cell::UnsafeCell,
        sync::{Condvar, Mutex, MutexGuard, atomic},
    },
    once::OnceLock,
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

/// What Loom has no counterpart of: the standard library's `OnceLock` takes
/// steps Loom cannot interleave. This one writes the value under a lock and
/// publishes it with a release store, which a reader without the lock
/// acquires.
#[cfg(all(test, ruio_loom))]
mod once {
    use loom::cell::UnsafeCell;
    use loom::sync::Mutex;
    use loom::sync::atomic::{AtomicBool, Ordering};

    pub(crate) struct OnceLock<T> {
        ready: AtomicBool,
        init: Mutex<()>,
        value: UnsafeCell<Option<T>>,
    }

    // SAFETY: as for the standard library's: the value is written once,
    // under the lock, and read only after it is published.
    unsafe impl<T: Send + Sync> Sync for OnceLock<T> {}

    impl<T> OnceLock<T> {
        pub(crate) fn new() -> Self {
            Self {
                ready: AtomicBool::new(false),
                init: Mutex::new(()),
                value: UnsafeCell::new(None),
            }
        }

        pub(crate) fn get(&self) -> Option<&T> {
            if !self.ready.load(Ordering::Acquire) {
                return None;
            }
            // SAFETY: the value is written before `ready` is set, and never
            // again.
            self.value.with(|value| unsafe { (*value).as_ref() })
        }

        pub(crate) fn get_or_init(&self, init: impl FnOnce() -> T) -> &T {
            if let Some(value) = self.get() {
                return value;
            }
            let _init = self.init.lock().unwrap();
            if !self.ready.load(Ordering::Relaxed) {
                let value = init();
                // SAFETY: the lock excludes other writers, and no reader
                // looks before `ready` is set.
                self.value.with_mut(|slot| unsafe { *slot = Some(value) });
                self.ready.store(true, Ordering::Release);
            }
            self.get().expect("initialized under the lock")
        }
    }
}
