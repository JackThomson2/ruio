//! Synchronization points in the protocols exercised by Loom. The models
//! assume mutual exclusion at a waiter-list lock; they do not model the
//! adaptive spin/park implementation of that lock.

#[cfg(not(all(test, ruio_loom)))]
pub(crate) use {crate::park as lock, std::sync::atomic};

#[cfg(all(test, ruio_loom))]
pub(crate) use loom::sync::atomic;

#[cfg(all(test, ruio_loom))]
pub(crate) mod lock {
    use std::sync::{PoisonError, TryLockError};

    pub(crate) use loom::sync::MutexGuard as WaitMutexGuard;
    use loom::sync::atomic::{AtomicBool, Ordering};

    /// Some protocols pack the queue lock next to another state word and
    /// provide their own guard. Model its acquire/release contract, not the
    /// native parking strategy. A contender yields to the lock's holder.
    pub(crate) struct RawWaitLock(AtomicBool);

    impl RawWaitLock {
        pub(crate) fn new() -> Self {
            Self(AtomicBool::new(false))
        }

        pub(crate) fn lock(&self) {
            while !self.try_lock() {
                loom::thread::yield_now();
            }
        }

        pub(crate) fn try_lock(&self) -> bool {
            self.0
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
        }

        /// # Safety
        /// The caller holds this lock and releases it once.
        pub(crate) unsafe fn unlock(&self) {
            self.0.store(false, Ordering::Release);
        }
    }

    pub(crate) struct WaitMutex<T>(loom::sync::Mutex<T>);

    impl<T> WaitMutex<T> {
        pub(crate) fn new(value: T) -> Self {
            Self(loom::sync::Mutex::new(value))
        }

        pub(crate) fn lock(&self) -> WaitMutexGuard<'_, T> {
            self.0.lock().unwrap_or_else(PoisonError::into_inner)
        }

        pub(crate) fn try_lock(&self) -> Option<WaitMutexGuard<'_, T>> {
            match self.0.try_lock() {
                Ok(guard) => Some(guard),
                Err(TryLockError::Poisoned(err)) => Some(err.into_inner()),
                Err(TryLockError::WouldBlock) => None,
            }
        }
    }
}

// Loom's atomics and locks have to be created inside a model. Keep a
// single constructor body, const in every build except that unit test.
macro_rules! const_fn {
    ($(#[$attr:meta])* $vis:vis const fn $($rest:tt)*) => {
        #[cfg(not(all(test, ruio_loom)))]
        $(#[$attr])* $vis const fn $($rest)*
        #[cfg(all(test, ruio_loom))]
        $(#[$attr])* $vis fn $($rest)*
    };
}
pub(crate) use const_fn;
