//! Unfair, non-poisoning mutual exclusion for threads.

use std::cell::UnsafeCell;
use std::fmt;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::sync::PoisonError;

#[cfg(all(test, ruio_loom))]
use loom::sync::{Condvar, Mutex};
#[cfg(not(all(test, ruio_loom)))]
use std::sync::{Condvar, Mutex};

use crate::TryLockError;
use crate::sync::atomic::{AtomicU8, Ordering};
use crate::sync::const_fn;

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom), not(target_family = "wasm")))]
mod tests;

const UNLOCKED: u8 = 0;
const LOCKED: u8 = 1;
const CONTENDED: u8 = 2;

// Only `state` grants ownership. The gate closes the gap between marking
// the lock contended and going to sleep; it never protects user data.
struct RawMutex {
    state: AtomicU8,
    gate: Mutex<usize>,
    ready: Condvar,
}

impl RawMutex {
    const_fn! {
        const fn new() -> Self {
            Self {
                state: AtomicU8::new(UNLOCKED),
                gate: Mutex::new(0),
                ready: Condvar::new(),
            }
        }
    }

    #[inline]
    fn try_lock(&self) -> bool {
        self.state
            .compare_exchange(UNLOCKED, LOCKED, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
    }

    #[inline(never)]
    fn lock_slow(&self) {
        // Space out reads even if yielding is a no-op. Give a descheduled
        // owner a chance to run before competing for its cache line again.
        // Bound both the spins and yields before registering a sleeper.
        #[cfg(not(any(miri, all(test, ruio_loom))))]
        for pauses in [16, 32, 64, 128, 256] {
            for _ in 0..pauses {
                std::hint::spin_loop();
            }
            std::thread::yield_now();
            if self.state.load(Ordering::Relaxed) == UNLOCKED && self.try_lock() {
                return;
            }
        }

        // Each exchange either takes a free lock or makes the owner
        // responsible for a wake. Re-arm that wake after sleeping: other
        // threads can still be asleep, even if bargers acquired and
        // released the lock many times while our wake was in flight.
        let mut sleepers = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
        while self.state.swap(CONTENDED, Ordering::Acquire) != UNLOCKED {
            *sleepers += 1;
            sleepers = self
                .ready
                .wait(sleepers)
                .unwrap_or_else(PoisonError::into_inner);
            *sleepers -= 1;
        }
        // We own both the lock and the gate, so nobody else can register
        // a waiter until we return. Skip the wake on the last unlock.
        if *sleepers == 0 {
            self.state.store(LOCKED, Ordering::Relaxed);
        }
    }

    #[inline]
    fn unlock(&self) {
        if self.state.swap(UNLOCKED, Ordering::Release) == CONTENDED {
            self.wake_one();
        }
    }

    #[cold]
    #[inline(never)]
    fn wake_one(&self) {
        // If a waiter marked us CONTENDED but hasn't slept yet, acquiring
        // the gate waits for its atomic unlock-and-wait. Release the gate
        // before waking so the waiter can immediately reacquire it.
        drop(self.gate.lock().unwrap_or_else(PoisonError::into_inner));
        self.ready.notify_one();
    }
}

/// A blocking mutex that favors throughput over fairness.
///
/// A running thread can acquire the lock ahead of threads already waiting,
/// even immediately after releasing it. This can starve waiters. Use it for
/// short synchronous critical sections, not across `.await`. For FIFO
/// admission without blocking the executor thread, use [`crate::Mutex`].
///
/// A panic releases the lock without poisoning it. The next caller can
/// observe any changes made before the panic.
///
/// ```
/// use ruio_sync::UnfairMutex;
///
/// let count = UnfairMutex::new(0);
/// let mut guard = count.lock();
/// *guard += 1;
/// assert!(count.try_lock().is_err());
/// drop(guard);
/// assert_eq!(*count.try_lock().unwrap(), 1);
/// ```
pub struct UnfairMutex<T: ?Sized> {
    raw: RawMutex,
    data: UnsafeCell<T>,
}

// SAFETY: Access through a shared mutex requires an exclusive guard. The
// protected value can pass between threads, so it must be Send.
unsafe impl<T: ?Sized + Send> Sync for UnfairMutex<T> {}

impl<T> UnfairMutex<T> {
    const_fn! {
        /// Creates an unlocked mutex containing `value`.
        pub const fn new(value: T) -> Self {
            Self {
                raw: RawMutex::new(),
                data: UnsafeCell::new(value),
            }
        }
    }

    /// Consumes the mutex, returning its value.
    pub fn into_inner(self) -> T {
        self.data.into_inner()
    }
}

impl<T: ?Sized> UnfairMutex<T> {
    /// Locks the mutex, blocking the current thread if necessary.
    ///
    /// The mutex is not recursive. Locking it twice on one thread can deadlock.
    #[inline]
    pub fn lock(&self) -> UnfairMutexGuard<'_, T> {
        if !self.raw.try_lock() {
            self.raw.lock_slow();
        }
        self.guard()
    }

    /// Attempts to acquire the lock without waiting, returning
    /// [`TryLockError`] if it is held.
    #[inline]
    pub fn try_lock(&self) -> Result<UnfairMutexGuard<'_, T>, TryLockError> {
        if !self.raw.try_lock() {
            return Err(TryLockError(()));
        }
        Ok(self.guard())
    }

    #[inline]
    fn guard(&self) -> UnfairMutexGuard<'_, T> {
        UnfairMutexGuard {
            mutex: self,
            marker: PhantomData,
        }
    }

    /// Borrows the value without locking, using exclusive access to the mutex.
    pub fn get_mut(&mut self) -> &mut T {
        self.data.get_mut()
    }
}

impl<T: Default> Default for UnfairMutex<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for UnfairMutex<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("UnfairMutex");
        match self.try_lock() {
            Ok(guard) => d.field("data", &&*guard),
            Err(_) => d.field("data", &"<locked>"),
        }
        .finish()
    }
}

/// Exclusive access to a value protected by an [`UnfairMutex`].
///
/// Dropping the guard releases the lock. Like [`std::sync::MutexGuard`],
/// the guard cannot be sent to another thread.
#[must_use = "dropping the guard immediately unlocks the mutex"]
pub struct UnfairMutexGuard<'a, T: ?Sized> {
    mutex: &'a UnfairMutex<T>,
    // In particular, sharing a guard exposes &T and requires T: Sync,
    // whereas sharing the mutex itself only requires T: Send.
    marker: PhantomData<std::sync::MutexGuard<'a, T>>,
}

impl<T: ?Sized> Deref for UnfairMutexGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: The guard keeps the mutex locked throughout this borrow.
        unsafe { &*self.mutex.data.get() }
    }
}

impl<T: ?Sized> DerefMut for UnfairMutexGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: We hold the only guard and borrow it exclusively.
        unsafe { &mut *self.mutex.data.get() }
    }
}

impl<T: ?Sized> Drop for UnfairMutexGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.mutex.raw.unlock();
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for UnfairMutexGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        T::fmt(self, f)
    }
}
