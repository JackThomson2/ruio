//! A word with a condition variable's gate beside it, for the systems that
//! cannot sleep on the word itself, and for Loom.

use std::ops::Deref;
use std::sync::PoisonError;

#[cfg(all(test, ruio_loom))]
use loom::sync::{Condvar, Mutex};
#[cfg(not(all(test, ruio_loom)))]
use std::sync::{Condvar, Mutex};

use crate::sync::atomic::{AtomicU32, Ordering};
use crate::sync::const_fn;

/// An atomic word, reached through [`Deref`], that a thread can sleep on
/// until another, having changed it, wakes a sleeper.
pub(crate) struct Word {
    value: AtomicU32,
    // Closes the gap between a waiter reading the word and going to
    // sleep. It protects no data.
    gate: Mutex<()>,
    ready: Condvar,
}

impl Word {
    const_fn! {
        pub(crate) const fn new(value: u32) -> Self {
            Self {
                value: AtomicU32::new(value),
                gate: Mutex::new(()),
                ready: Condvar::new(),
            }
        }
    }

    /// Sleeps until [`wake_one`](Self::wake_one) picks this thread, unless
    /// the word no longer holds `expected`. It may also return for no
    /// reason, so the caller looks at the word again.
    pub(crate) fn wait(&self, expected: u32) {
        let gate = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
        // A waker changes the word before it passes the gate. Either that
        // change is visible here, or the waker finds us asleep.
        if self.value.load(Ordering::Relaxed) == expected {
            drop(
                self.ready
                    .wait(gate)
                    .unwrap_or_else(PoisonError::into_inner),
            );
        }
    }

    /// Wakes one thread asleep in [`wait`](Self::wait), if there is one.
    /// The caller has already changed the word.
    #[cold]
    #[inline(never)]
    pub(crate) fn wake_one(&self) {
        // A waiter that read the old word holds the gate until it is
        // asleep, and passing through waits for it. Release the gate
        // before waking so the waiter can immediately reacquire it.
        drop(self.gate.lock().unwrap_or_else(PoisonError::into_inner));
        self.ready.notify_one();
    }
}

impl Deref for Word {
    type Target = AtomicU32;

    #[inline]
    fn deref(&self) -> &AtomicU32 {
        &self.value
    }
}
