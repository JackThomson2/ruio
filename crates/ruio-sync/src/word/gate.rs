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
    // Counts the threads asleep behind it. Holding it closes the gap
    // between a waiter reading the word and going to sleep.
    gate: Mutex<usize>,
    ready: Condvar,
}

impl Word {
    const_fn! {
        pub(crate) const fn new(value: u32) -> Self {
            Self {
                value: AtomicU32::new(value),
                gate: Mutex::new(0),
                ready: Condvar::new(),
            }
        }
    }

    /// Sleeps until [`wake_one`](Self::wake_one) picks this thread, unless
    /// the word no longer holds `expected`. It may also return for no
    /// reason, so the caller looks at the word again.
    pub(crate) fn wait(&self, expected: u32) {
        let mut asleep = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
        // A waker changes the word before it passes the gate. Either that
        // change is visible here, or the waker finds us counted and asleep.
        if self.value.load(Ordering::Relaxed) == expected {
            *asleep += 1;
            asleep = self
                .ready
                .wait(asleep)
                .unwrap_or_else(PoisonError::into_inner);
            *asleep -= 1;
        }
    }

    /// Wakes one thread asleep in [`wait`](Self::wait) and says whether
    /// there was one. The caller has already changed the word.
    ///
    /// `true` promises that a thread which slept here is awake or about
    /// to be, and no more: it need not be this call that woke it.
    #[cold]
    #[inline(never)]
    pub(crate) fn wake_one(&self) -> bool {
        // A waiter that read the old word holds the gate until it is
        // counted and asleep, and passing through waits for it. A sleeper
        // counts until it runs again, even once an earlier wake has chosen
        // it. Release the gate before waking so the waiter can immediately
        // reacquire it.
        let gate = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
        let asleep = *gate != 0;
        drop(gate);
        if asleep {
            self.ready.notify_one();
        }
        asleep
    }

    /// Wakes every thread asleep in [`wait`](Self::wait). The caller has
    /// already changed the word.
    #[cold]
    #[inline(never)]
    pub(crate) fn wake_all(&self) {
        // As in `wake_one`: pass the gate, then wake outside it.
        let gate = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
        let asleep = *gate != 0;
        drop(gate);
        if asleep {
            self.ready.notify_all();
        }
    }
}

impl Deref for Word {
    type Target = AtomicU32;

    #[inline]
    fn deref(&self) -> &AtomicU32 {
        &self.value
    }
}
