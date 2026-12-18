//! The lock word as a futex: the kernel keeps the threads that sleep on
//! it, so nothing sits beside the word.

use std::ops::Deref;
use std::ptr;
use std::sync::atomic::AtomicU32;

/// An atomic word, reached through [`Deref`], that a thread can sleep on
/// until another, having changed it, wakes a sleeper.
pub(super) struct Word(AtomicU32);

impl Word {
    pub(super) const fn new(value: u32) -> Self {
        Self(AtomicU32::new(value))
    }

    /// Sleeps until [`wake_one`](Self::wake_one) picks this thread, unless
    /// the word no longer holds `expected`. It may also return for no
    /// reason, so the caller looks at the word again.
    pub(super) fn wait(&self, expected: u32) {
        // The kernel compares and sleeps in one step. A wake, another
        // value and a signal all send the caller back to the word, so
        // the result has nothing to add.
        // SAFETY: The word outlives the call, and a null timeout waits
        // without one.
        unsafe {
            libc::syscall(
                libc::SYS_futex,
                self.0.as_ptr(),
                libc::FUTEX_WAIT | libc::FUTEX_PRIVATE_FLAG,
                expected,
                ptr::null::<libc::timespec>(),
            );
        }
    }

    /// Wakes one thread asleep in [`wait`](Self::wait), if there is one.
    /// The caller has already changed the word.
    #[cold]
    #[inline(never)]
    pub(super) fn wake_one(&self) {
        // SAFETY: The word outlives the call. The kernel uses its address
        // as a key and does not read it.
        unsafe {
            libc::syscall(
                libc::SYS_futex,
                self.0.as_ptr(),
                libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG,
                1,
            );
        }
    }
}

impl Deref for Word {
    type Target = AtomicU32;

    #[inline]
    fn deref(&self) -> &AtomicU32 {
        &self.0
    }
}
