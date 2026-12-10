use std::sync::atomic::Ordering;

use crate::sync::AtomicU8;

const EMPTY: u8 = 0;
const PARKED: u8 = 1;
const NOTIFIED: u8 = 2;

/// A sticky unpark permit for an engine with a separate kernel wake event.
///
/// Only the engine thread consumes permits and enters or leaves the parked
/// state. Other threads may unpark at any time. A kernel wake only interrupts
/// the wait: it may arrive after its permit has been consumed and does not
/// itself count as a permit.
#[derive(Debug)]
pub struct ParkPermit {
    state: AtomicU8,
}

impl ParkPermit {
    /// Starts awake with no pending permit.
    #[inline]
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: AtomicU8::new(EMPTY),
        }
    }

    /// Checks for a pending permit without consuming it.
    #[inline]
    pub fn is_notified(&self) -> bool {
        self.state.load(Ordering::Acquire) == NOTIFIED
    }

    /// Checks whether the engine has committed to a wait, for backend tests.
    #[doc(hidden)]
    #[inline]
    pub fn is_parked(&self) -> bool {
        self.state.load(Ordering::Acquire) == PARKED
    }

    /// Consumes a pending permit and returns `false`, or marks the engine as
    /// about to wait and returns `true`. Call only when not already parked.
    #[inline]
    pub fn begin_park(&self) -> bool {
        if self
            .state
            .compare_exchange(EMPTY, PARKED, Ordering::SeqCst, Ordering::Acquire)
            .is_ok()
        {
            return true;
        }
        // Acquire from the latest unpark, including one that arrived after
        // the failed compare-exchange.
        self.state.swap(EMPTY, Ordering::SeqCst);
        false
    }

    /// Leaves the parked state, returning whether an unpark was consumed.
    /// Pairs with a `begin_park` that returned `true`, even on a wait error.
    #[inline]
    pub fn end_park(&self) -> bool {
        self.state.swap(EMPTY, Ordering::SeqCst) == NOTIFIED
    }

    /// Takes a pending permit on a nonblocking turn. Call only when not parked.
    #[inline]
    pub fn consume_notified(&self) -> bool {
        self.is_notified() && self.state.swap(EMPTY, Ordering::SeqCst) == NOTIFIED
    }

    /// Publishes a permit, calling `wake` only if the engine was parked.
    /// Several unparks before consumption coalesce into one permit.
    #[inline]
    pub fn unpark(&self, wake: impl FnOnce()) {
        if self.state.swap(NOTIFIED, Ordering::SeqCst) == PARKED {
            wake();
        }
    }
}

impl Default for ParkPermit {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(all(test, not(ruio_loom)))]
mod tests {
    use super::ParkPermit;

    #[test]
    fn unparks_while_awake_coalesce_without_posting() {
        let permit = ParkPermit::new();
        assert!(!permit.consume_notified());
        for _ in 0..2 {
            permit.unpark(|| panic!("posted a wake while awake"));
            assert!(permit.is_notified());
        }
        assert!(permit.consume_notified());
        assert!(!permit.consume_notified());
        assert!(permit.begin_park());
        assert!(!permit.end_park());
    }

    #[test]
    fn unparks_while_parked_post_once() {
        let permit = ParkPermit::new();
        assert!(permit.begin_park());
        let mut posts = 0;
        for _ in 0..2 {
            permit.unpark(|| posts += 1);
        }
        assert_eq!(posts, 1);
        assert!(permit.end_park());
        assert!(!permit.is_notified());
    }
}

#[cfg(all(test, ruio_loom))]
mod loom_tests;
