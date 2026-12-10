//! Monotonic [`Instant`] for `wasm32-unknown-unknown`, backed by the active
//! engine's monotonic clock (`Engine::monotonic_now`).
//!
//! `std::time::Instant::now()` panics in Rust's standard library on
//! `wasm32-unknown-unknown`, so `ruio::time::Instant` wraps the engine's
//! monotonic clock there while re-exporting `std::time::Instant` everywhere
//! else.

use std::ops::{Add, AddAssign, Sub, SubAssign};
use std::time::Duration;

use crate::engine::{Engine, Native};

/// A measurement of a monotonically nondecreasing clock on
/// `wasm32-unknown-unknown`, mirroring [`std::time::Instant`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant(Duration);

impl Instant {
    /// Returns an instant corresponding to "now" on the engine's monotonic
    /// clock.
    #[must_use]
    #[inline]
    pub fn now() -> Self {
        Self(<Native as Engine>::monotonic_now())
    }

    /// Returns the amount of time elapsed from another instant to this one,
    /// or zero if `earlier` is later than `self`.
    #[must_use]
    #[inline]
    pub fn duration_since(&self, earlier: Self) -> Duration {
        self.saturating_duration_since(earlier)
    }

    /// Returns the amount of time elapsed from another instant to this one,
    /// or `None` if `earlier` is later than `self`.
    #[must_use]
    #[inline]
    pub fn checked_duration_since(&self, earlier: Self) -> Option<Duration> {
        self.0.checked_sub(earlier.0)
    }

    /// Returns the amount of time elapsed from another instant to this one,
    /// or zero if `earlier` is later than `self`.
    #[must_use]
    #[inline]
    pub fn saturating_duration_since(&self, earlier: Self) -> Duration {
        self.0.saturating_sub(earlier.0)
    }

    /// Returns the amount of time elapsed since this instant was created.
    #[must_use]
    #[inline]
    pub fn elapsed(&self) -> Duration {
        Self::now().saturating_duration_since(*self)
    }

    /// Returns `Some(t)` where `t` is the time `self + duration` if `t` can
    /// be represented, or `None` otherwise.
    #[must_use]
    #[inline]
    pub fn checked_add(&self, duration: Duration) -> Option<Self> {
        self.0.checked_add(duration).map(Self)
    }

    /// Returns `Some(t)` where `t` is the time `self - duration` if `t` can
    /// be represented, or `None` otherwise.
    #[must_use]
    #[inline]
    pub fn checked_sub(&self, duration: Duration) -> Option<Self> {
        self.0.checked_sub(duration).map(Self)
    }
}

impl Add<Duration> for Instant {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Duration) -> Self {
        self.checked_add(rhs)
            .expect("overflow when adding duration to instant")
    }
}

impl AddAssign<Duration> for Instant {
    #[inline]
    fn add_assign(&mut self, rhs: Duration) {
        *self = *self + rhs;
    }
}

impl Sub<Duration> for Instant {
    type Output = Self;

    #[inline]
    fn sub(self, rhs: Duration) -> Self {
        self.checked_sub(rhs)
            .expect("overflow when subtracting duration from instant")
    }
}

impl SubAssign<Duration> for Instant {
    #[inline]
    fn sub_assign(&mut self, rhs: Duration) {
        *self = *self - rhs;
    }
}

impl Sub<Instant> for Instant {
    type Output = Duration;

    #[inline]
    fn sub(self, rhs: Self) -> Duration {
        self.saturating_duration_since(rhs)
    }
}
