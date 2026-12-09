//! Native counterparts to the atomic and checked cells in the handoff model.

pub(super) use std::{cell::UnsafeCell, sync::atomic::AtomicUsize};

/// Keep each access inside the closure so Loom can track its full duration.
pub(super) trait CellAccess<T> {
    fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R;
    fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R;
}

impl<T> CellAccess<T> for UnsafeCell<T> {
    #[inline]
    fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
        f(self.get().cast_const())
    }

    #[inline]
    fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
        f(self.get())
    }
}
