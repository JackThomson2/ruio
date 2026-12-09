use std::panic::{AssertUnwindSafe, catch_unwind};

/// Waking a task or releasing its waker runs application code. Do not let
/// its panic escape a framework callback, even if its panic payload panics
/// when dropped.
pub(super) fn run<T>(f: impl FnOnce() -> T) -> Option<T> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(value) => Some(value),
        Err(payload) => {
            if let Err(nested) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
                std::mem::forget(nested);
            }
            None
        }
    }
}
