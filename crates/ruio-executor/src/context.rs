//! The runtime the current thread is running, if any.

use std::ptr;
use std::rc::Rc;
use std::sync::Arc;

use crate::scheduler::{Scheduler, Shared};

/// The thread's current scheduler, null outside a runtime. The entry guard
/// owns the scheduler while its address is installed, including during runtime
/// shutdown.
#[cfg(not(all(test, ruio_loom)))]
mod active {
    use std::cell::Cell;
    use std::ptr;
    use std::thread::LocalKey;

    use ruio_engine::{Backing, FastPtr};

    use crate::scheduler::Scheduler;

    thread_local! {
        static FALLBACK: Cell<*const ()> = const { Cell::new(ptr::null()) };
    }

    /// Names [`FALLBACK`] as what backs [`ACTIVE`].
    struct Fallback;

    impl Backing for Fallback {
        const KEY: &'static LocalKey<Cell<*const ()>> = &FALLBACK;
    }

    static ACTIVE: FastPtr<Fallback> = FastPtr::new();

    #[inline(always)]
    pub(super) fn get() -> *const Scheduler {
        ACTIVE.get().cast::<Scheduler>()
    }

    #[inline(always)]
    pub(super) fn set(scheduler: *const Scheduler) {
        ACTIVE.set(scheduler.cast::<()>());
    }
}

/// In a model, Loom's thread-local: the model's threads share one operating
/// system thread, and so would share a standard one.
#[cfg(all(test, ruio_loom))]
mod active {
    use std::cell::Cell;
    use std::ptr;

    use crate::scheduler::Scheduler;

    loom::thread_local! {
        static ACTIVE: Cell<*const Scheduler> = Cell::new(ptr::null());
    }

    pub(super) fn get() -> *const Scheduler {
        ACTIVE.with(Cell::get)
    }

    pub(super) fn set(scheduler: *const Scheduler) {
        ACTIVE.with(|active| active.set(scheduler));
    }
}

/// Makes `scheduler` the thread's current one until the guard is dropped.
///
/// # Panics
///
/// If the thread is already running a runtime.
#[inline]
pub(crate) fn enter(scheduler: Rc<Scheduler>) -> Enter {
    enter_if_idle(scheduler)
        .expect("cannot run a ruio runtime from inside another one on the same thread")
}

/// Like [`enter`], but does nothing if the thread is running a runtime.
#[inline]
pub(crate) fn enter_if_idle(scheduler: Rc<Scheduler>) -> Option<Enter> {
    if !active::get().is_null() {
        return None;
    }
    active::set(Rc::as_ptr(&scheduler));
    Some(Enter {
        _scheduler: scheduler,
    })
}

/// Restores the thread to running no runtime when dropped.
pub(crate) struct Enter {
    _scheduler: Rc<Scheduler>,
}

impl Drop for Enter {
    #[inline]
    fn drop(&mut self) {
        // Clear the pointer before the guard releases its reference.
        active::set(ptr::null());
    }
}

/// Whether the current thread is inside a runtime.
#[inline]
pub(crate) fn is_active() -> bool {
    !active::get().is_null()
}

/// Runs `f` with the thread's current scheduler, if the thread is inside a
/// runtime.
#[inline]
pub(crate) fn with_current<R>(f: impl FnOnce(&Scheduler) -> R) -> Option<R> {
    let scheduler = active::get();
    if scheduler.is_null() {
        return None;
    }
    // SAFETY: the thread's block_on or shutdown holds the entry guard
    // around its callbacks. Its `Rc` keeps the scheduler alive throughout.
    Some(f(unsafe { &*scheduler }))
}

/// Runs `f` with the thread's current scheduler, if that is the one whose
/// shared part is at `owner`: the owner of what the address was taken from.
/// Compared by address, so that the caller need not keep a reference to the
/// shared part alive across `f`.
#[inline]
pub(crate) fn with_owner<R>(owner: *const Shared, f: impl FnOnce(&Scheduler) -> R) -> Option<R> {
    with_current(|scheduler| ptr::eq(Arc::as_ptr(scheduler.shared()), owner).then(|| f(scheduler)))
        .flatten()
}

/// Passes `value` to `on_owner` if the current thread is running the scheduler
/// whose shared part is at `owner`, and to `on_other` otherwise.
#[inline]
pub(crate) fn with_owner_or<T, R>(
    owner: *const Shared,
    value: T,
    on_owner: impl FnOnce(&Scheduler, T) -> R,
    on_other: impl FnOnce(T) -> R,
) -> R {
    let scheduler = active::get();
    if !scheduler.is_null() {
        // SAFETY: the thread's block_on or shutdown holds the entry guard
        // around its callbacks. Its `Rc` keeps the scheduler alive throughout.
        let scheduler = unsafe { &*scheduler };
        if ptr::eq(Arc::as_ptr(scheduler.shared()), owner) {
            return on_owner(scheduler, value);
        }
    }
    on_other(value)
}
