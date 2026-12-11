//! Task-local values: a value a future and everything it awaits can read,
//! without passing it down.
//!
//! [`task_local!`](crate::task_local!) declares a key, and
//! [`LocalKey::scope`] gives a future a value for it. While that future is
//! polled, and only then, [`LocalKey::with`] finds the value from anywhere
//! on the thread; tasks that take turns on a thread each find their own.
//!
//! ```
//! ruio_executor::task_local! {
//!     static REQUEST: u32;
//! }
//!
//! async fn handle() -> u32 {
//!     ruio_executor::yield_now().await;
//!     REQUEST.get()
//! }
//!
//! # ruio_executor::Runtime::new()?.block_on(async {
//! let first = ruio_executor::spawn(REQUEST.scope(1, handle()));
//! let second = ruio_executor::spawn(REQUEST.scope(2, handle()));
//! assert_eq!((first.await.unwrap(), second.await.unwrap()), (1, 2));
//! # });
//! # Ok::<(), std::io::Error>(())
//! ```
//!
//! The value stays in the [`Scope`] that was given it. A poll of the scope
//! puts a pointer to it in a thread-local of the key's and takes the
//! pointer out again as it returns, so a poll costs two writes of a
//! pointer whatever the value's size, and a read costs one load and a
//! check that there is a value. The key is named by a type, so the
//! thread-local is a constant of the code that uses it, wherever the key
//! was declared.

use std::cell::Cell;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll};
use std::thread;

/// The type that names a key, which [`task_local!`](crate::task_local!)
/// declares with the key.
pub trait Key: 'static {
    /// What the key's value is.
    type Value: 'static;

    /// Where a thread has the value while a scope of the key is polled
    /// on it.
    #[doc(hidden)]
    const SLOT: &'static thread::LocalKey<Slot<Self::Value>>;
}

/// A thread's pointer to a key's value: null, or the value of the scope
/// being polled. Only this module reads or writes it, so that what it
/// reads is one or the other whoever declared the key.
#[doc(hidden)]
pub struct Slot<T>(Cell<*const T>);

impl<T> Slot<T> {
    /// A slot with no value.
    pub const fn new() -> Self {
        Self(Cell::new(ptr::null()))
    }
}

impl<T> Default for Slot<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> fmt::Debug for Slot<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Slot").finish_non_exhaustive()
    }
}

/// A key for a task-local value, which [`task_local!`](crate::task_local!)
/// declares.
pub struct LocalKey<K>(PhantomData<K>);

/// Puts back the pointer a thread had for a key.
struct Restore<K: Key>(*const K::Value);

impl<K: Key> Drop for Restore<K> {
    #[inline(always)]
    fn drop(&mut self) {
        K::SLOT.with(|slot| slot.0.set(self.0));
    }
}

impl<K: Key> LocalKey<K> {
    /// The key that `K` names.
    #[doc(hidden)]
    pub const fn new() -> Self {
        Self(PhantomData)
    }

    /// Has the thread find `value` for this key until the guard returned
    /// is dropped.
    ///
    /// # Safety
    ///
    /// `value` is live, and neither moved nor written, until then.
    #[inline(always)]
    unsafe fn publish(value: *const K::Value) -> Restore<K> {
        Restore(K::SLOT.with(|slot| slot.0.replace(value)))
    }

    /// A future that runs `future` with `value` as the key's value:
    /// whatever `future` runs finds it while the scope is polled, and while
    /// `future` is dropped. A scope inside another of the same key hides
    /// the outer value for as long as it is polled.
    #[inline]
    pub fn scope<F: Future>(&'static self, value: K::Value, future: F) -> Scope<K, F> {
        Scope {
            value,
            future: ManuallyDrop::new(future),
        }
    }

    /// Runs `f` with `value` as the key's value, and gives what `f` gives.
    #[inline]
    pub fn sync_scope<R>(&'static self, value: K::Value, f: impl FnOnce() -> R) -> R {
        // SAFETY: the value is borrowed until the guard is dropped, which
        // is before it is.
        let _restore = unsafe { Self::publish(&raw const value) };
        f()
    }

    /// Runs `f` on the key's value.
    ///
    /// # Panics
    ///
    /// If the caller is not running inside a scope of the key.
    #[inline]
    #[track_caller]
    pub fn with<R>(&'static self, f: impl FnOnce(&K::Value) -> R) -> R {
        match self.try_with(f) {
            Ok(result) => result,
            Err(error) => panic!("{error}"),
        }
    }

    /// Runs `f` on the key's value, if the caller is running inside a scope
    /// of the key.
    ///
    /// # Errors
    ///
    /// If it is not.
    #[inline]
    pub fn try_with<R>(&'static self, f: impl FnOnce(&K::Value) -> R) -> Result<R, AccessError> {
        let value = K::SLOT.with(|slot| slot.0.get());
        if value.is_null() {
            return Err(AccessError(()));
        }
        // SAFETY: a scope leaves its pointer in the slot only while it
        // keeps the value in place and unwritten, and `f` cannot keep the
        // reference past its return.
        Ok(f(unsafe { &*value }))
    }

    /// A clone of the key's value.
    ///
    /// # Panics
    ///
    /// If the caller is not running inside a scope of the key.
    #[inline]
    #[track_caller]
    pub fn get(&'static self) -> K::Value
    where
        K::Value: Clone,
    {
        self.with(Clone::clone)
    }
}

impl<K> fmt::Debug for LocalKey<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalKey").finish_non_exhaustive()
    }
}

/// The future of [`LocalKey::scope`].
pub struct Scope<K: Key, F> {
    value: K::Value,
    /// Dropped by hand, while the value can still be found.
    future: ManuallyDrop<F>,
}

impl<K: Key, F: Future> Future for Scope<K, F> {
    type Output = F::Output;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        // SAFETY: nothing moves out of the scope through this reference.
        let this = unsafe { self.get_unchecked_mut() };
        // SAFETY: the value is borrowed, apart from the future, until the
        // guard is dropped as this returns.
        let _restore = unsafe { LocalKey::<K>::publish(&raw const this.value) };
        // SAFETY: the future is pinned with the scope.
        let future = unsafe { Pin::new_unchecked(&mut *this.future) };
        future.poll(cx)
    }
}

impl<K: Key, F> Drop for Scope<K, F> {
    fn drop(&mut self) {
        // SAFETY: the value is borrowed, apart from the future, until the
        // guard is dropped as this returns, before the value is.
        let _restore = unsafe { LocalKey::<K>::publish(&raw const self.value) };
        // SAFETY: the future is dropped where it is, and not used again.
        unsafe { ManuallyDrop::drop(&mut self.future) };
    }
}

impl<K: Key, F> fmt::Debug for Scope<K, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scope").finish_non_exhaustive()
    }
}

/// The error of [`LocalKey::try_with`] outside a scope of its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AccessError(());

impl fmt::Display for AccessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a task-local value was read outside a scope of its key")
    }
}

impl Error for AccessError {}

/// Declares keys for task-local values; see [the module](mod@crate::task_local).
///
/// ```
/// ruio_executor::task_local! {
///     /// The request a task is serving.
///     pub static REQUEST: u64;
///     static ATTEMPT: u32;
/// }
/// # fn main() {}
/// ```
///
/// Each key is a `static` of type [`LocalKey`](crate::task_local::LocalKey),
/// with the attributes and visibility written. Beside it the macro declares
/// a type of the same name, which names the key in that type.
#[macro_export]
macro_rules! task_local {
    () => {};
    ($(#[$attr:meta])* $vis:vis static $name:ident: $t:ty; $($rest:tt)*) => {
        $crate::task_local!($(#[$attr])* $vis static $name: $t);
        $crate::task_local!($($rest)*);
    };
    ($(#[$attr:meta])* $vis:vis static $name:ident: $t:ty) => {
        #[doc(hidden)]
        #[allow(non_camel_case_types)]
        #[derive(Debug)]
        $vis enum $name {}

        impl $crate::task_local::Key for $name {
            type Value = $t;

            const SLOT: &'static ::std::thread::LocalKey<$crate::task_local::Slot<$t>> = {
                ::std::thread_local! {
                    static SLOT: $crate::task_local::Slot<$t> =
                        const { $crate::task_local::Slot::new() };
                }
                &SLOT
            };
        }

        $(#[$attr])*
        $vis static $name: $crate::task_local::LocalKey<$name> =
            $crate::task_local::LocalKey::new();
    };
}
