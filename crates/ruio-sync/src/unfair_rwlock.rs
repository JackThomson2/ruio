//! Unfair, non-poisoning reader-writer exclusion for threads.

use std::cell::UnsafeCell;
use std::fmt;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};

use crate::TryLockError;
use crate::sync::atomic::Ordering;
use crate::sync::{const_fn, spin_briefly};
use crate::word::Word;

#[cfg(all(test, ruio_loom))]
mod loom_tests;
#[cfg(all(test, not(ruio_loom), not(target_family = "wasm")))]
mod tests;

// The low 30 bits of the state count the readers, and are all set while a
// writer holds the lock: `WRITER` is that count and the mask of those bits.
const READER: u32 = 1;
const WRITER: u32 = (1 << 30) - 1;
const MAX_READERS: u32 = WRITER - 1;
// A reader may be asleep on the state: whoever leaves the lock free wakes
// them all, unless it wakes a writer instead.
const READERS_WAITING: u32 = 1 << 30;
// A writer may be asleep on `writer_notify`: whoever leaves the lock free
// wakes one.
const WRITERS_WAITING: u32 = 1 << 31;
const WAITING: u32 = READERS_WAITING | WRITERS_WAITING;

#[inline]
fn is_unlocked(state: u32) -> bool {
    state & WRITER == 0
}

// A reader joins only a lock that no writer holds and nobody sleeps on:
// a sleeping writer goes first, and the readers' mark outlasts the
// writers' only while a release is still choosing whom to wake. The marks
// lie above the count, so one comparison says all of it, and that the
// count has room.
#[inline]
fn is_read_lockable(state: u32) -> bool {
    state < MAX_READERS
}

// Only `state` says who holds the lock. Readers sleep on it. Writers
// sleep on `writer_notify` instead, because readers come and go on the
// state under them; it counts the wakes sent to writers, so that one
// about to sleep cannot miss a wake sent since it last looked.
struct RawRwLock {
    state: Word,
    writer_notify: Word,
}

impl RawRwLock {
    const_fn! {
        const fn new() -> Self {
            Self {
                state: Word::new(0),
                writer_notify: Word::new(0),
            }
        }
    }

    #[inline]
    fn try_read(&self) -> bool {
        let mut state = self.state.load(Ordering::Relaxed);
        while is_read_lockable(state) {
            match self.state.compare_exchange_weak(
                state,
                state + READER,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(current) => state = current,
            }
        }
        false
    }

    // An idle lock is taken in one exchange, without reading it first.
    #[inline]
    fn try_write_idle(&self) -> bool {
        self.state
            .compare_exchange(0, WRITER, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
    }

    // A writer takes a free lock whoever waits for it. The marks stay: the
    // sleepers they stand for are still owed a wake.
    #[inline]
    fn try_write(&self) -> bool {
        let mut state = self.state.load(Ordering::Relaxed);
        while is_unlocked(state) {
            match self.state.compare_exchange_weak(
                state,
                state | WRITER,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(current) => state = current,
            }
        }
        false
    }

    #[inline(never)]
    fn read_slow(&self) {
        // Spin only while nobody is asleep. A reader cannot pass a mark,
        // and a release clears the readers' own only as it wakes them, so
        // behind a mark sleeping misses nothing. Spinning would: it tries
        // the lock only between waits, the last as long as a short hold.
        if self.state.load(Ordering::Relaxed) & WAITING == 0 && spin_briefly(|| self.try_read()) {
            return;
        }

        let mut state = self.state.load(Ordering::Relaxed);
        loop {
            if is_read_lockable(state) {
                match self.state.compare_exchange_weak(
                    state,
                    state + READER,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => return,
                    Err(current) => state = current,
                }
                continue;
            }
            assert!(
                state & WRITER != MAX_READERS,
                "UnfairRwLock reader count overflow"
            );

            // Mark the state before sleeping on it. A release that owes
            // the readers a wake clears the mark first, so either the
            // wait sees the state change or the wake finds us asleep.
            if state & READERS_WAITING == 0
                && let Err(current) = self.state.compare_exchange(
                    state,
                    state | READERS_WAITING,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
            {
                state = current;
                continue;
            }
            self.state.wait(state | READERS_WAITING);
            state = self.state.load(Ordering::Relaxed);
        }
    }

    #[inline(never)]
    fn write_slow(&self) {
        if spin_briefly(|| self.try_write()) {
            return;
        }

        // Once we have marked the state, other writers may be asleep
        // behind the same mark, and nothing tells us whether we are the
        // last. So the mark stays when we take the lock, and our own
        // release makes a wake call that may find nobody.
        let mut rearm = 0;
        let mut state = self.state.load(Ordering::Relaxed);
        loop {
            if is_unlocked(state) {
                match self.state.compare_exchange_weak(
                    state,
                    state | WRITER | rearm,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => return,
                    Err(current) => state = current,
                }
                continue;
            }

            if state & WRITERS_WAITING == 0
                && let Err(current) = self.state.compare_exchange(
                    state,
                    state | WRITERS_WAITING,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
            {
                state = current;
                continue;
            }
            rearm = WRITERS_WAITING;

            // Read the count of wakes before looking at the state again.
            // A release clears the mark and then counts its wake: if the
            // state still shows the mark, the count read here is the one
            // before that wake, and the wait will see it move.
            let wakes = self.writer_notify.load(Ordering::Acquire);
            state = self.state.load(Ordering::Relaxed);
            if is_unlocked(state) || state & WRITERS_WAITING == 0 {
                continue;
            }
            self.writer_notify.wait(wakes);
            state = self.state.load(Ordering::Relaxed);
        }
    }

    #[inline]
    fn read_unlock(&self) {
        let state = self.state.fetch_sub(READER, Ordering::Release) - READER;
        // A reader sleeps only behind a writer, so the last reader out has
        // somebody to wake only if a writer waits.
        if is_unlocked(state) && state & WRITERS_WAITING != 0 {
            self.wake(state);
        }
    }

    #[inline]
    fn write_unlock(&self) {
        let state = self.state.fetch_sub(WRITER, Ordering::Release) - WRITER;
        // Only the marks can be left.
        if state != 0 {
            self.wake(state);
        }
    }

    /// Wakes those a release has left the lock free for: one writer, or
    /// every reader if no writer was asleep. `state` is the marks the
    /// release found.
    #[cold]
    #[inline(never)]
    fn wake(&self, mut state: u32) {
        // Each step claims the marks it acts on. A claim fails if a reader
        // has come to wait as well, which the next step handles, or if a
        // writer has taken the lock: the marks are then its to honour when
        // it releases, and there is nothing left to do here.
        if state == WRITERS_WAITING {
            match self
                .state
                .compare_exchange(state, 0, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => {
                    self.wake_writer();
                    return;
                }
                Err(current) => state = current,
            }
        }

        if state == READERS_WAITING | WRITERS_WAITING {
            if self
                .state
                .compare_exchange(state, READERS_WAITING, Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
            {
                return;
            }
            // A writer that was asleep takes over: no reader passes the
            // readers' mark, so a writer takes the lock next, and its
            // release finds the mark.
            if self.wake_writer() {
                return;
            }
            state = READERS_WAITING;
        }

        if state == READERS_WAITING
            && self
                .state
                .compare_exchange(state, 0, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            self.state.wake_all();
        }
    }

    fn wake_writer(&self) -> bool {
        self.writer_notify.fetch_add(1, Ordering::Release);
        self.writer_notify.wake_one()
    }
}

/// A blocking reader-writer lock that favors throughput over fairness, and
/// writers over readers.
///
/// Any number of readers hold the lock together, or one writer holds it
/// alone. A reader does not pass a writer that is asleep waiting for the
/// lock, and a release wakes a writer before any reader. That is all the
/// order there is: a running thread can take a free lock ahead of those a
/// release has just woken, a writer ahead of every sleeper, even
/// immediately after releasing it. A steady stream of writers can
/// therefore starve readers and other writers, and a thread that keeps
/// reading can keep a woken writer out. Use it for short synchronous
/// critical sections, not across `.await`. For FIFO admission without
/// blocking the executor thread, use [`crate::RwLock`].
///
/// A panic releases the lock without poisoning it. The next caller can
/// observe any changes made before the panic.
///
/// ```
/// use ruio_sync::UnfairRwLock;
///
/// let limit = UnfairRwLock::new(1);
/// let first = limit.read();
/// let second = limit.read();
/// assert_eq!(*first + *second, 2);
/// assert!(limit.try_write().is_err());
/// drop((first, second));
/// *limit.write() += 1;
/// assert_eq!(*limit.try_read().unwrap(), 2);
/// ```
pub struct UnfairRwLock<T: ?Sized> {
    raw: RawRwLock,
    data: UnsafeCell<T>,
}

// SAFETY: Readers on several threads share the value, and a writer on any
// of them borrows it exclusively, so it must be both Sync and Send.
unsafe impl<T: ?Sized + Send + Sync> Sync for UnfairRwLock<T> {}

impl<T> UnfairRwLock<T> {
    const_fn! {
        /// Creates an unlocked lock containing `value`.
        pub const fn new(value: T) -> Self {
            Self {
                raw: RawRwLock::new(),
                data: UnsafeCell::new(value),
            }
        }
    }

    /// Consumes the lock, returning its value.
    pub fn into_inner(self) -> T {
        self.data.into_inner()
    }
}

impl<T: ?Sized> UnfairRwLock<T> {
    /// Locks for shared access, blocking the current thread if necessary.
    ///
    /// The lock is not recursive. A thread that reads again while it holds
    /// a read guard can deadlock, behind a writer that came to wait in
    /// between.
    ///
    /// # Panics
    ///
    /// Panics if more than 2<sup>30</sup> - 2 read guards would exist.
    #[inline]
    pub fn read(&self) -> UnfairRwLockReadGuard<'_, T> {
        if !self.raw.try_read() {
            self.raw.read_slow();
        }
        self.read_guard()
    }

    /// Attempts to lock for shared access without waiting, returning
    /// [`TryLockError`] if a writer holds the lock or is asleep waiting for
    /// it.
    #[inline]
    pub fn try_read(&self) -> Result<UnfairRwLockReadGuard<'_, T>, TryLockError> {
        if !self.raw.try_read() {
            return Err(TryLockError(()));
        }
        Ok(self.read_guard())
    }

    /// Locks for exclusive access, blocking the current thread if
    /// necessary.
    ///
    /// The lock is not recursive. Locking it on a thread that holds either
    /// guard deadlocks.
    #[inline]
    pub fn write(&self) -> UnfairRwLockWriteGuard<'_, T> {
        if !self.raw.try_write_idle() {
            self.raw.write_slow();
        }
        self.write_guard()
    }

    /// Attempts to lock for exclusive access without waiting, returning
    /// [`TryLockError`] if the lock is held.
    #[inline]
    pub fn try_write(&self) -> Result<UnfairRwLockWriteGuard<'_, T>, TryLockError> {
        if !self.raw.try_write() {
            return Err(TryLockError(()));
        }
        Ok(self.write_guard())
    }

    #[inline]
    fn read_guard(&self) -> UnfairRwLockReadGuard<'_, T> {
        UnfairRwLockReadGuard {
            lock: self,
            marker: PhantomData,
        }
    }

    #[inline]
    fn write_guard(&self) -> UnfairRwLockWriteGuard<'_, T> {
        UnfairRwLockWriteGuard {
            lock: self,
            marker: PhantomData,
        }
    }

    /// Borrows the value without locking, using exclusive access to the
    /// lock.
    pub fn get_mut(&mut self) -> &mut T {
        self.data.get_mut()
    }
}

impl<T: Default> Default for UnfairRwLock<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for UnfairRwLock<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("UnfairRwLock");
        match self.try_read() {
            Ok(guard) => d.field("data", &&*guard),
            Err(_) => d.field("data", &"<locked>"),
        }
        .finish()
    }
}

/// Shared access to a value protected by an [`UnfairRwLock`].
///
/// Dropping the guard releases its share of the lock. Like
/// [`std::sync::RwLockReadGuard`], the guard cannot be sent to another
/// thread.
#[must_use = "dropping the guard immediately unlocks the lock"]
pub struct UnfairRwLockReadGuard<'a, T: ?Sized> {
    lock: &'a UnfairRwLock<T>,
    marker: PhantomData<std::sync::RwLockReadGuard<'a, T>>,
}

impl<T: ?Sized> Deref for UnfairRwLockReadGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: The guard keeps writers out throughout this borrow.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T: ?Sized> Drop for UnfairRwLockReadGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.lock.raw.read_unlock();
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for UnfairRwLockReadGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        T::fmt(self, f)
    }
}

/// Exclusive access to a value protected by an [`UnfairRwLock`].
///
/// Dropping the guard releases the lock. Like
/// [`std::sync::RwLockWriteGuard`], the guard cannot be sent to another
/// thread.
#[must_use = "dropping the guard immediately unlocks the lock"]
pub struct UnfairRwLockWriteGuard<'a, T: ?Sized> {
    lock: &'a UnfairRwLock<T>,
    marker: PhantomData<std::sync::RwLockWriteGuard<'a, T>>,
}

impl<T: ?Sized> Deref for UnfairRwLockWriteGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: The guard keeps every other thread out throughout this
        // borrow.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T: ?Sized> DerefMut for UnfairRwLockWriteGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: We hold the only guard and borrow it exclusively.
        unsafe { &mut *self.lock.data.get() }
    }
}

impl<T: ?Sized> Drop for UnfairRwLockWriteGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.lock.raw.write_unlock();
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for UnfairRwLockWriteGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        T::fmt(self, f)
    }
}
