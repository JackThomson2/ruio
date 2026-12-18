//! Runtime-agnostic async synchronization primitives and channels for `ruio`.
//!
//! All primitives work on `ruio`, Tokio, `futures::executor`, and plain threads,
//! and build for `wasm32-unknown-unknown`. The only mandatory third-party
//! dependency is `libc`, on Linux and Android, for the futex under
//! [`UnfairMutex`] and [`UnfairRwLock`].
//!
//! - Channels: [`mpsc`] (bounded and unbounded), [`oneshot`], [`broadcast`],
//!   [`watch`], plus single-thread zero-atomic [`local`] channels.
//! - Synchronization: [`Mutex`], [`RwLock`], [`Semaphore`], [`Notify`],
//!   [`OnceCell`], [`Barrier`], [`CancellationToken`], and [`TaskTracker`].
//! - Blocking synchronization for threads: [`UnfairMutex`] and
//!   [`UnfairRwLock`].
//! - Cooperative scheduling: [`coop`].

use std::fmt;

pub mod barrier;
pub(crate) mod blocking;
pub mod broadcast;
pub mod cancellation_token;
pub mod coop;
mod future;
#[cfg(feature = "futures")]
mod futures_impls;
pub mod local;
pub mod mpsc;
pub mod mutex;
pub mod notify;
pub mod once_cell;
pub mod oneshot;
// The park models exercise the lock protocol, not every wrapper method.
#[cfg_attr(all(test, ruio_loom), allow(dead_code))]
pub(crate) mod park;
pub mod rwlock;
pub mod semaphore;
mod sync;
pub mod task_tracker;
pub mod unfair_mutex;
pub mod unfair_rwlock;
pub mod watch;
mod word;

pub use barrier::{Barrier, BarrierWait, BarrierWaitResult};
/// Alias for [`BarrierWait`], matching `ruio`'s original barrier future name.
pub type Wait<'a> = BarrierWait<'a>;

pub use cancellation_token::{
    CancellationToken, DropGuard, DropGuardRef, WaitForCancellationFuture,
    WaitForCancellationFutureOwned,
};
/// Alias for [`WaitForCancellationFuture`], matching `ruio`'s original name.
pub type WaitForCancellation<'a> = WaitForCancellationFuture<'a>;
/// Alias for [`WaitForCancellationFutureOwned`], matching `ruio`'s original name.
pub type WaitForCancellationOwned = WaitForCancellationFutureOwned;

pub use mutex::{MappedMutexGuard, Mutex, MutexGuard, OwnedMappedMutexGuard, OwnedMutexGuard};
pub use notify::{Notified, Notify, OwnedNotified};
pub use once_cell::{OnceCell, SetError};
pub use rwlock::{
    OwnedRwLockMappedWriteGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock,
    RwLockMappedWriteGuard, RwLockReadGuard, RwLockWriteGuard,
};
pub use semaphore::{
    Acquire, AcquireError, AcquireOwned, OwnedSemaphorePermit, Semaphore, SemaphorePermit,
    TryAcquireError,
};
pub use task_tracker::{TaskTracker, TaskTrackerToken, TaskTrackerWaitFuture, TrackedFuture};
pub use unfair_mutex::{UnfairMutex, UnfairMutexGuard};
pub use unfair_rwlock::{UnfairRwLock, UnfairRwLockReadGuard, UnfairRwLockWriteGuard};

/// Error returned from `try_lock`, `try_read`, and `try_write` when a lock is
/// currently held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TryLockError(pub(crate) ());

impl fmt::Display for TryLockError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "operation would block")
    }
}

impl std::error::Error for TryLockError {}

#[cfg(all(test, not(ruio_loom), not(target_family = "wasm")))]
macro_rules! poll_once {
    ($fut:expr) => {{
        let mut fut = $fut;
        std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(std::pin::Pin::new(&mut fut), cx))
        })
        .await
    }};
}

#[cfg(all(test, not(ruio_loom), not(target_family = "wasm")))]
pub(crate) use poll_once;

#[cfg(all(test, not(target_family = "wasm")))]
pub(crate) mod test_rt {
    use std::future::{Future, poll_fn};
    use std::pin::pin;
    use std::task::Poll;

    /// Keep the same participants and assertions while doing less work in
    /// the interpreter.
    #[cfg(not(ruio_loom))]
    pub(crate) const fn repetitions<T: Copy>(native: T, interpreted: T) -> T {
        if cfg!(miri) { interpreted } else { native }
    }

    #[cfg(not(ruio_loom))]
    pub(crate) fn block_on<F: Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("current-thread test runtime")
            .block_on(future)
    }

    #[cfg(not(ruio_loom))]
    pub(crate) fn block_on_mt<F: Future>(workers: usize, future: F) -> F::Output {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .enable_time()
            .build()
            .expect("multi-thread test runtime")
            .block_on(future)
    }

    /// Threads that a test must find asleep before it goes on, by the
    /// kernel's account: where a lock's sleepers are the kernel's to keep,
    /// only `/proc` says which threads sleep.
    #[cfg(all(
        not(ruio_loom),
        not(miri),
        any(target_os = "linux", target_os = "android")
    ))]
    pub(crate) mod sleepers {
        use std::fs;
        use std::path::{Path, PathBuf};
        use std::sync::Mutex;
        use std::thread;

        /// The `/proc` directories of the threads that have entered.
        pub(crate) struct Sleepers {
            count: usize,
            tasks: Mutex<Vec<PathBuf>>,
        }

        impl Sleepers {
            /// For `count` threads to enter.
            pub(crate) fn new(count: usize) -> Self {
                Self {
                    count,
                    tasks: Mutex::new(Vec::new()),
                }
            }

            /// Names the calling thread as a sleeper. From here on it must
            /// have nowhere to sleep but in the call under test.
            pub(crate) fn enter(&self) {
                let own = fs::read_link("/proc/thread-self").expect("a /proc that names threads");
                self.tasks
                    .lock()
                    .unwrap()
                    .push(Path::new("/proc").join(own));
            }

            /// Waits until every sleeper has entered and is asleep.
            pub(crate) fn wait(&self) {
                loop {
                    let tasks = self.tasks.lock().unwrap();
                    if tasks.len() == self.count && tasks.iter().all(|task| asleep(task)) {
                        return;
                    }
                    drop(tasks);
                    thread::yield_now();
                }
            }
        }

        /// Whether the kernel reports the thread with this `/proc` directory
        /// asleep.
        fn asleep(task: &Path) -> bool {
            // "pid (name) state ...", where the name may hold a parenthesis too.
            fs::read_to_string(task.join("stat")).is_ok_and(|stat| {
                stat.rsplit_once(") ")
                    .is_some_and(|(_, rest)| rest.starts_with('S'))
            })
        }
    }

    pub(crate) async fn join_biased<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
        let mut a = pin!(a);
        let mut b = pin!(b);
        let mut out_a = None;
        let mut out_b = None;
        poll_fn(|cx| {
            if out_a.is_none()
                && let Poll::Ready(v) = a.as_mut().poll(cx)
            {
                out_a = Some(v);
            }
            if out_b.is_none()
                && let Poll::Ready(v) = b.as_mut().poll(cx)
            {
                out_b = Some(v);
            }
            if out_a.is_some() && out_b.is_some() {
                Poll::Ready((out_a.take().unwrap(), out_b.take().unwrap()))
            } else {
                Poll::Pending
            }
        })
        .await
    }

    #[cfg(not(ruio_loom))]
    pub(crate) async fn race_biased<A: Future, B: Future>(
        a: A,
        b: B,
    ) -> Result<A::Output, B::Output> {
        let mut a = pin!(a);
        let mut b = pin!(b);
        poll_fn(|cx| {
            if let Poll::Ready(v) = a.as_mut().poll(cx) {
                return Poll::Ready(Ok(v));
            }
            if let Poll::Ready(v) = b.as_mut().poll(cx) {
                return Poll::Ready(Err(v));
            }
            Poll::Pending
        })
        .await
    }
}
