//! Primitive costs without task scheduling, cross-core traffic or cooperative
//! yields. `ruio-bench sync` runs these on one pinned thread. The `micro`
//! channel round trips, barrier and cancellation rows include real task wakers.
//!
//! Locks and permits are borrowed, acquired and dropped in each step.
//! `mutex handoff` queues a second acquisition before releasing the first;
//! `mutex queue` queues two, which are served in turn, and `mutex cancel`
//! drops the queued acquisition instead.
//! `notify permit` consumes a permit stored before creating the future;
//! `notify before poll` stores it between creation and first poll. `notify
//! coalesced` publishes with a permit already stored and no consumer.
//! `notify wake` parks the waiter before `notify_one`; `notify broadcast`
//! observes a `notify_waiters` between creation and first poll.
//! `oneshot` includes creating the channel. `watch send` replaces the value
//! with no waiter; `watch wake` parks a receiver before the send.
//! `cancel rearm` repeatedly registers and drops a wait on one token. The
//! other cancellation rows include creating, cancelling and dropping a fresh
//! token, either untouched, after withdrawing a waiter, or with one to wake.

use std::future::Future;
use std::hint::black_box;
use std::io;
use std::pin::pin;

use futures_util::FutureExt;

use super::{Load, Micro, rate};

mod tokio_sync {
    pub(super) use tokio::sync::{Mutex, Notify, RwLock, Semaphore, oneshot, watch};
    pub(super) use tokio_util::sync::CancellationToken;
}

/// The two timed loops differ only in which implementation supplies the type.
macro_rules! pair {
    ($name:literal, |$sync:ident, $load:ident| $body:block) => {
        Micro {
            name: $name,
            ruio: |$load| {
                use ruio::sync as $sync;
                $body
            },
            tokio: Some(|$load| {
                use tokio_sync as $sync;
                $body
            }),
        }
    };
}

fn measure(load: &Load, step: impl AsyncFnMut()) -> io::Result<f64> {
    rate(load.measure, step)
        .now_or_never()
        .ok_or_else(|| io::Error::other("a benchmark step did not finish on its driving poll"))
}

fn park(wait: impl Future) {
    assert!(wait.now_or_never().is_none(), "waiter did not park");
}

pub(crate) const ALL: &[Micro] = &[
    pair!("mutex", |sync, load| {
        let lock = sync::Mutex::new(0_u64);
        let lock = black_box(&lock);
        measure(load, async || *lock.lock().await += 1)
    }),
    pair!("mutex handoff", |sync, load| {
        let lock = sync::Mutex::new(0_u64);
        let lock = black_box(&lock);
        measure(load, async || {
            let held = lock.lock().await;
            let mut next = pin!(lock.lock());
            park(next.as_mut());
            drop(held);
            *next.await += 1;
        })
    }),
    pair!("mutex queue", |sync, load| {
        let lock = sync::Mutex::new(0_u64);
        let lock = black_box(&lock);
        measure(load, async || {
            let held = lock.lock().await;
            let mut first = pin!(lock.lock());
            park(first.as_mut());
            let mut second = pin!(lock.lock());
            park(second.as_mut());
            drop(held);
            *first.await += 1;
            *second.await += 1;
        })
    }),
    pair!("mutex cancel", |sync, load| {
        let lock = sync::Mutex::new(0_u64);
        let lock = black_box(&lock);
        measure(load, async || {
            let held = lock.lock().await;
            park(lock.lock());
            drop(held);
        })
    }),
    pair!("rwlock read", |sync, load| {
        let lock = sync::RwLock::new(0_u64);
        let lock = black_box(&lock);
        measure(load, async || {
            black_box(*lock.read().await);
        })
    }),
    pair!("rwlock write", |sync, load| {
        let lock = sync::RwLock::new(0_u64);
        let lock = black_box(&lock);
        measure(load, async || *lock.write().await += 1)
    }),
    pair!("semaphore", |sync, load| {
        let sem = sync::Semaphore::new(1);
        let sem = black_box(&sem);
        measure(load, async || drop(sem.acquire().await.unwrap()))
    }),
    pair!("notify permit", |sync, load| {
        let notify = sync::Notify::new();
        let notify = black_box(&notify);
        measure(load, async || {
            notify.notify_one();
            notify.notified().await;
        })
    }),
    pair!("notify before poll", |sync, load| {
        let notify = sync::Notify::new();
        let notify = black_box(&notify);
        measure(load, async || {
            let wait = notify.notified();
            notify.notify_one();
            wait.await;
        })
    }),
    pair!("notify coalesced", |sync, load| {
        let notify = sync::Notify::new();
        let notify = black_box(&notify);
        notify.notify_one();
        measure(load, async || notify.notify_one())
    }),
    pair!("notify wake", |sync, load| {
        let notify = sync::Notify::new();
        let notify = black_box(&notify);
        measure(load, async || {
            let mut wait = pin!(notify.notified());
            park(wait.as_mut());
            notify.notify_one();
            wait.await;
        })
    }),
    pair!("notify broadcast", |sync, load| {
        let notify = sync::Notify::new();
        let notify = black_box(&notify);
        measure(load, async || {
            let wait = notify.notified();
            notify.notify_waiters();
            wait.await;
        })
    }),
    pair!("oneshot", |sync, load| {
        measure(load, async || {
            let (tx, rx) = sync::oneshot::channel();
            tx.send(1_u64).unwrap();
            black_box(rx.await.unwrap());
        })
    }),
    pair!("watch send", |sync, load| {
        let (tx, _rx) = sync::watch::channel(0_u64);
        measure(load, async || {
            black_box(tx.send_replace(1));
        })
    }),
    pair!("watch wake", |sync, load| {
        let (tx, mut rx) = sync::watch::channel(0_u64);
        measure(load, async || {
            let mut wait = pin!(rx.changed());
            park(wait.as_mut());
            black_box(tx.send_replace(1));
            wait.await.unwrap();
        })
    }),
    pair!("cancel rearm", |sync, load| {
        let token = sync::CancellationToken::new();
        measure(load, async || park(token.cancelled()))
    }),
    pair!("cancel fresh", |sync, load| {
        measure(load, async || {
            let token = sync::CancellationToken::new();
            black_box(&token).cancel();
        })
    }),
    pair!("cancel after disarm", |sync, load| {
        measure(load, async || {
            let token = sync::CancellationToken::new();
            park(token.cancelled());
            token.cancel();
        })
    }),
    pair!("cancel wake", |sync, load| {
        measure(load, async || {
            let token = sync::CancellationToken::new();
            let mut wait = pin!(token.cancelled());
            park(wait.as_mut());
            token.cancel();
            wait.await;
        })
    }),
];
