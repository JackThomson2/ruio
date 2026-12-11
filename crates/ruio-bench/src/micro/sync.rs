//! Primitive costs without task scheduling, cross-core traffic or cooperative
//! yields. `ruio-bench sync` runs these on one pinned thread. The `micro`
//! channel round trips, barrier and cancellation rows include real task wakers.
//!
//! Locks and permits are borrowed, acquired and dropped in each step.
//! `mutex handoff` queues a second acquisition before releasing the first;
//! `mutex queue` queues two, which are served in turn, and `mutex cancel`
//! drops the queued acquisition instead.
//! `rwlock write handoff` queues a writer behind a writer. `rwlock read
//! wake` parks a reader behind a writer, and `rwlock write wake` a writer
//! behind a reader, before the holder releases. `rwlock downgrade` turns an
//! uncontended write guard into a read guard. `rwlock cancel` drops a reader
//! queued behind a writer before the writer releases.
//! `notify permit` consumes a permit stored before creating the future;
//! `notify before poll` stores it between creation and first poll. `notify
//! coalesced` publishes with a permit already stored and no consumer.
//! `notify wake` parks the waiter before `notify_one`; `notify broadcast`
//! observes a `notify_waiters` between creation and first poll.
//! Each `broadcast` step publishes one value. `ready` reads it back on one
//! subscription, `fanout` on four, and `wake` parks the reader before the
//! send. `overwrite` keeps a subscriber alive but never drains the ring.
//! MPSC `ready` steps send and receive one message; `wake` parks the receiver
//! first. `bounded full` parks a sender behind 64 buffered messages, then
//! receives one and completes the send. Each MPSC `batch` step enqueues
//! 64 messages and takes them with `recv_many` into a reused buffer;
//! `unbounded backlog` receives that batch one message at a time.
//! `bounded closed` waits on an already-closed channel; `bounded closed
//! rearm` registers and drops that wait while the channel is open.
//! `blocking` pairs an immediate send with an already-ready `blocking_recv`.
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
    pub(super) use tokio::sync::{
        Mutex, Notify, RwLock, Semaphore, broadcast, mpsc, oneshot, watch,
    };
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

pub(super) fn measure(load: &Load, step: impl AsyncFnMut()) -> io::Result<f64> {
    rate(load.measure, step)
        .now_or_never()
        .ok_or_else(|| io::Error::other("a benchmark step did not finish on its driving poll"))
}

fn park(wait: impl Future) {
    assert!(wait.now_or_never().is_none(), "waiter did not park");
}

macro_rules! bounded_ready {
    ($name:literal, $capacity:literal) => {
        pair!($name, |sync, load| {
            let (tx, mut rx) = sync::mpsc::channel($capacity);
            measure(load, async || {
                tx.send(1_u64).await.unwrap();
                black_box(rx.recv().await.unwrap());
            })
        })
    };
}

const MPSC_BATCH: usize = 64;

fn batch_rate(
    load: &Load,
    send: impl Fn(u64),
    mut receive: impl AsyncFnMut(&mut Vec<u64>, usize) -> usize,
) -> io::Result<f64> {
    let mut buffer = Vec::with_capacity(MPSC_BATCH);
    measure(load, async || {
        for i in 0..MPSC_BATCH {
            send(i as u64);
        }
        while buffer.len() < MPSC_BATCH {
            let left = MPSC_BATCH - buffer.len();
            assert_ne!(receive(&mut buffer, left).await, 0, "channel closed early");
        }
        black_box(buffer.as_slice());
        buffer.clear();
    })
}

// This row belongs to `micro`, not the single-threaded `sync` suite.
pub(super) const BROADCAST_PUBLISHERS: Micro = pair!("broadcast publishers", |sync, load| {
    let (tx, _lagging) = sync::broadcast::channel(16);
    publisher_rate(load, || tx.send(1_u64).unwrap())
});

fn publisher_rate(load: &Load, send: impl Fn() -> usize + Sync) -> io::Result<f64> {
    let gate = std::sync::Barrier::new(2);
    let publish = || {
        gate.wait();
        super::entry_rate(load, &send)
    };
    std::thread::scope(|scope| {
        let peer = scope.spawn(|| {
            let _ = crate::sys::pin(&[super::remote_cpu(load)]);
            publish()
        });
        let local = publish()?;
        let remote = peer
            .join()
            .map_err(|_| io::Error::other("publisher panicked"))??;
        Ok(local + remote)
    })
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
    pair!("rwlock write handoff", |sync, load| {
        let lock = sync::RwLock::new(0_u64);
        let lock = black_box(&lock);
        measure(load, async || {
            let held = lock.write().await;
            let mut next = pin!(lock.write());
            park(next.as_mut());
            drop(held);
            *next.await += 1;
        })
    }),
    pair!("rwlock read wake", |sync, load| {
        let lock = sync::RwLock::new(0_u64);
        let lock = black_box(&lock);
        measure(load, async || {
            let held = lock.write().await;
            let mut next = pin!(lock.read());
            park(next.as_mut());
            drop(held);
            black_box(*next.await);
        })
    }),
    pair!("rwlock write wake", |sync, load| {
        let lock = sync::RwLock::new(0_u64);
        let lock = black_box(&lock);
        measure(load, async || {
            let held = lock.read().await;
            let mut next = pin!(lock.write());
            park(next.as_mut());
            drop(held);
            *next.await += 1;
        })
    }),
    pair!("rwlock downgrade", |sync, load| {
        let lock = sync::RwLock::new(0_u64);
        let lock = black_box(&lock);
        measure(load, async || {
            let mut held = lock.write().await;
            *held += 1;
            black_box(*held.downgrade());
        })
    }),
    pair!("rwlock cancel", |sync, load| {
        let lock = sync::RwLock::new(0_u64);
        let lock = black_box(&lock);
        measure(load, async || {
            let held = lock.write().await;
            park(lock.read());
            drop(held);
        })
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
    bounded_ready!("bounded ready 1", 1),
    bounded_ready!("bounded ready 64", 64),
    pair!("bounded try", |sync, load| {
        let (tx, mut rx) = sync::mpsc::channel(64);
        super::entry_rate(load, || {
            tx.try_send(1_u64).unwrap();
            rx.try_recv().unwrap()
        })
    }),
    pair!("bounded blocking 1", |sync, load| {
        let (tx, mut rx) = sync::mpsc::channel(1);
        super::entry_rate(load, || {
            tx.try_send(1_u64).unwrap();
            rx.blocking_recv().unwrap()
        })
    }),
    pair!("bounded wake", |sync, load| {
        let (tx, mut rx) = sync::mpsc::channel(64);
        measure(load, async || {
            let mut wait = pin!(rx.recv());
            park(wait.as_mut());
            tx.try_send(1_u64).unwrap();
            black_box(wait.await.unwrap());
        })
    }),
    pair!("bounded full", |sync, load| {
        let (tx, mut rx) = sync::mpsc::channel(64);
        for _ in 0..64 {
            tx.try_send(1_u64).unwrap();
        }
        measure(load, async || {
            let mut send = pin!(tx.send(1_u64));
            park(send.as_mut());
            black_box(rx.recv().await.unwrap());
            send.await.unwrap();
        })
    }),
    pair!("bounded closed", |sync, load| {
        let (tx, mut rx) = sync::mpsc::channel::<()>(64);
        rx.close();
        measure(load, async || black_box(&tx).closed().await)
    }),
    pair!("bounded closed rearm", |sync, load| {
        let (tx, _rx) = sync::mpsc::channel::<()>(64);
        measure(load, async || park(black_box(&tx).closed()))
    }),
    pair!("bounded batch", |sync, load| {
        let (tx, mut rx) = sync::mpsc::channel(MPSC_BATCH);
        batch_rate(
            load,
            |i| tx.try_send(i).unwrap(),
            async |buf, n| rx.recv_many(buf, n).await,
        )
    }),
    pair!("unbounded ready", |sync, load| {
        let (tx, mut rx) = sync::mpsc::unbounded_channel();
        measure(load, async || {
            tx.send(1_u64).unwrap();
            black_box(rx.recv().await.unwrap());
        })
    }),
    pair!("unbounded blocking", |sync, load| {
        let (tx, mut rx) = sync::mpsc::unbounded_channel();
        super::entry_rate(load, || {
            tx.send(1_u64).unwrap();
            rx.blocking_recv().unwrap()
        })
    }),
    pair!("unbounded wake", |sync, load| {
        let (tx, mut rx) = sync::mpsc::unbounded_channel();
        measure(load, async || {
            let mut wait = pin!(rx.recv());
            park(wait.as_mut());
            tx.send(1_u64).unwrap();
            black_box(wait.await.unwrap());
        })
    }),
    pair!("unbounded batch", |sync, load| {
        let (tx, mut rx) = sync::mpsc::unbounded_channel();
        batch_rate(
            load,
            |i| tx.send(i).unwrap(),
            async |buf, n| rx.recv_many(buf, n).await,
        )
    }),
    pair!("unbounded backlog", |sync, load| {
        let (tx, mut rx) = sync::mpsc::unbounded_channel();
        measure(load, async || {
            for i in 0..MPSC_BATCH {
                tx.send(i as u64).unwrap();
            }
            for _ in 0..MPSC_BATCH {
                black_box(rx.recv().await.unwrap());
            }
        })
    }),
    pair!("broadcast ready", |sync, load| {
        let (tx, mut rx) = sync::broadcast::channel(16);
        measure(load, async || {
            tx.send(1_u64).unwrap();
            black_box(rx.recv().await.unwrap());
        })
    }),
    pair!("broadcast fanout", |sync, load| {
        let (tx, first) = sync::broadcast::channel(16);
        let mut readers = [first, tx.subscribe(), tx.subscribe(), tx.subscribe()];
        measure(load, async || {
            tx.send(1_u64).unwrap();
            for rx in &mut readers {
                black_box(rx.recv().await.unwrap());
            }
        })
    }),
    pair!("broadcast wake", |sync, load| {
        let (tx, mut rx) = sync::broadcast::channel(16);
        measure(load, async || {
            let mut wait = pin!(rx.recv());
            park(wait.as_mut());
            tx.send(1_u64).unwrap();
            black_box(wait.await.unwrap());
        })
    }),
    pair!("broadcast overwrite", |sync, load| {
        let (tx, _lagging) = sync::broadcast::channel(16);
        measure(load, async || {
            black_box(tx.send(1_u64).unwrap());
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
