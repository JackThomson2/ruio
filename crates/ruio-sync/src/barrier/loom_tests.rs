use std::pin::{Pin, pin};
use std::sync::Arc as StdArc;
use std::task::{Context, Poll, Wake, Waker};

use loom::cell::Cell;
use loom::future::block_on;
use loom::sync::atomic::{AtomicBool, Ordering};
use loom::sync::{Arc, mpsc};
use loom::thread;

use super::{Barrier, BarrierWait, BarrierWaitResult};

fn poll(wait: Pin<&mut BarrierWait<'_>>, waker: &Waker) -> Poll<BarrierWaitResult> {
    wait.poll(&mut Context::from_waker(waker))
}

fn assert_ready(result: Poll<BarrierWaitResult>, leader: bool) {
    let Poll::Ready(result) = result else {
        panic!("barrier wait did not complete");
    };
    assert_eq!(result.is_leader(), leader);
}

struct WakeOnce {
    owner: Option<thread::Thread>,
    woken: AtomicBool,
}

impl WakeOnce {
    fn new(owner: Option<thread::Thread>) -> Self {
        Self {
            owner,
            woken: AtomicBool::new(false),
        }
    }

    fn wait(&self) {
        while !self.woken.load(Ordering::Acquire) {
            thread::park();
        }
    }
}

impl Wake for WakeOnce {
    fn wake(self: StdArc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &StdArc<Self>) {
        assert!(!self.woken.swap(true, Ordering::Release), "duplicate wake");
        if let Some(owner) = &self.owner {
            owner.unpark();
        }
    }
}

#[test]
fn generation_releases_each_waiter_once() {
    loom::model(|| {
        let shared = Arc::new((Barrier::new(3), Cell::new(false)));
        let mut waiters = [pin!(shared.0.wait()), pin!(shared.0.wait())];
        let owner = thread::current();
        let wakes = waiters
            .each_ref()
            .map(|_| StdArc::new(WakeOnce::new(Some(owner.clone()))));
        let wakers = wakes.each_ref().map(|wake| Waker::from(wake.clone()));
        for (wait, waker) in waiters.iter_mut().zip(&wakers) {
            assert!(poll(wait.as_mut(), waker).is_pending());
        }

        let peer = shared.clone();
        let worker = thread::spawn(move || {
            peer.1.set(true);
            assert_ready(poll(pin!(peer.0.wait()), Waker::noop()), true);
        });

        for ((mut wait, waker), wake) in waiters.into_iter().zip(&wakers).zip(&wakes) {
            // Try the release flag before synchronizing with the wake. If
            // still pending, only that waiter's wake can make it progress.
            let result = match poll(wait.as_mut(), waker) {
                Poll::Pending => {
                    wake.wait();
                    poll(wait, waker)
                }
                ready => ready,
            };
            assert_ready(result, false);
            assert!(shared.1.get());
            wake.wait();
        }
        worker.join().unwrap();
    });
}

#[test]
fn cancellation_racing_arrival_preserves_generation_reuse() {
    loom::model(|| {
        let barrier = Arc::new(Barrier::new(2));
        let old_wake = StdArc::new(WakeOnce::new(None));
        let waker = Waker::from(old_wake.clone());
        let mut cancelled = Box::pin(barrier.wait());
        assert!(poll(cancelled.as_mut(), &waker).is_pending());

        let (parked_tx, parked_rx) = mpsc::channel();
        let peer = barrier.clone();
        let worker = thread::spawn(move || {
            let mut wait = pin!(peer.wait());
            let mut next = pin!(peer.wait());
            let tripped = match poll(wait.as_mut(), Waker::noop()) {
                Poll::Ready(result) => {
                    assert!(result.is_leader());
                    // Re-enter before synchronizing with the canceller, so
                    // the old drop can race this new arrival too.
                    assert!(poll(next.as_mut(), Waker::noop()).is_pending());
                    wait = next;
                    true
                }
                // If cancellation won, the first arrival is still parked.
                Poll::Pending => false,
            };
            parked_tx.send(tripped).unwrap();
            assert!(!block_on(wait).is_leader());
        });

        drop(cancelled);
        let tripped = parked_rx.recv().unwrap();
        assert_eq!(old_wake.woken.load(Ordering::Relaxed), tripped);
        assert_ready(poll(pin!(barrier.wait()), Waker::noop()), true);
        worker.join().unwrap();
    });
}
