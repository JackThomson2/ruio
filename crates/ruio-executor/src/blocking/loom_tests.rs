use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use loom::model::Builder;
use loom::sync::mpsc;
use loom::{future::block_on, thread};

use super::{Batch, Inner, Pool, lock, prepare};
use crate::qos::Qos;

fn race_poll(replace: bool) {
    loom::model(move || {
        let (job, mut handle) = prepare(|| 42, Qos::Default.class());
        if replace {
            // A wake of the old task cannot make block_on poll again.
            let mut cx = Context::from_waker(Waker::noop());
            assert!(Pin::new(&mut handle).poll(&mut cx).is_pending());
        }
        let worker = thread::spawn(move || job.job.run());
        // Join only after receiving the output: it is the completion word
        // that must publish the result. A lost wake deadlocks the model.
        assert_eq!(block_on(handle).unwrap(), 42);
        worker.join().unwrap();
    });
}

#[test]
fn complete_during_first_poll() {
    race_poll(false);
}

#[test]
fn complete_during_waker_replacement() {
    race_poll(true);
}

#[test]
fn complete_during_handle_drop() {
    struct Witness;
    impl Wake for Witness {
        fn wake(self: Arc<Self>) {
            // Drop can run while the worker is borrowing the waker slot.
            thread::yield_now();
        }
    }

    loom::model(|| {
        let witness = Arc::new(Witness);
        let output = witness.clone();
        let (job, mut handle) = prepare(move || output, Qos::Default.class());
        let waker = Waker::from(witness.clone());
        assert!(
            Pin::new(&mut handle)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);

        let worker = thread::spawn(move || job.job.run());
        drop(handle);
        worker.join().unwrap();
        assert_eq!(Arc::strong_count(&witness), 1, "output or waker leaked");
    });
}

#[test]
fn workers_share_the_last_jobs_of_a_batch() {
    loom::model(|| {
        let (a, first) = prepare(|| 1, Qos::Default.class());
        let (b, second) = prepare(|| 2, Qos::Default.class());
        let batch = Arc::new(Batch::new(vec![a, b]));
        let other = Arc::clone(&batch);
        let worker = thread::spawn(move || other.drain());
        batch.drain();
        worker.join().unwrap();
        assert!(first.is_finished() && second.is_finished());
        assert_eq!(block_on(first).unwrap(), 1);
        assert_eq!(block_on(second).unwrap(), 2);
    });
}

loom::thread_local! {
    // A signal that this worker has entered its first wait, and whether
    // that wait expires instead of blocking on the condvar.
    static FIRST_WAIT: Cell<Option<(mpsc::Sender<()>, bool)>> = Cell::new(None);
}

pub(super) fn first_wait_expires() -> bool {
    FIRST_WAIT.with(|wait| {
        wait.take().is_some_and(|(entered, expires)| {
            entered.send(()).unwrap();
            expires
        })
    })
}

fn start_worker(
    inner: &Arc<Inner>,
    first_wait: Option<(mpsc::Sender<()>, bool)>,
) -> thread::JoinHandle<()> {
    lock(&inner.shared).threads += 1;
    let inner = Arc::clone(inner);
    thread::spawn(move || {
        FIRST_WAIT.with(|wait| wait.set(first_wait));
        inner.work(Qos::Default.class());
    })
}

fn assert_drained(inner: &Inner) {
    let shared = lock(&inner.shared);
    assert!(shared.queue.is_empty());
    assert_eq!((shared.threads, shared.idle, shared.notified), (0, 0, 0));
    assert!(!shared.spinning);
}

#[test]
fn wake_credit_races_retirement() {
    let mut model = Builder::new();
    model.max_threads = 3;
    model.preemption_bound = Some(3);
    model.check(|| {
        let pool = Pool::builder().threads(2).qos(Qos::Default).build();
        let inner = Arc::clone(&pool.inner);
        let (entered, waiting) = mpsc::channel();
        let sleeper = start_worker(&inner, Some((entered.clone(), false)));
        let expiring = start_worker(&inner, Some((entered, true)));
        waiting.recv().unwrap();
        waiting.recv().unwrap();

        // The expiring waiter can reacquire the mutex before enqueue, in
        // the gap between reserving the wake and signaling, or after it.
        // Neither retirement nor a stolen credit may strand the job: wait
        // for it before close can provide another notification.
        assert_eq!(block_on(pool.spawn(|| 42)).unwrap(), 42);
        drop(pool);
        sleeper.join().unwrap();
        expiring.join().unwrap();
        assert_drained(&inner);
    });
}

#[test]
fn spinner_rechecks_queue_and_close_before_waiting() {
    for close_first in [false, true] {
        let mut model = Builder::new();
        model.max_threads = 2;
        model.preemption_bound = Some(3);
        model.check(move || {
            let pool = Pool::builder()
                .threads(1)
                .spin(Duration::from_micros(1))
                .qos(Qos::Default)
                .build();
            let inner = Arc::clone(&pool.inner);
            let worker = start_worker(&inner, None);
            let job = pool.spawn(|| 42);
            // Close can race the same final probe as the push, or a later
            // probe after the queue drains. A missed under-lock recheck
            // can leave the sole worker waiting after the last signal.
            let mut pool = Some(pool);
            if close_first {
                drop(pool.take());
            }
            assert_eq!(block_on(job).unwrap(), 42);
            drop(pool);
            worker.join().unwrap();
            assert_drained(&inner);
        });
    }
}
