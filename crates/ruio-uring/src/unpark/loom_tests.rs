use std::mem;
use std::sync::Arc;

use loom::model::Builder;
use loom::sync::Mutex;
use loom::sync::atomic::{AtomicBool, Ordering};
use loom::thread;

use super::{Notify, Unparker};

fn race_unparks(polled: bool) {
    let mut builder = Builder::new();
    builder.max_threads = 3;
    builder.preemption_bound.get_or_insert(3);
    builder.check(move || {
        let event = Arc::new(loom::sync::Notify::new());
        let notify = Arc::new(Notify::modeled(event.clone()));
        let unparker = Unparker::new(notify.clone());
        // Isolate the state/eventfd handoff from the queue's atomic hint:
        // each turn sees the work published before that turn's check.
        let pending = Arc::new(Mutex::new(0));
        let post = |bit| {
            let unparker = unparker.clone();
            let pending = pending.clone();
            thread::spawn(move || {
                *pending.lock().unwrap() |= bit;
                unparker.unpark();
            })
        };
        let first = post(1);
        let second = post(2);

        // A successful arm can wait for a poll completion; a failed begin
        // does a nonblocking turn. A write delayed past either reset still
        // completes the poll, but a coalesced wake may only leave work in
        // pending. Take it on each turn, not just after an eventfd wake.
        let mut seen = 0;
        while seen != 3 {
            seen |= mem::take(&mut *pending.lock().unwrap());
            if seen == 3 {
                break;
            }
            let parked = notify.begin_park();
            let taken = mem::take(&mut *pending.lock().unwrap());
            if parked {
                if taken == 0 && (!polled || !notify.is_notified()) {
                    // A sticky permit represents a pending poll completion,
                    // including a write before the first arm.
                    // No join or timeout can hide a missed wake.
                    event.wait();
                }
                notify.end_park();
            }
            seen |= taken;
        }
        first.join().unwrap();
        second.join().unwrap();
    });
}

#[test]
fn unpark_races_main_ring_poll() {
    race_unparks(false);
}

#[test]
fn unpark_races_polled_ring_probe() {
    race_unparks(true);
}

/// Two unparkers each publish work with a release store and then unpark;
/// the second finds the first's unpark pending and writes nothing. The
/// driver, woken by the first, must see the second's work when it looks
/// again, or it parks with nothing to end the park.
#[test]
fn a_coalesced_unpark_publishes_its_work_to_the_driver() {
    let mut builder = Builder::new();
    builder.max_threads = 3;
    builder.preemption_bound.get_or_insert(3);
    builder.check(|| {
        let event = Arc::new(loom::sync::Notify::new());
        let notify = Arc::new(Notify::modeled(event.clone()));
        let unparker = Unparker::new(notify.clone());
        let work = Arc::new([AtomicBool::new(false), AtomicBool::new(false)]);
        let post = |index: usize| {
            let unparker = unparker.clone();
            let work = work.clone();
            thread::spawn(move || {
                work[index].store(true, Ordering::Release);
                unparker.unpark();
            })
        };
        let (first, second) = (post(0), post(1));

        let mut seen = [false; 2];
        while !seen.iter().all(|&seen| seen) {
            for (seen, work) in seen.iter_mut().zip(work.iter()) {
                *seen |= work.load(Ordering::Acquire);
            }
            if seen.iter().all(|&seen| seen) {
                break;
            }
            if notify.begin_park() {
                event.wait();
                notify.end_park();
            }
        }
        first.join().unwrap();
        second.join().unwrap();
    });
}
