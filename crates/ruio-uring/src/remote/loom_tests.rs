use std::sync::Arc;

use loom::model::Builder;
use loom::sync::atomic::{AtomicU64, Ordering};
use loom::sync::{Arc as LoomArc, Notify as Event};
use loom::thread;

use super::{Remote, Request, Unparker};
use crate::unpark::Notify;

fn ring(notify: Arc<Notify>) -> Remote {
    // A ring identity and an open marker; no registration or descriptor use.
    Remote::unregistered(1, -1, Unparker::new(notify))
}

fn record(request: Request, seen: &AtomicU64) {
    let Request::Cancel { user_data: bit } = request else {
        panic!("unexpected request");
    };
    assert_eq!(seen.fetch_or(bit, Ordering::Relaxed) & bit, 0);
}

#[test]
fn post_races_drain_and_park() {
    loom::model(|| {
        let event = Arc::new(Event::new());
        let notify = Arc::new(Notify::modeled(event.clone()));
        let remote = Arc::new(ring(notify.clone()));

        // Give the driver a batch to take while a second post may have
        // unlocked the queue but not yet published its pending hint.
        remote
            .post_with(1, |user_data| Request::Cancel { user_data })
            .unwrap();
        let sender = {
            let remote = remote.clone();
            thread::spawn(move || {
                remote
                    .post_with(2, |user_data| Request::Cancel { user_data })
                    .unwrap();
            })
        };

        let (mut closes, mut requests) = (Vec::new(), Vec::new());
        let seen = AtomicU64::new(0);
        let mut take = || {
            remote.take(&mut closes, &mut requests);
            let took = !requests.is_empty();
            for request in requests.drain(..) {
                record(request, &seen);
            }
            took
        };

        take();
        while seen.load(Ordering::Relaxed) != 3 {
            let parked = notify.begin_park();
            let took = take();
            if parked {
                if !took {
                    // A final drain after join would not show that an idle
                    // driver can actually be woken to take the second post.
                    event.wait();
                }
                notify.end_park();
            }
        }
        sender.join().unwrap();
    });
}

#[test]
fn posts_race_drain_and_close() {
    let mut builder = Builder::new();
    builder.max_threads = 3;
    builder.preemption_bound.get_or_insert(3);
    builder.check(|| {
        let event = Arc::new(Event::new());
        let remote = LoomArc::new(ring(Arc::new(Notify::modeled(event))));
        let seen = LoomArc::new(AtomicU64::new(0));
        let post = |bit| {
            let remote = remote.clone();
            let seen = seen.clone();
            thread::spawn(move || {
                let mut prepared = false;
                match remote.post_with(bit, |user_data| {
                    prepared = true;
                    Request::Cancel { user_data }
                }) {
                    Ok(()) => {
                        assert!(prepared);
                        // A sender that finds the ring closed may release
                        // resources named by requests it already sent.
                        if remote.lock().fd.is_none() {
                            assert_ne!(seen.load(Ordering::Relaxed) & bit, 0);
                        }
                        bit
                    }
                    Err(value) => {
                        assert_eq!(value, bit);
                        assert!(!prepared);
                        0
                    }
                }
            })
        };
        let first = post(1);
        let second = post(2);

        let mut requests = Vec::new();
        remote.take(&mut Vec::new(), &mut requests);
        for request in requests {
            record(request, &seen);
        }
        remote.close_state(|requests| {
            for request in requests {
                record(request, &seen);
            }
        });
        let accepted = first.join().unwrap() | second.join().unwrap();
        assert_eq!(seen.load(Ordering::Relaxed), accepted);
    });
}
