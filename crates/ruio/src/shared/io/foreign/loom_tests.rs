use loom::{sync::mpsc, thread};

use super::*;

struct PendingReactor(mpsc::Sender<Waker>);

impl Registration for PendingReactor {
    fn is_current(&self) -> bool {
        true
    }

    fn poll_io(
        &self,
        cx: &mut Context<'_>,
        _: Interest,
        _: usize,
        _: &mut dyn FnMut() -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        self.0.send(cx.waker().clone()).unwrap();
        Poll::Pending
    }
}

struct Notifications(AtomicU64);

impl Wake for Notifications {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn race_wake(subscribe: impl Fn(&mut Subscription, &Waker) -> Task + Send + Sync + 'static) {
    loom::model(move || {
        let (tx, rx) = mpsc::channel::<Waker>();
        let registered = Registered::new(Box::new(PendingReactor(tx)));
        let notifications = Arc::new(Notifications(AtomicU64::new(0)));
        let waker = Waker::from(notifications.clone());
        let mut subscription = Subscription::default();

        // The reactor gets its waker after poll_call snapshots the generation.
        // If the wake drains before insertion, only the recheck can notify;
        // otherwise the wake must find and remove the task under the lock.
        let reactor = thread::spawn(move || rx.recv().unwrap().wake_by_ref());
        assert!(matches!(
            registered.poll_call(
                || subscribe(&mut subscription, &waker),
                Interest::READABLE,
                0,
                || -> io::Result<usize> { panic!("reactor is not ready") },
                |n| *n,
            ),
            Some(Poll::Pending)
        ));
        drop(waker);
        reactor.join().unwrap();

        assert_eq!(notifications.0.load(Ordering::Relaxed), 1);
        let waiting = registered.read.tasks.lock();
        assert!(waiting.first.is_none() && waiting.rest.is_empty());
    });
}

#[test]
fn wake_races_operation_subscription() {
    race_wake(Subscription::subscribe);
}

#[cfg(not(any(ruio_epoll, ruio_kqueue)))]
#[test]
fn wake_races_transfer_subscription() {
    race_wake(|_, waker| Task::Transfer(waker.clone()));
}
