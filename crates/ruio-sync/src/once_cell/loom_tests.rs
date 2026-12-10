use std::future::{pending, poll_fn};
use std::pin::pin;
use std::task::{Context, Waker};

use loom::cell::Cell;
use loom::future::block_on;
use loom::sync::Arc;
use loom::sync::atomic::{AtomicUsize, Ordering};
use loom::thread;

use super::OnceCell;

struct Published(Cell<u8>);

// SAFETY: Only the initializer, which owns the payload, writes to the cell.
// After publication even shared readers only call `get`.
unsafe impl Sync for Published {}

#[test]
fn concurrent_initializers_publish_one_value() {
    fn initialize(cell: &OnceCell<Published>, calls: &AtomicUsize) {
        let published = block_on(cell.get_or_init(|| async {
            assert_eq!(calls.fetch_add(1, Ordering::Relaxed), 0);
            let payload = Cell::new(0);
            payload.set(42);
            Published(payload)
        }));
        // Joining before this read could hide a missing publication edge.
        assert_eq!(published.0.get(), 42);
    }

    loom::model(|| {
        let shared = Arc::new((OnceCell::new(), AtomicUsize::new(0)));
        let peer = shared.clone();
        let worker = thread::spawn(move || initialize(&peer.0, &peer.1));
        initialize(&shared.0, &shared.1);
        worker.join().unwrap();
    });
}

#[test]
fn cancelling_initializer_and_first_waiter_hands_off_to_next_waiter() {
    loom::model(|| {
        let cell = Arc::new(OnceCell::new());
        let peer = cell.clone();
        let mut owner = Box::pin(async move {
            peer.get_or_init(pending::<u8>).await;
        });
        assert!(
            owner
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        let mut first = Box::pin(cell.get_or_init(pending::<u8>));
        assert!(
            first
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        let mut waiter = pin!(cell.get_or_init(|| async { 42 }));
        let mut owner = Some(owner);
        let mut first = Some(first);
        let mut worker = None;
        let value = block_on(poll_fn(|cx| {
            let polled = waiter.as_mut().poll(cx);
            if let Some(owner) = owner.take() {
                assert!(polled.is_pending());
                // Start cancellation only after the waiter has registered
                // block_on's waker. Moving the Box leaves its future pinned.
                let peer = cell.clone();
                worker = Some(thread::spawn(move || {
                    drop(owner);
                    assert!(
                        peer.set(0).is_err(),
                        "the queued waiter owns initialization"
                    );
                }));
                // Race unlinking the first waiter against its receipt of the
                // permit. Either way ownership must reach the second waiter.
                drop(first.take());
            }
            polled
        }));
        assert_eq!(*value, 42);
        worker.unwrap().join().unwrap();
    });
}
