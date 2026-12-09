//! Portable checks for the batch queue used by the watchOS callback.

use std::future::Future;
use std::num::NonZeroU16;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use ruio_sync::mpsc::{TryRecvError, TrySendError};
use ruio_watch::motion::{Acceleration, channel};

fn sample(timestamp: f64) -> Acceleration {
    Acceleration {
        timestamp,
        x: 0.0,
        y: 0.0,
        z: -1.0,
    }
}

#[test]
fn full_queue_skips_copy_and_drains_whole_batches_in_order() {
    let (input, mut batches) = channel(NonZeroU16::new(2).unwrap());
    let first = [sample(1.0), sample(2.0)];
    let second = [sample(3.0)];
    input.try_push_with(|| Box::new(first)).unwrap();
    input.try_push_with(|| Box::new(second)).unwrap();
    assert_eq!(
        input.try_push_with(|| panic!("full input copied")),
        Err(TrySendError::Full(()))
    );
    drop(input);

    assert_eq!(&*batches.receiver.try_recv().unwrap(), &first);
    assert_eq!(&*batches.receiver.try_recv().unwrap(), &second);
    assert_eq!(batches.receiver.try_recv(), Err(TryRecvError::Disconnected));
    assert_eq!(batches.dropped_batches(), 1);
    assert_eq!(batches.error(), None);
}

#[test]
fn a_batch_wakes_a_waiting_reader_once() {
    #[derive(Default)]
    struct Wakes(AtomicUsize);

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let (input, mut batches) = channel(NonZeroU16::MIN);
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut cx = Context::from_waker(&waker);
    let mut recv = pin!(batches.receiver.recv());
    assert_eq!(recv.as_mut().poll(&mut cx), Poll::Pending);

    input.try_push_with(|| Box::new([sample(1.0); 64])).unwrap();
    assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
    assert_eq!(
        recv.as_mut().poll(&mut cx),
        Poll::Ready(Some(vec![sample(1.0); 64].into_boxed_slice()))
    );
}

#[test]
fn closed_receiver_skips_copy_without_reporting_an_overrun() {
    let (input, mut batches) = channel(NonZeroU16::MIN);
    batches.receiver.close();
    assert_eq!(
        input.try_push_with(|| panic!("closed input copied")),
        Err(TrySendError::Closed(()))
    );
    assert_eq!(batches.dropped_batches(), 0);
}
