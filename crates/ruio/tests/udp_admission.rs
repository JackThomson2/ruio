//! Capacity and independent wakeups at a UDP I/O owner's admission queue.
#![cfg(any(ruio_uring, ruio_kqueue, ruio_iocp))]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use ruio::net::{OwnedUdpMessage, UdpSendMeta, UdpSendQueue, UdpSender};

#[derive(Default)]
struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn admission_does_not_depend_on_polling_an_old_transmit_again() {
    fn movable<T: Send + Sync>() {}
    movable::<UdpSender>();
    movable::<OwnedUdpMessage>();
    let (mut rx, mut first) = UdpSendQueue::new(1).unwrap();
    let mut second = first.clone();
    let meta = UdpSendMeta::new(([127, 0, 0, 1], 9).into());
    let a = Arc::new(Flag::default());
    let b = Arc::new(Flag::default());
    let wa = Waker::from(a.clone());
    let wb = Waker::from(b.clone());
    let mut ca = Context::from_waker(&wa);
    let mut cb = Context::from_waker(&wb);
    let mut payload = [1u8; 4];
    assert!(matches!(
        first.poll_send(&mut ca, &payload, meta),
        Poll::Ready(Ok(()))
    ));
    payload.fill(2);
    assert!(first.poll_send(&mut ca, b"abandoned", meta).is_pending());
    assert!(second.poll_send(&mut cb, b"also full", meta).is_pending());
    let take = |rx: &mut UdpSendQueue| futures_executor::block_on(rx.next()).unwrap().0;
    assert_eq!(take(&mut rx), [1; 4]);
    assert!(a.0.load(Ordering::Acquire) && b.0.load(Ordering::Acquire));
    assert!(matches!(
        second.poll_send(&mut cb, &payload, meta),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(take(&mut rx), payload);
    drop(first);
    drop(second);
    assert!(futures_executor::block_on(rx.next()).is_none());
}
