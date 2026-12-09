//! Nonblocking socketpair I/O, without depending on the executor or facade.
#![cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]

use std::cell::RefCell;
use std::io::{self, Read, Write};
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::net::UnixStream;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use ruio_engine::{Build, Engine, Unpark};
use ruio_kqueue::{Builder, Interest, Kqueue, PortableReadiness, Readiness};

const LIMIT: Duration = Duration::from_secs(5);

fn setup() -> (Kqueue, UnixStream, UnixStream) {
    let (socket, peer) = UnixStream::pair().unwrap();
    socket.set_nonblocking(true).unwrap();
    peer.set_nonblocking(true).unwrap();
    (Builder::new().build().unwrap(), socket, peer)
}

fn poll(wait: &mut Readiness, waker: &Waker) -> Poll<io::Result<()>> {
    Pin::new(wait).poll(&mut Context::from_waker(waker))
}

#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

impl Count {
    fn waker(self: &Arc<Self>) -> Waker {
        self.clone().into()
    }

    fn assert_released(self: &Arc<Self>, wakes: usize) {
        assert_eq!(self.0.load(Ordering::Relaxed), wakes);
        assert_eq!(Arc::strong_count(self), 1, "engine retained the waker");
    }
}

#[test]
fn independent_directions_conflicts_and_latest_waker() {
    let (engine, socket, mut peer) = setup();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    let (old, latest, writer) = (
        Arc::<Count>::default(),
        Arc::<Count>::default(),
        Arc::<Count>::default(),
    );
    let (mut read, mut write) = (reg.readable(), reg.writable());
    assert!(poll(&mut read, &old.waker()).is_pending());
    assert!(poll(&mut read, &latest.waker()).is_pending());
    old.assert_released(0);
    assert!(
        matches!(poll(&mut reg.clone().readable(), Waker::noop()), Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::AlreadyExists)
    );
    assert!(poll(&mut write, &writer.waker()).is_pending());
    engine.park(Some(LIMIT)).unwrap();
    writer.assert_released(1);
    assert!(matches!(
        poll(&mut write, Waker::noop()),
        Poll::Ready(Ok(()))
    ));
    assert!(poll(&mut read, &latest.waker()).is_pending());
    // A write after EV_ADD wakes the parked engine via the socket itself.
    let writing = std::thread::spawn(move || peer.write_all(b"x").unwrap());
    engine.park(Some(LIMIT)).unwrap();
    writing.join().unwrap();
    latest.assert_released(1);
    assert!(matches!(
        poll(&mut read, Waker::noop()),
        Poll::Ready(Ok(()))
    ));
}

#[test]
fn cancelling_a_probed_wait_cannot_deliver_its_event_to_a_replacement() {
    let (engine, mut socket, mut peer) = setup();
    // Ready *before* registration, including before arming the filter.
    peer.write_all(b"x").unwrap();
    let reg = engine.handle().register(socket.as_fd()).unwrap();
    let old = Arc::<Count>::default();
    let mut read = reg.readable();
    assert!(poll(&mut read, &old.waker()).is_pending());
    assert!(engine.has_work());
    assert!(engine.has_work());
    drop(read);
    old.assert_released(0);
    socket.read_exact(&mut [0]).unwrap();

    let next = Arc::<Count>::default();
    let mut read = reg.readable();
    assert!(poll(&mut read, &next.waker()).is_pending());
    engine.submit().unwrap(); // delivers the stale ticket
    assert!(poll(&mut read, &next.waker()).is_pending());
    drop(peer); // EOF is readable
    engine.park(Some(LIMIT)).unwrap();
    next.assert_released(1);
    assert!(matches!(
        poll(&mut read, Waker::noop()),
        Poll::Ready(Ok(()))
    ));
}

#[test]
fn park_delivering_probed_io_consumes_a_prior_unpark() {
    let (engine, socket, mut peer) = setup();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    let mut read = reg.readable();
    assert!(poll(&mut read, Waker::noop()).is_pending());
    peer.write_all(b"x").unwrap();
    assert!(engine.has_work()); // buffer the one-shot before posting the permit
    engine.unparker().unpark();
    engine.park(Some(LIMIT)).unwrap();
    assert!(matches!(
        poll(&mut read, Waker::noop()),
        Poll::Ready(Ok(()))
    ));
    assert!(!engine.has_work());

    let timeout = Duration::from_millis(20);
    let start = Instant::now();
    engine.park(Some(timeout)).unwrap();
    assert!(start.elapsed() >= timeout, "a permit woke two parks");
}

#[test]
fn a_forgotten_wait_still_owns_its_registered_descriptor() {
    let (engine, socket, mut peer) = setup();
    let reg = engine.handle().register(socket.as_fd()).unwrap();
    let count = Arc::<Count>::default();
    let mut read = reg.readable();
    assert!(poll(&mut read, &count.waker()).is_pending());
    std::mem::forget(read);
    drop(reg);
    drop(socket);
    peer.write_all(b"x").unwrap();
    engine.park(Some(LIMIT)).unwrap();
    count.assert_released(1);
}

#[test]
fn taking_back_a_descriptor_leaves_a_live_wait_alone() {
    let (engine, socket, mut peer) = setup();
    let original = socket.as_raw_fd();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    let mut read = reg.readable();
    assert!(poll(&mut read, Waker::noop()).is_pending());

    let reg = reg.try_into_owned_fd().unwrap_err();
    peer.write_all(b"x").unwrap();
    engine.park(Some(LIMIT)).unwrap();
    assert!(matches!(
        poll(&mut read, Waker::noop()),
        Poll::Ready(Ok(()))
    ));
    drop(read);

    let fd = reg.try_into_owned_fd().unwrap();
    assert_eq!(fd.as_raw_fd(), original, "take the fd, not a duplicate");
    drop(engine);
    let mut byte = [0];
    UnixStream::from(fd).read_exact(&mut byte).unwrap();
    assert_eq!(&byte, b"x");
}

#[test]
fn readiness_reported_without_a_wait_is_kept() {
    let (engine, socket, mut peer) = setup();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    reg.clear_ready(Interest::Readable);
    assert!(poll(&mut reg.ready(Interest::Readable), Waker::noop()).is_pending());
    // The read filter stays installed with no wait to deliver to.
    peer.write_all(b"x").unwrap();
    engine.park(Some(LIMIT)).unwrap();
    assert!(reg.is_ready(Interest::Readable));
    assert!(matches!(
        poll(&mut reg.ready(Interest::Readable), Waker::noop()),
        Poll::Ready(Ok(()))
    ));
}

#[test]
fn taking_back_a_descriptor_deletes_its_read_filter() {
    let (engine, socket, mut peer) = setup();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    reg.clear_ready(Interest::Readable);
    assert!(poll(&mut reg.ready(Interest::Readable), Waker::noop()).is_pending());
    let fd = reg.try_into_owned_fd().unwrap();
    peer.write_all(b"x").unwrap();
    assert!(
        !engine.has_work(),
        "the queue reports a descriptor taken back"
    );
    drop(fd);
}

#[test]
fn a_stream_read_that_drains_the_socket_is_known_to_block() {
    let (engine, mut socket, mut peer) = setup();
    let reg = engine.handle().register(socket.as_fd()).unwrap();
    let mut buf = [0; 8];
    // Taking every byte the event reported, or reading short, drains it.
    for (sent, requested) in [(&b"abc"[..], 3), (&b"defg"[..], 8)] {
        reg.clear_ready(Interest::Readable);
        let mut wait = reg.ready(Interest::Readable);
        assert!(poll(&mut wait, Waker::noop()).is_pending());
        peer.write_all(sent).unwrap();
        engine.park(Some(LIMIT)).unwrap();
        assert!(matches!(
            poll(&mut wait, Waker::noop()),
            Poll::Ready(Ok(()))
        ));
        let n = socket.read(&mut buf[..requested]).unwrap();
        assert_eq!(n, sent.len());
        reg.stream_read(n, requested);
        assert!(!reg.is_ready(Interest::Readable), "{sent:?}");
    }
    // A stream at EOF stays ready, even once its last bytes are read.
    peer.write_all(b"h").unwrap();
    drop(peer);
    let mut wait = reg.ready(Interest::Readable);
    assert!(poll(&mut wait, Waker::noop()).is_pending());
    engine.park(Some(LIMIT)).unwrap();
    assert!(matches!(
        poll(&mut wait, Waker::noop()),
        Poll::Ready(Ok(()))
    ));
    let n = socket.read(&mut buf).unwrap();
    reg.stream_read(n, buf.len());
    assert!(reg.is_ready(Interest::Readable));
    assert_eq!(socket.read(&mut buf).unwrap(), 0);
}

#[test]
fn shutdown_wakes_pending_waits_and_late_handles_fail() {
    let (engine, socket, _peer) = setup();
    let handle = engine.handle();
    let reg = handle.register(socket.as_fd()).unwrap();
    let count = Arc::<Count>::default();
    let mut read = reg.readable();
    assert!(poll(&mut read, &count.waker()).is_pending());
    drop(engine);
    count.assert_released(1);
    for mut wait in [read, reg.writable()] {
        assert!(
            matches!(poll(&mut wait, Waker::noop()), Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::BrokenPipe)
        );
    }
    assert_eq!(
        handle.register(socket.as_fd()).unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

thread_local! {
    static ON_WAKE: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

struct Reenter;

impl Wake for Reenter {
    fn wake(self: Arc<Self>) {
        ON_WAKE.take().unwrap()();
    }
}

#[test]
fn a_nested_park_can_deliver_the_rest_of_a_ready_batch() {
    let (engine, socket, mut peer) = setup();
    let engine = Rc::new(engine);
    let _entered = engine.enter();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    let (mut read, mut write) = (reg.readable(), reg.writable());
    peer.write_all(b"x").unwrap(); // both filters are ready at EV_ADD
    let waker = Arc::new(Reenter).into();
    assert!(poll(&mut read, &waker).is_pending());
    assert!(poll(&mut write, &waker).is_pending());

    let nested = engine.clone();
    ON_WAKE.set(Some(Box::new(move || {
        // Either filter can be first. Replace the other's waker so only
        // this first delivery re-enters the engine.
        let other = match (
            poll(&mut read, Waker::noop()),
            poll(&mut write, Waker::noop()),
        ) {
            (Poll::Ready(Ok(())), Poll::Pending) => &mut write,
            (Poll::Pending, Poll::Ready(Ok(()))) => &mut read,
            state => panic!("expected one delivered event, got {state:?}"),
        };
        nested.park(Some(LIMIT)).unwrap();
        assert!(matches!(poll(other, Waker::noop()), Poll::Ready(Ok(()))));
    })));
    engine.park(Some(LIMIT)).unwrap();
    assert!(ON_WAKE.take().is_none(), "neither filter woke the task");
}

#[test]
fn a_waker_can_cancel_and_rearm_during_delivery() {
    let (engine, socket, mut peer) = setup();
    let _entered = engine.enter();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    let (mut write, mut old) = (reg.writable(), reg.readable());
    let cancelled = Arc::<Count>::default();
    let rearmed = Arc::<Count>::default();
    assert!(poll(&mut old, &cancelled.waker()).is_pending());
    assert!(poll(&mut write, &Arc::new(Reenter).into()).is_pending());
    let next = rearmed.waker();
    let armed = std::rc::Rc::new(RefCell::new(None));
    let keep = armed.clone();
    ON_WAKE.set(Some(Box::new(move || {
        drop(old);
        let mut read = reg.readable();
        assert!(poll(&mut read, &next).is_pending());
        keep.replace(Some(read));
    })));
    engine.park(Some(LIMIT)).unwrap();
    cancelled.assert_released(0);
    assert!(armed.borrow().is_some());
    peer.write_all(b"x").unwrap();
    engine.park(Some(LIMIT)).unwrap();
    rearmed.assert_released(1);
}

#[test]
fn a_read_filter_keeps_eof_without_consuming_the_last_bytes() {
    let (engine, mut socket, mut peer) = setup();
    let _entered = engine.enter();
    let mut wait = PortableReadiness::new();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        wait.poll_event(&mut cx, socket.as_fd(), Interest::Readable)
            .is_pending()
    );
    peer.write_all(b"x").unwrap();
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    engine.park(Some(LIMIT)).unwrap();
    let Poll::Ready(Ok(event)) = wait.poll_event(&mut cx, socket.as_fd(), Interest::Readable)
    else {
        panic!("missing read event")
    };
    let mut last = Vec::new();
    socket.read_to_end(&mut last).unwrap();
    assert_eq!(last, b"x");
    if !event.is_eof() {
        // The one-shot may already have fired for the queued byte before
        // the peer shut down. Its replacement must observe the read EOF.
        assert!(
            wait.poll_event(&mut cx, socket.as_fd(), Interest::Readable)
                .is_pending()
        );
        engine.park(Some(LIMIT)).unwrap();
        let Poll::Ready(Ok(end)) = wait.poll_event(&mut cx, socket.as_fd(), Interest::Readable)
        else {
            panic!("missing EOF event")
        };
        assert!(end.is_eof());
    }
    socket.write_all(b"y").unwrap();
}

#[test]
fn a_portable_wait_moves_without_turning_its_first_queue() {
    let (origin, socket, mut peer) = setup();
    let _entered = origin.enter();
    let mut wait = PortableReadiness::new();
    let old = Arc::<Count>::default();
    assert!(
        wait.poll_ready(
            &mut Context::from_waker(&old.waker()),
            socket.as_fd(),
            Interest::Readable
        )
        .is_pending()
    );
    peer.write_all(b"x").unwrap();
    assert!(origin.has_work()); // An old ticket is already in a delivery batch.
    std::thread::spawn(move || {
        let dest = Builder::new().build().unwrap();
        let _entered = dest.enter();
        let latest = Arc::<Count>::default();
        assert!(
            wait.poll_ready(
                &mut Context::from_waker(&latest.waker()),
                socket.as_fd(),
                Interest::Readable
            )
            .is_pending()
        );
        dest.park(Some(LIMIT)).unwrap();
        latest.assert_released(1);
        assert!(matches!(
            wait.poll_ready(
                &mut Context::from_waker(Waker::noop()),
                socket.as_fd(),
                Interest::Readable
            ),
            Poll::Ready(Ok(()))
        ));
    })
    .join()
    .unwrap();
    origin.submit().unwrap();
    old.assert_released(0);
}

#[test]
fn portable_waits_cancel_independently_and_release_the_waker_on_shutdown() {
    let (engine, socket, _peer) = setup();
    let _entered = engine.enter();
    let old = Arc::<Count>::default();
    let waiting = Arc::<Count>::default();
    let mut a = PortableReadiness::new();
    let mut b = PortableReadiness::new();
    for (wait, count) in [(&mut a, &old), (&mut b, &waiting)] {
        assert!(
            wait.poll_ready(
                &mut Context::from_waker(&count.waker()),
                socket.as_fd(),
                Interest::Readable
            )
            .is_pending()
        );
    }
    std::thread::spawn(move || drop(a)).join().unwrap();
    old.assert_released(0);
    drop(engine);
    waiting.assert_released(1);
    assert!(matches!(b.poll_ready(
        &mut Context::from_waker(Waker::noop()), socket.as_fd(), Interest::Readable
    ), Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Unsupported));
}
