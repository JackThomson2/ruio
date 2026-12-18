//! The waits that follow a task between engines, on an epoll instance,
//! without the executor or the facade.
#![cfg(any(target_os = "linux", target_os = "android"))]

use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use ruio_engine::{Build, Engine};
use ruio_epoll::{Builder, Epoll, Interest, PortableReadiness, PortableSource, PortableWait};

const LIMIT: Duration = Duration::from_secs(5);

fn setup() -> (Epoll, UnixStream, UnixStream) {
    let (socket, peer) = UnixStream::pair().unwrap();
    socket.set_nonblocking(true).unwrap();
    peer.set_nonblocking(true).unwrap();
    (Builder::new().build().unwrap(), socket, peer)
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

fn is_ready(polled: Poll<io::Result<()>>) -> bool {
    matches!(polled, Poll::Ready(Ok(())))
}

/// An instance holds a descriptor that it has reported once, by the file
/// and the number of the descriptor. The wait after is given another
/// duplicate of the file, and as likely as not the number the last one
/// had, which the instance would refuse while it held the last.
#[test]
fn a_descriptor_can_be_waited_for_once_again_and_again() {
    let (engine, mut socket, mut peer) = setup();
    let _entered = engine.enter();
    let mut cx = Context::from_waker(Waker::noop());
    let mut wait = PortableReadiness::new();
    for _ in 0..3 {
        let polled = wait.poll_ready(&mut cx, socket.as_fd(), Interest::Readable);
        assert!(polled.is_pending(), "{polled:?}");
        peer.write_all(b"x").unwrap();
        engine.park(Some(LIMIT)).unwrap();
        // Reported once, though the descriptor stays ready and the wait's
        // task has yet to take the report.
        let (again, short) = (Instant::now(), Duration::from_millis(10));
        engine.park(Some(short)).unwrap();
        assert!(again.elapsed() >= short, "a wait armed once fired twice");
        let polled = wait.poll_ready(&mut cx, socket.as_fd(), Interest::Readable);
        assert!(is_ready(polled));
        socket.read_exact(&mut [0]).unwrap();
    }
    // And a wait that is dropped before it fires leaves nothing behind.
    for _ in 0..3 {
        let mut dropped = PortableReadiness::new();
        let polled = dropped.poll_ready(&mut cx, socket.as_fd(), Interest::Readable);
        assert!(polled.is_pending(), "{polled:?}");
    }
    assert!(!engine.has_work());
}

#[test]
fn a_read_is_told_of_the_end_of_the_stream_with_its_last_bytes() {
    let (engine, mut socket, mut peer) = setup();
    let _entered = engine.enter();
    let mut wait = PortableReadiness::new();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        wait.poll_event(&mut cx, socket.as_fd(), Interest::Readable)
            .is_pending()
    );
    peer.write_all(b"x").unwrap();
    peer.shutdown(Shutdown::Write).unwrap();
    engine.park(Some(LIMIT)).unwrap();
    let Poll::Ready(Ok(event)) = wait.poll_event(&mut cx, socket.as_fd(), Interest::Readable)
    else {
        panic!("missing read event")
    };
    assert!(event.is_eof());
    let mut last = Vec::new();
    socket.read_to_end(&mut last).unwrap();
    assert_eq!(last, b"x");
    // The end of what the peer sends says nothing of what it takes.
    socket.write_all(b"y").unwrap();
}

#[test]
fn a_wait_moves_without_a_turn_of_its_first_engine() {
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
    assert!(origin.has_work()); // The first engine has taken the report.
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
        assert!(is_ready(wait.poll_ready(
            &mut Context::from_waker(Waker::noop()),
            socket.as_fd(),
            Interest::Readable
        )));
    })
    .join()
    .unwrap();
    origin.submit().unwrap();
    old.assert_released(0);
}

#[test]
fn waits_cancel_one_by_one_and_an_engine_that_goes_wakes_the_rest() {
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
    let polled = b.poll_ready(
        &mut Context::from_waker(Waker::noop()),
        socket.as_fd(),
        Interest::Readable,
    );
    assert!(matches!(polled, Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Unsupported));
}

/// A source the instance watches is reported in both directions by one of
/// its events, each to the waits of its own.
#[test]
fn a_source_wakes_the_waits_of_each_direction() {
    let (engine, mut socket, mut peer) = setup();
    let _entered = engine.enter();
    let source = PortableSource::new();
    let (reader, writer) = (Arc::<Count>::default(), Arc::<Count>::default());
    let (mut read, mut write) = (PortableWait::new(), PortableWait::new());
    // Until a write would block.
    let block = [0; 4096];
    let mut sent = 0;
    while let Ok(n) = socket.write(&block) {
        sent += n;
    }
    for (wait, count, interest) in [
        (&mut read, &reader, Interest::Readable),
        (&mut write, &writer, Interest::Writable),
    ] {
        let snapshot = source.snapshot(interest);
        let waker = count.waker();
        let mut cx = Context::from_waker(&waker);
        let fd = socket.as_fd();
        let polled = wait.poll_after_would_block(&mut cx, &source, fd, interest, snapshot);
        assert!(polled.is_pending());
    }
    engine.submit().unwrap();
    assert_eq!(
        (
            reader.0.load(Ordering::Relaxed),
            writer.0.load(Ordering::Relaxed)
        ),
        (0, 0)
    );

    // The peer takes what was sent and sends in turn, before the engine
    // looks: one event for both, which a turn between tasks takes, as
    // tasks wait.
    let mut received = vec![0; sent];
    peer.read_exact(&mut received).unwrap();
    peer.write_all(b"x").unwrap();
    engine.turn_while_busy().unwrap();
    reader.assert_released(1);
    writer.assert_released(1);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(is_ready(read.resume(
        &mut cx,
        socket.as_fd(),
        Interest::Readable
    )));
    assert!(is_ready(write.resume(
        &mut cx,
        socket.as_fd(),
        Interest::Writable
    )));
    socket.read_exact(&mut [0]).unwrap();
    socket.write_all(&block).unwrap();
}
