//! Nonblocking socketpair I/O through the engine's registrations, without
//! the executor or the facade.
#![cfg(any(target_os = "linux", target_os = "android"))]

use std::cell::RefCell;
use std::fs::File;
use std::io::{self, Read, Write};
use std::mem::ManuallyDrop;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::net::{UnixDatagram, UnixStream};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker};
use std::time::{Duration, Instant};

use ruio_engine::{Build, Engine, LocalWaker, Unpark};
use ruio_epoll::{Builder, Epoll, Interest, Readiness};

const LIMIT: Duration = Duration::from_secs(5);

fn setup() -> (Epoll, UnixStream, UnixStream) {
    let (socket, peer) = UnixStream::pair().unwrap();
    socket.set_nonblocking(true).unwrap();
    peer.set_nonblocking(true).unwrap();
    (Builder::new().build().unwrap(), socket, peer)
}

fn poll(wait: &mut Readiness, waker: &Waker) -> Poll<io::Result<()>> {
    Pin::new(wait).poll(&mut Context::from_waker(waker))
}

fn is_ready(wait: &mut Readiness) -> bool {
    matches!(poll(wait, Waker::noop()), Poll::Ready(Ok(())))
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
    assert!(is_ready(&mut write));
    assert!(poll(&mut read, &latest.waker()).is_pending());
    // A write to the peer wakes the parked engine through the socket.
    let writing = std::thread::spawn(move || peer.write_all(b"x").unwrap());
    engine.park(Some(LIMIT)).unwrap();
    writing.join().unwrap();
    latest.assert_released(1);
    assert!(is_ready(&mut read));
}

#[test]
fn cancelling_a_probed_wait_cannot_deliver_its_report_to_a_replacement() {
    let (engine, mut socket, mut peer) = setup();
    // Ready before the registration, and so before the instance watches.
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
    engine.submit().unwrap(); // would deliver the report taken before
    assert!(poll(&mut read, &next.waker()).is_pending());
    drop(peer); // the end of the stream is readable
    engine.park(Some(LIMIT)).unwrap();
    next.assert_released(1);
    assert!(is_ready(&mut read));
}

#[test]
fn park_delivering_probed_io_consumes_a_prior_unpark() {
    let (engine, socket, mut peer) = setup();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    let mut read = reg.readable();
    assert!(poll(&mut read, Waker::noop()).is_pending());
    peer.write_all(b"x").unwrap();
    assert!(engine.has_work()); // take the report before posting the permit
    engine.unparker().unpark();
    engine.park(Some(LIMIT)).unwrap();
    assert!(is_ready(&mut read));
    assert!(!engine.has_work());

    let timeout = Duration::from_millis(20);
    let start = Instant::now();
    engine.park(Some(timeout)).unwrap();
    assert!(start.elapsed() >= timeout, "a permit woke two parks");
}

#[test]
fn probe_and_submit_preserve_a_single_remote_permit_for_park() {
    let engine = Builder::new().build().unwrap();
    let remote = engine.unparker();
    std::thread::spawn(move || {
        remote.unpark();
        remote.unpark();
    })
    .join()
    .unwrap();
    assert!(engine.has_work());
    engine.submit().unwrap();
    assert!(engine.has_work());
    engine.unparker().unpark();
    let start = Instant::now();
    engine.park(Some(LIMIT)).unwrap();
    assert!(start.elapsed() < LIMIT);
    assert!(!engine.has_work());
}

#[test]
fn a_forgotten_wait_still_owns_its_registered_descriptor() {
    let (engine, socket, mut peer) = setup();
    let reg = engine.handle().register(socket.as_fd()).unwrap();
    let count = Arc::<Count>::default();
    let mut read = reg.readable();
    assert!(poll(&mut read, &count.waker()).is_pending());
    // Not dropped, as a wait that is forgotten is not, for as long as the
    // test looks, and then dropped, so that the test leaks nothing.
    let read = ManuallyDrop::new(read);
    drop(reg);
    drop(socket);
    peer.write_all(b"x").unwrap();
    engine.park(Some(LIMIT)).unwrap();
    count.assert_released(1);
    drop(ManuallyDrop::into_inner(read));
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
    assert!(is_ready(&mut read));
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
    assert!(reg.is_read_drained());
    // The instance goes on watching with no wait to deliver to.
    peer.write_all(b"x").unwrap();
    engine.park(Some(LIMIT)).unwrap();
    assert!(reg.is_ready(Interest::Readable));
    assert!(is_ready(&mut reg.ready(Interest::Readable)));
}

/// What a turn says of the load on its thread is whether it had something
/// to report of more than one descriptor, in however many directions each.
#[test]
fn a_turn_tells_one_descriptor_from_several() {
    let (engine, socket, mut peer) = setup();
    let (other, mut others_peer) = UnixStream::pair().unwrap();
    other.set_nonblocking(true).unwrap();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    let other = engine.handle().register_owned(other.into()).unwrap();
    assert!(!reg.reported_several_last_turn());

    // One descriptor, with room to write and something to read.
    let (mut read, mut write) = (reg.readable(), reg.writable());
    assert!(poll(&mut read, Waker::noop()).is_pending());
    assert!(poll(&mut write, Waker::noop()).is_pending());
    peer.write_all(b"x").unwrap();
    engine.park(Some(LIMIT)).unwrap();
    assert!(is_ready(&mut read) && is_ready(&mut write));
    assert!(!reg.reported_several_last_turn());

    // Two descriptors in one turn.
    let (mut read, mut others_read) = (reg.readable(), other.readable());
    assert!(poll(&mut read, Waker::noop()).is_pending());
    assert!(poll(&mut others_read, Waker::noop()).is_pending());
    others_peer.write_all(b"y").unwrap();
    engine.park(Some(LIMIT)).unwrap();
    assert!(is_ready(&mut read) && is_ready(&mut others_read));
    assert!(other.reported_several_last_turn());

    // A turn that finds nothing.
    engine.submit().unwrap();
    assert!(!reg.reported_several_last_turn());
}

/// The instance reports a direction once as it becomes ready, so a level
/// wait for one it has reported already has the kernel look again.
#[test]
fn a_level_wait_finds_what_was_ready_before_it() {
    let (engine, socket, mut peer) = setup();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    reg.clear_ready(Interest::Readable);
    assert!(poll(&mut reg.ready(Interest::Readable), Waker::noop()).is_pending());
    peer.write_all(b"x").unwrap();
    engine.submit().unwrap();
    assert!(reg.is_ready(Interest::Readable));
    let count = Arc::<Count>::default();
    let mut read = reg.readable();
    assert!(poll(&mut read, &count.waker()).is_pending());
    engine.park(Some(LIMIT)).unwrap();
    count.assert_released(1);
    assert!(is_ready(&mut read));
}

/// An instance watches the open file, not the descriptor it was given, so
/// that closing a duplicate alone would leave it reporting the file.
#[test]
fn a_descriptor_taken_back_or_dropped_is_reported_no_more() {
    let (engine, socket, mut peer) = setup();
    // Another descriptor stays watched, so that the engine goes on looking
    // at its instance, and has reported what it had to at first.
    let (other, _others_peer) = UnixStream::pair().unwrap();
    let other = engine.handle().register_owned(other.into()).unwrap();
    let mut others_read = other.readable();
    assert!(poll(&mut others_read, Waker::noop()).is_pending());

    let watch = |socket: UnixStream| {
        let reg = engine.handle().register(socket.as_fd()).unwrap();
        reg.clear_ready(Interest::Readable);
        assert!(poll(&mut reg.ready(Interest::Readable), Waker::noop()).is_pending());
        engine.submit().unwrap();
        (reg, socket)
    };
    let (reg, socket) = watch(socket);
    let duplicate = reg.try_into_owned_fd().unwrap();
    peer.write_all(b"x").unwrap();
    assert!(!engine.has_work(), "a descriptor taken back is reported");
    drop(duplicate);

    let (reg, socket) = watch(socket);
    drop(reg);
    peer.write_all(b"y").unwrap();
    assert!(!engine.has_work(), "a duplicate that is closed is reported");
    drop(socket);
}

#[test]
fn a_short_stream_read_is_known_to_have_drained_the_socket() {
    let (engine, mut socket, mut peer) = setup();
    let reg = engine.handle().register(socket.as_fd()).unwrap();
    let mut buf = [0; 8];
    // A read that fills its buffer may have left more, and one that does
    // not has left nothing.
    for (sent, requested, drained) in [(&b"abc"[..], 3, false), (&b"defg"[..], 8, true)] {
        reg.clear_ready(Interest::Readable);
        let mut wait = reg.ready(Interest::Readable);
        assert!(poll(&mut wait, Waker::noop()).is_pending());
        peer.write_all(sent).unwrap();
        engine.park(Some(LIMIT)).unwrap();
        assert!(is_ready(&mut wait));
        let n = socket.read(&mut buf[..requested]).unwrap();
        assert_eq!(n, sent.len());
        reg.stream_read(n, requested);
        assert_eq!(reg.is_read_drained(), drained, "{sent:?}");
    }
    // A stream that has ended stays ready, even once its last bytes are
    // read.
    peer.write_all(b"h").unwrap();
    drop(peer);
    let mut wait = reg.ready(Interest::Readable);
    assert!(poll(&mut wait, Waker::noop()).is_pending());
    engine.park(Some(LIMIT)).unwrap();
    assert!(is_ready(&mut wait));
    let n = socket.read(&mut buf).unwrap();
    reg.stream_read(n, buf.len());
    assert!(reg.is_ready(Interest::Readable));
    assert_eq!(socket.read(&mut buf).unwrap(), 0);
}

/// A write's readiness is kept as a read's is: the wait after a write that
/// would block is for the instance's next report, which comes once the
/// peer has made room.
#[test]
fn a_full_socket_is_reported_once_it_has_room() {
    let (engine, mut socket, mut peer) = setup();
    let reg = engine.handle().register(socket.as_fd()).unwrap();
    let block = [0; 4096];
    let mut sent = 0;
    let full = loop {
        match socket.write(&block) {
            Ok(n) => sent += n,
            Err(e) => break e,
        }
    };
    assert_eq!(full.kind(), io::ErrorKind::WouldBlock);
    reg.clear_ready(Interest::Writable);
    let count = Arc::<Count>::default();
    let mut wait = reg.ready(Interest::Writable);
    assert!(poll(&mut wait, &count.waker()).is_pending());
    engine.submit().unwrap();
    assert!(!reg.is_ready(Interest::Writable), "a full socket is ready");

    let mut received = vec![0; sent];
    peer.read_exact(&mut received).unwrap();
    engine.park(Some(LIMIT)).unwrap();
    count.assert_released(1);
    assert!(is_ready(&mut wait));
    socket.write_all(&block).unwrap();
}

/// A pipe's reader hears that its writer has gone by a hang-up alone, with
/// nothing to read, and its writer that its reader has gone by an error,
/// with no room to write.
#[test]
fn a_hang_up_or_an_error_ends_the_wait_in_its_direction() {
    let engine = Builder::new().build().unwrap();
    let (reader, writer) = io::pipe().unwrap();
    let reg = engine.handle().register_owned(reader.into()).unwrap();
    let count = Arc::<Count>::default();
    let mut read = reg.readable();
    assert!(poll(&mut read, &count.waker()).is_pending());
    drop(writer);
    engine.park(Some(LIMIT)).unwrap();
    count.assert_released(1);
    assert!(is_ready(&mut read));

    let (reader, mut writer) = io::pipe().unwrap();
    // SAFETY: the call sets a flag of the open pipe, and takes no pointer.
    let nonblocking = unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) };
    assert_eq!(nonblocking, 0);
    while writer.write(&[0; 4096]).is_ok() {}
    let reg = engine.handle().register_owned(writer.into()).unwrap();
    reg.clear_ready(Interest::Writable);
    let count = Arc::<Count>::default();
    let mut write = reg.ready(Interest::Writable);
    assert!(poll(&mut write, &count.waker()).is_pending());
    engine.submit().unwrap();
    assert!(
        poll(&mut write, &count.waker()).is_pending(),
        "a full pipe is ready"
    );
    drop(reader);
    engine.park(Some(LIMIT)).unwrap();
    count.assert_released(1);
    assert!(is_ready(&mut write));
}

#[test]
fn a_busy_turn_looks_at_the_instance_only_for_a_wait() {
    let (engine, socket, mut peer) = setup();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    reg.clear_ready(Interest::Readable);
    assert!(poll(&mut reg.ready(Interest::Readable), Waker::noop()).is_pending());
    engine.submit().unwrap();
    peer.write_all(b"x").unwrap();
    // Nothing waits for the descriptor: its report can wait too.
    engine.turn_while_busy().unwrap();
    assert!(!reg.is_ready(Interest::Readable));
    let mut wait = reg.ready(Interest::Readable);
    assert!(poll(&mut wait, Waker::noop()).is_pending());
    engine.turn_while_busy().unwrap();
    assert!(is_ready(&mut wait));
}

/// A file on a disk is always ready, and the instance refuses to watch it.
#[test]
fn a_wait_that_cannot_be_armed_fails_and_changes_nothing() {
    let engine = Builder::new().build().unwrap();
    let file = File::open(std::env::current_exe().unwrap()).unwrap();
    let reg = engine.handle().register_owned(file.into()).unwrap();
    assert!(
        matches!(poll(&mut reg.readable(), Waker::noop()), Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::PermissionDenied)
    );
    assert!(reg.is_ready(Interest::Readable));
    assert!(!engine.has_work());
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

/// The instance reports both directions of a descriptor as one event, of
/// which a waker that turns the engine must find the other half.
#[test]
fn a_nested_park_can_deliver_the_rest_of_a_ready_batch() {
    let (engine, socket, mut peer) = setup();
    let engine = Rc::new(engine);
    let _entered = engine.enter();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    let (mut read, mut write) = (reg.readable(), reg.writable());
    peer.write_all(b"x").unwrap(); // both directions are ready
    let waker = Arc::new(Reenter).into();
    assert!(poll(&mut read, &waker).is_pending());
    assert!(poll(&mut write, &waker).is_pending());

    let nested = engine.clone();
    ON_WAKE.set(Some(Box::new(move || {
        // Either direction can be first. Replace the other's waker so only
        // this first delivery re-enters the engine.
        let other = match (
            poll(&mut read, Waker::noop()),
            poll(&mut write, Waker::noop()),
        ) {
            (Poll::Ready(Ok(())), Poll::Pending) => &mut write,
            (Poll::Pending, Poll::Ready(Ok(()))) => &mut read,
            state => panic!("expected one delivered direction, got {state:?}"),
        };
        nested.park(Some(LIMIT)).unwrap();
        assert!(is_ready(other));
    })));
    engine.park(Some(LIMIT)).unwrap();
    assert!(ON_WAKE.take().is_none(), "neither direction woke the task");
}

/// What a waker has a look take during a turn waits for the next turn,
/// which bounds what one turn delivers by what it found.
#[test]
fn a_look_during_delivery_is_left_to_the_next_turn() {
    let (engine, socket, mut peer) = setup();
    let (other, mut others_peer) = UnixStream::pair().unwrap();
    other.set_nonblocking(true).unwrap();
    let engine = Rc::new(engine);
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    let other = engine.handle().register_owned(other.into()).unwrap();
    let mut others_read = other.readable();
    assert!(poll(&mut others_read, Waker::noop()).is_pending());
    peer.write_all(b"x").unwrap(); // both directions are ready
    let (mut read, mut write) = (reg.readable(), reg.writable());
    assert!(poll(&mut read, Waker::noop()).is_pending());
    assert!(poll(&mut write, &Arc::new(Reenter).into()).is_pending());

    let nested = engine.clone();
    ON_WAKE.set(Some(Box::new(move || {
        others_peer.write_all(b"y").unwrap();
        assert!(nested.has_work());
    })));
    engine.park(Some(LIMIT)).unwrap();
    assert!(ON_WAKE.take().is_none(), "the write did not wake its task");
    assert!(is_ready(&mut read) && is_ready(&mut write));
    assert!(poll(&mut others_read, Waker::noop()).is_pending());
    engine.submit().unwrap();
    assert!(is_ready(&mut others_read));
}

#[test]
fn a_waker_can_cancel_and_rearm_during_delivery() {
    let (engine, socket, mut peer) = setup();
    let _entered = engine.enter();
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    assert!(reg.is_current());
    let (mut write, mut old) = (reg.writable(), reg.readable());
    let cancelled = Arc::<Count>::default();
    let rearmed = Arc::<Count>::default();
    assert!(poll(&mut old, &cancelled.waker()).is_pending());
    assert!(poll(&mut write, &Arc::new(Reenter).into()).is_pending());
    let next = rearmed.waker();
    let armed = Rc::new(RefCell::new(None));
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

static LOCAL_WAKER: LocalWaker = LocalWaker {
    vtable: &RawWakerVTable::new(clone_local, wake_release_local, wake_local, release_local),
    retain: retain_local,
    release: release_local,
    wake: wake_local,
    wake_release: wake_release_local,
};

/// How many times a waker of [`local_waker`] was cloned.
static CLONES: AtomicUsize = AtomicUsize::new(0);

/// A task as an executor counts it, and a waker for it that the hooks of
/// [`LOCAL_WAKER`] know.
fn local_waker() -> (Arc<Count>, Waker) {
    let task = Arc::<Count>::default();
    let data = Arc::into_raw(task.clone()).cast();
    // SAFETY: the waker owns this reference to the task, and the functions
    // of its vtable keep that across clones, wakes and drops.
    (task, unsafe { Waker::new(data, LOCAL_WAKER.vtable) })
}

unsafe fn clone_local(data: *const ()) -> RawWaker {
    CLONES.fetch_add(1, Ordering::Relaxed);
    // SAFETY: the waker being cloned holds a reference to the task.
    unsafe { retain_local(data) };
    RawWaker::new(data, LOCAL_WAKER.vtable)
}

unsafe fn retain_local(data: *const ()) -> bool {
    // SAFETY: `data` is a task that a waker keeps alive.
    unsafe { Arc::increment_strong_count(data.cast::<Count>()) };
    true
}

unsafe fn release_local(data: *const ()) {
    // SAFETY: the caller gives back a reference to the task.
    unsafe { Arc::decrement_strong_count(data.cast::<Count>()) };
}

unsafe fn wake_local(data: *const ()) {
    // SAFETY: the caller holds a reference to the task for this wake.
    let task = unsafe { &*data.cast::<Count>() };
    task.0.fetch_add(1, Ordering::Relaxed);
}

unsafe fn wake_release_local(data: *const ()) {
    // SAFETY: the caller hands over its reference to the task.
    unsafe { Arc::from_raw(data.cast::<Count>()) }.wake();
}

/// A task of the executor's is held by a reference the executor counts,
/// which costs it no atomic operation, where a clone of its waker and the
/// clone's drop cost one each.
#[test]
fn a_task_of_the_executors_is_held_by_the_reference_it_counts() {
    let (engine, socket, mut peer) = setup();
    // SAFETY: the wakers with the vtable are `local_waker`'s, whose tasks
    // the hooks count and wake as the wakers themselves would.
    unsafe { engine.set_local_waker(LOCAL_WAKER) };
    let reg = engine.handle().register_owned(socket.into()).unwrap();
    let (task, waker) = local_waker();
    // The test's own reference, the waker's, and any the engine holds.
    let held = || Arc::strong_count(&task) - 2;
    let wakes = || task.0.load(Ordering::Relaxed);

    let mut read = reg.readable();
    assert!(poll(&mut read, &waker).is_pending());
    assert!(poll(&mut read, &waker).is_pending());
    assert_eq!(held(), 1, "a wait holds its task once");
    drop(read);
    assert_eq!((held(), wakes()), (0, 0), "a wait that is dropped lets go");

    let mut read = reg.readable();
    assert!(poll(&mut read, &waker).is_pending());
    peer.write_all(b"x").unwrap();
    engine.park(Some(LIMIT)).unwrap();
    assert_eq!((held(), wakes()), (0, 1), "a report wakes and lets go");
    assert!(is_ready(&mut read));

    let read = reg.readable();
    let mut read = ManuallyDrop::new(read);
    assert!(poll(&mut read, &waker).is_pending());
    drop(engine);
    assert_eq!((held(), wakes()), (0, 2), "an engine that goes wakes");
    drop(ManuallyDrop::into_inner(read));
    assert_eq!(
        CLONES.load(Ordering::Relaxed),
        0,
        "the engine cloned a waker"
    );
}

/// Linux reports a datagram socket writable each time one of its datagrams
/// is taken, so an instance that watched the writes of a socket whose
/// writes never waited would wake its engine for every datagram sent.
#[test]
fn a_direction_is_not_watched_until_a_wait_in_it() {
    let engine = Builder::new().build().unwrap();
    let (socket, peer) = UnixDatagram::pair().unwrap();
    socket.set_nonblocking(true).unwrap();
    let reg = engine.handle().register(socket.as_fd()).unwrap();
    let mut read = reg.readable();
    assert!(poll(&mut read, Waker::noop()).is_pending());
    engine.submit().unwrap();
    let exchange = || {
        socket.send(b"x").unwrap();
        peer.recv(&mut [0]).unwrap();
    };
    exchange();
    assert!(!engine.has_work(), "a write that never waited is reported");

    // Once a write has waited, the instance goes on reporting them.
    let mut write = reg.writable();
    assert!(poll(&mut write, Waker::noop()).is_pending());
    engine.submit().unwrap();
    assert!(is_ready(&mut write));
    exchange();
    assert!(engine.has_work());
    assert!(poll(&mut read, Waker::noop()).is_pending());
}
