//! The waits that follow a task between engines, over a queue that a test
//! reports through.

use std::io::{self, Read as _, Write as _};
use std::os::fd::AsFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use crate::portable::{
    Interest, PORTABLE, PortableReadiness, PortableSource, PortableWait, clear_foreign, set_foreign,
};
use crate::queue::Queue;

#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl Woken {
    fn take(&self) -> bool {
        self.0.swap(false, Ordering::Relaxed)
    }
}

fn woken() -> (Arc<Woken>, Waker) {
    let woken = Arc::<Woken>::default();
    (woken.clone(), Waker::from(woken))
}

fn is_ready(polled: Poll<io::Result<()>>) -> bool {
    matches!(polled, Poll::Ready(Ok(())))
}

#[test]
fn a_source_is_watched_once_for_all_its_read_waits() -> io::Result<()> {
    let (queue, _entered) = Queue::entered();
    let (reader, _writer) = io::pipe()?;
    let source = PortableSource::new();
    let mut wait = PortableWait::new();
    let (woken, waker) = woken();
    let mut cx = Context::from_waker(&waker);
    let fd = reader.as_fd();
    for _ in 0..4 {
        let snapshot = source.snapshot(Interest::Readable);
        let polled =
            wait.poll_after_would_block(&mut cx, &source, fd, Interest::Readable, snapshot);
        assert!(polled.is_pending());
        assert!(queue.portable.has_pending());
        let reported = queue.report(Interest::Readable, false);
        assert!(matches!(reported[..], [ticket] if ticket & PORTABLE != 0));
        assert!(woken.take());
        assert!(is_ready(wait.resume(&mut cx, fd, Interest::Readable)));
        assert!(!queue.portable.has_pending());
    }
    assert_eq!(
        queue.asks(),
        1,
        "only the first read wait has the queue watch"
    );
    drop(wait);
    drop(source);
    assert_eq!(queue.watching(), [], "a source that is dropped is watched");
    Ok(())
}

/// A write is watched as the queue says it is: here once, so that each
/// wait has it watched again, and a wait that is cancelled has it watched
/// no more.
#[test]
fn a_write_watched_once_is_watched_again_for_each_wait() -> io::Result<()> {
    let (queue, _entered) = Queue::entered();
    let (_reader, writer) = io::pipe()?;
    let source = PortableSource::new();
    let mut wait = PortableWait::new();
    let (woken, waker) = woken();
    let mut cx = Context::from_waker(&waker);
    let fd = writer.as_fd();
    let mut block = |wait: &mut PortableWait| {
        let snapshot = source.snapshot(Interest::Writable);
        wait.poll_after_would_block(&mut cx, &source, fd, Interest::Writable, snapshot)
    };
    for round in 1..=2 {
        assert!(block(&mut wait).is_pending());
        assert_eq!(queue.asks(), round);
        queue.report(Interest::Writable, false);
        assert!(woken.take());
        assert_eq!(queue.watching(), []);
    }
    assert!(block(&mut wait).is_pending());
    assert_eq!(queue.watching(), [Interest::Writable]);
    drop(wait);
    assert_eq!(queue.watching(), [], "a write no task waits for is watched");
    assert!(!queue.portable.has_pending());
    Ok(())
}

#[test]
fn a_short_stream_read_marks_the_source_drained_until_the_next_report() -> io::Result<()> {
    let (queue, _entered) = Queue::entered();
    let (reader, mut writer) = io::pipe()?;
    let source = PortableSource::new();
    let mut wait = PortableWait::new();
    let (_, waker) = woken();
    let mut cx = Context::from_waker(&waker);
    let drained = PortableSource::is_read_drained;

    // Before the queue watches reads, a short read says nothing.
    let unwatched = source.snapshot(Interest::Readable);
    source.stream_read(unwatched, 1, 8);
    assert!(!drained(source.snapshot(Interest::Readable)));

    let fd = reader.as_fd();
    let mut block =
        |snapshot| wait.poll_after_would_block(&mut cx, &source, fd, Interest::Readable, snapshot);
    assert!(block(unwatched).is_pending());
    writer.write_all(b"hi")?;
    queue.report(Interest::Readable, false);

    let snapshot = source.snapshot(Interest::Readable);
    assert!(!drained(snapshot));
    let mut buf = [0u8; 8];
    let n = (&reader).read(&mut buf)?;
    source.stream_read(snapshot, n, buf.len());
    let short = source.snapshot(Interest::Readable);
    assert!(drained(short));

    // The next report, which here is of the end of the stream, clears the
    // mark, and a short read after the end leaves it clear.
    assert!(block(short).is_pending());
    writer.write_all(b"!")?;
    drop(writer);
    queue.report(Interest::Readable, true);
    let ended = source.snapshot(Interest::Readable);
    assert!(!drained(ended));
    let n = (&reader).read(&mut buf)?;
    source.stream_read(ended, n, buf.len());
    assert!(!drained(source.snapshot(Interest::Readable)));
    Ok(())
}

/// A wait armed once is taken out of its queue exactly once, which is told
/// whether it had fired: a queue that holds a wait past its report has to
/// let go of it then, before the descriptor closes.
#[test]
fn a_wait_armed_once_is_disarmed_once() -> io::Result<()> {
    let (queue, _entered) = Queue::entered();
    let (reader, _writer) = io::pipe()?;
    let (woken, waker) = woken();
    let mut cx = Context::from_waker(&waker);
    let fd = reader.as_fd();

    let mut fired = PortableReadiness::new();
    assert!(
        fired
            .poll_ready(&mut cx, fd, Interest::Readable)
            .is_pending()
    );
    queue.report(Interest::Readable, true);
    assert!(woken.take());
    let event = fired.poll_event(&mut cx, fd, Interest::Readable);
    assert!(matches!(event, Poll::Ready(Ok(event)) if event.is_eof()));
    drop(fired);
    assert_eq!(*queue.disarmed(), [true]);

    let mut cancelled = PortableReadiness::new();
    assert!(
        cancelled
            .poll_ready(&mut cx, fd, Interest::Readable)
            .is_pending()
    );
    drop(cancelled);
    assert_eq!(*queue.disarmed(), [true, false]);

    // Reported, and dropped before its task took the report.
    let mut dropped = PortableReadiness::new();
    assert!(
        dropped
            .poll_ready(&mut cx, fd, Interest::Readable)
            .is_pending()
    );
    queue.report(Interest::Readable, false);
    drop(dropped);
    assert_eq!(*queue.disarmed(), [true, false, true]);
    assert_eq!(queue.watching(), []);
    assert!(!queue.portable.has_pending());
    Ok(())
}

#[test]
fn a_wait_moves_to_the_engine_that_polls_it() -> io::Result<()> {
    let (origin, entered) = Queue::entered();
    let (reader, _writer) = io::pipe()?;
    let source = PortableSource::new();
    let mut wait = PortableWait::new();
    let (woken, waker) = woken();
    let mut cx = Context::from_waker(&waker);
    let fd = reader.as_fd();
    let mut block = |wait: &mut PortableWait| {
        let snapshot = source.snapshot(Interest::Readable);
        wait.poll_after_would_block(&mut cx, &source, fd, Interest::Readable, snapshot)
    };
    assert!(block(&mut wait).is_pending());
    assert_eq!(origin.watching(), [Interest::Readable]);

    // Polled on another engine, the wait leaves the first, whose queue
    // then has nothing to watch the source for, and has its task make the
    // call again before it waits on the second.
    drop(entered);
    let (dest, _entered) = Queue::entered();
    assert!(is_ready(block(&mut wait)));
    assert_eq!(origin.watching(), []);
    assert!(!origin.portable.has_pending());
    assert!(block(&mut wait).is_pending());
    assert_eq!(dest.watching(), [Interest::Readable]);

    // A second wait, polled where the first is not, cannot move a source
    // that a task waits on: it is armed once instead.
    let _back = origin.enter();
    let mut second = PortableWait::new();
    assert!(block(&mut second).is_pending());
    assert_eq!(dest.watching(), [Interest::Readable]);
    let once: Vec<_> = origin.asked().iter().map(|asked| asked.once).collect();
    assert_eq!(once, [true]);

    dest.report(Interest::Readable, false);
    assert!(woken.take());
    origin.report(Interest::Readable, false);
    assert!(woken.take());
    Ok(())
}

#[test]
fn closing_the_waits_wakes_them_and_admits_no_more() -> io::Result<()> {
    let queue = Arc::<Queue>::default();
    {
        let _entered = queue.enter();
        set_foreign()?;
    }
    let (reader, _writer) = io::pipe()?;
    let (woken, waker) = woken();
    let mut cx = Context::from_waker(&waker);
    let fd = reader.as_fd();
    // With no engine entered, on the queue the process falls back to.
    let mut wait = PortableReadiness::new();
    assert!(
        wait.poll_ready(&mut cx, fd, Interest::Readable)
            .is_pending()
    );
    assert!(wait.is_foreign());
    let source = PortableSource::new();
    let mut watched = PortableWait::new();
    let snapshot = source.snapshot(Interest::Readable);
    let polled = watched.poll_after_would_block(&mut cx, &source, fd, Interest::Readable, snapshot);
    assert!(polled.is_pending());

    queue.portable.close();
    assert!(woken.take());
    assert!(!queue.portable.has_pending());
    for wait in [&mut wait, &mut PortableReadiness::new()] {
        let polled = wait.poll_ready(&mut cx, fd, Interest::Readable);
        assert!(matches!(polled, Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Unsupported));
    }
    let polled = watched.resume(&mut cx, fd, Interest::Readable);
    assert!(matches!(polled, Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Unsupported));
    clear_foreign();
    Ok(())
}
