//! The waits of `portable`, whose source is `ruio-readiness`'s, on a kqueue.

use std::io;
use std::os::fd::AsFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use ruio_engine::{Build, Engine};

use crate::portable::{clear_foreign, set_foreign};
use crate::sys;
use crate::{Interest, PortableReadiness, PortableSource, PortableWait};

#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[test]
fn engine_shutdown_closes_admission_while_a_foreign_poll_pins_the_fd() -> io::Result<()> {
    let engine = crate::Builder::new().build()?;
    let pinned = engine.handle().engine()?.shared.clone();
    {
        let _entered = engine.enter();
        set_foreign()?;
    }
    let (reader, _writer) = io::pipe()?;
    let woken = Arc::<Woken>::default();
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    let mut wait = PortableReadiness::new();
    assert!(
        wait.poll_ready(&mut cx, reader.as_fd(), Interest::Readable)
            .is_pending()
    );
    drop(engine);
    assert!(woken.0.load(Ordering::Relaxed));
    for wait in [&mut wait, &mut PortableReadiness::new()] {
        assert!(
            matches!(wait.poll_ready(&mut cx, reader.as_fd(), Interest::Readable),
            Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Unsupported)
        );
    }
    drop(pinned);
    clear_foreign();
    Ok(())
}

#[test]
fn persistent_source_reuses_its_read_filter_across_waits() -> io::Result<()> {
    use std::io::{Read as _, Write as _};

    let engine = crate::Builder::new().build()?;
    let _entered = engine.enter();
    let (mut reader, mut writer) = io::pipe()?;
    let source = PortableSource::new();
    let mut wait = PortableWait::new();
    let woken = Arc::<Woken>::default();
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);

    for round in 0..4 {
        woken.0.store(false, Ordering::Relaxed);
        let snapshot = source.snapshot(Interest::Readable);
        let before = sys::CHANGE_CALLS.get();
        assert!(
            wait.poll_after_would_block(
                &mut cx,
                &source,
                reader.as_fd(),
                Interest::Readable,
                snapshot,
            )
            .is_pending()
        );
        assert_eq!(
            sys::CHANGE_CALLS.get() - before,
            usize::from(round == 0),
            "only the first read wait installs the persistent filter"
        );
        writer.write_all(b"x")?;
        engine.park(Some(std::time::Duration::from_secs(5)))?;
        assert!(woken.0.load(Ordering::Relaxed));
        assert!(matches!(
            wait.resume(&mut cx, reader.as_fd(), Interest::Readable),
            Poll::Ready(Ok(()))
        ));
        let mut byte = [0];
        reader.read_exact(&mut byte)?;
    }
    Ok(())
}

#[test]
fn portable_stream_read_marks_drained_until_next_event_or_eof() -> io::Result<()> {
    use std::io::{Read as _, Write as _};

    let engine = crate::Builder::new().build()?;
    let _entered = engine.enter();
    let (mut reader, mut writer) = io::pipe()?;
    let source = PortableSource::new();
    let mut wait = PortableWait::new();
    let woken = Arc::<Woken>::default();
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);

    // Before the read filter is installed, stream_read does not mark drained.
    let before_install = source.snapshot(Interest::Readable);
    source.stream_read(before_install, 1, 8);
    assert!(!PortableSource::is_read_drained(
        source.snapshot(Interest::Readable)
    ));

    // Arm once to install the persistent EV_CLEAR read filter.
    assert!(
        wait.poll_after_would_block(
            &mut cx,
            &source,
            reader.as_fd(),
            Interest::Readable,
            before_install,
        )
        .is_pending()
    );
    writer.write_all(b"hi")?;
    engine.park(Some(std::time::Duration::from_secs(5)))?;
    assert!(matches!(
        wait.resume(&mut cx, reader.as_fd(), Interest::Readable),
        Poll::Ready(Ok(()))
    ));

    let snap = source.snapshot(Interest::Readable);
    assert!(!PortableSource::is_read_drained(snap));
    let mut buf = [0u8; 8];
    let n = reader.read(&mut buf)?;
    assert_eq!(n, 2);
    source.stream_read(snap, n, buf.len());
    let drained = source.snapshot(Interest::Readable);
    assert!(PortableSource::is_read_drained(drained));

    // Parking with the drained snapshot reuses the cached attachment and
    // wakes when the next event arrives, clearing the drained hint.
    woken.0.store(false, Ordering::Relaxed);
    assert!(
        wait.poll_after_would_block(
            &mut cx,
            &source,
            reader.as_fd(),
            Interest::Readable,
            drained,
        )
        .is_pending()
    );
    writer.write_all(b"!")?;
    drop(writer);
    engine.park(Some(std::time::Duration::from_secs(5)))?;
    assert!(woken.0.load(Ordering::Relaxed));
    assert!(matches!(
        wait.resume(&mut cx, reader.as_fd(), Interest::Readable),
        Poll::Ready(Ok(()))
    ));

    // Once EOF has been delivered, a short read must not mark drained.
    let eof_snap = source.snapshot(Interest::Readable);
    assert!(!PortableSource::is_read_drained(eof_snap));
    let n = reader.read(&mut buf)?;
    assert_eq!(n, 1);
    source.stream_read(eof_snap, n, buf.len());
    assert!(!PortableSource::is_read_drained(
        source.snapshot(Interest::Readable)
    ));
    Ok(())
}
