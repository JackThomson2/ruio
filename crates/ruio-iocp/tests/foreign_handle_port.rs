//! Routing of off-runtime handle waits. The process-wide setting is
//! exercised in its own test binary.
#![cfg(windows)]

use std::io;
use std::os::windows::io::AsHandle;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use ruio_engine::{Build, Engine};
use ruio_iocp::portable::{HandleWait, clear_foreign_handle_port, set_foreign_handle_port};
use ruio_iocp::{Builder, Iocp};

#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn drive(port: &Iocp, woke: &Count) -> io::Result<()> {
    let limit = Instant::now() + Duration::from_secs(5);
    while woke.0.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < limit, "no wake from selected port");
        port.park(Some(Duration::from_millis(10)))?;
    }
    Ok(())
}

#[test]
fn the_setting_routes_only_new_waits_without_a_local_engine() -> io::Result<()> {
    let (end, gate) = mpsc::channel();
    let target = thread::spawn(move || {
        let _ = gate.recv();
    });
    let poll = |wait: &mut HandleWait, woke: &Arc<Count>| {
        let waker = Waker::from(woke.clone());
        wait.poll_wait(&mut Context::from_waker(&waker), target.as_handle())
    };
    let first = Builder::new().build()?;
    let second = Builder::new().build()?;
    let (mut foreign, mut local) = (HandleWait::new(), HandleWait::new());
    let (a, b) = (Arc::<Count>::default(), Arc::<Count>::default());
    {
        let _entered = first.enter();
        set_foreign_handle_port()?;
    }
    assert_eq!(
        set_foreign_handle_port().unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
    assert!(poll(&mut foreign, &a).is_pending());
    {
        let _entered = second.enter();
        assert!(poll(&mut local, &b).is_pending());
        set_foreign_handle_port()?;
    }
    let mut cancelled = HandleWait::new();
    let c = Arc::<Count>::default();
    assert!(poll(&mut cancelled, &c).is_pending());
    cancelled.cancel();
    clear_foreign_handle_port();
    assert!(
        matches!(poll(&mut cancelled, &c), Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Unsupported)
    );

    end.send(()).unwrap();
    drive(&second, &b)?;
    assert!(matches!(poll(&mut local, &b), Poll::Ready(Ok(()))));
    assert_eq!(a.0.load(Ordering::SeqCst), 0, "the first wait did not move");
    assert_eq!(
        c.0.load(Ordering::SeqCst),
        0,
        "the cancelled wait did not wake"
    );
    drive(&first, &a)?;
    assert!(matches!(poll(&mut foreign, &a), Poll::Ready(Ok(()))));

    // Keeping the OS port open does not keep a dispatcher behind it.
    let held = second.unparker();
    {
        let _entered = second.enter();
        set_foreign_handle_port()?;
    }
    drop(second);
    assert!(
        matches!(poll(&mut local, &b), Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Unsupported)
    );
    drop(held);
    clear_foreign_handle_port();
    target.join().unwrap();
    Ok(())
}
