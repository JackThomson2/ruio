//! Portable waits polled outside ruio, with an explicitly driven engine of
//! the build's: a kqueue, or an epoll instance.
#![cfg(any(ruio_epoll, ruio_kqueue))]

mod support;

use std::future::poll_fn;
use std::io::{self, Write};
use std::net::{TcpStream as StdTcp, UdpSocket as StdUdp};
use std::pin::pin;
use std::sync::{Mutex, PoisonError};

use ruio::io::portable::Interest;
#[cfg(ruio_epoll)]
use ruio::io::{clear_foreign_epoll as clear_foreign, set_foreign_epoll as set_foreign};
#[cfg(ruio_kqueue)]
use ruio::io::{clear_foreign_kqueue as clear_foreign, set_foreign_kqueue as set_foreign};
use ruio::net::portable::{TcpListener, UdpSocket};

// Only this binary's tests share the setting. The caller drives its engine
// until the off-runtime task finishes. Bound the notification, not the I/O:
// a test timeout must not repoll a future whose real wake was lost.
fn drive_for(test: impl FnOnce() -> io::Result<()> + Send + 'static) -> io::Result<()> {
    static SETTING: Mutex<()> = Mutex::new(());
    let _exclusive = SETTING.lock().unwrap_or_else(PoisonError::into_inner);
    ruio::Runtime::new()?.block_on(async {
        set_foreign()?;
        let (done, finished) = ruio::sync::oneshot::channel();
        let worker = std::thread::spawn(move || {
            let result = test();
            let _ = done.send(());
            result
        });
        let _ = support::within(finished).await;
        clear_foreign();
        worker.join().unwrap()
    })
}

// Make progress possible only after the operation installs the task's waker.
async fn after_pending<F: Future>(future: F, release: impl FnOnce()) -> F::Output {
    let mut future = pin!(future);
    let mut release = Some(release);
    poll_fn(|cx| {
        let polled = future.as_mut().poll(cx);
        if let Some(release) = release.take() {
            assert!(polled.is_pending());
            release();
        }
        polled
    })
    .await
}

#[test]
fn a_plain_thread_waits_for_accept_and_then_for_input() -> io::Result<()> {
    drive_for(|| {
        futures_executor::block_on(async {
            assert!(ruio::try_handle().is_none());
            assert!(tokio::runtime::Handle::try_current().is_err());
            let listener = TcpListener::bind("127.0.0.1:0")?;
            let addr = listener.local_addr()?;
            let mut peer = None;
            let (stream, _) = after_pending(listener.accept(), || {
                peer = Some(StdTcp::connect(addr).unwrap());
            })
            .await?;
            let (read, bytes) = after_pending(stream.read_exact(Vec::with_capacity(4)), || {
                peer.as_mut().unwrap().write_all(b"ping").unwrap();
            })
            .await;
            read?;
            assert_eq!(bytes, b"ping");
            Ok(())
        })
    })
}

#[test]
fn clearing_the_fallback_keeps_an_armed_datagram_wait() -> io::Result<()> {
    drive_for(|| {
        futures_executor::block_on(async {
            let udp = UdpSocket::from_std(StdUdp::bind("127.0.0.1:0")?)?;
            let addr = udp.local_addr()?;
            let sender = StdUdp::bind("127.0.0.1:0")?;
            after_pending(poll_fn(|cx| udp.poll_recv_ready(cx)), || {
                clear_foreign();
                sender.send_to(b"x", addr).unwrap();
            })
            .await?;
            let mut byte = [0];
            assert_eq!(udp.try_io(Interest::READABLE, |s| s.recv(&mut byte))?, 1);
            assert_eq!(byte, *b"x");
            assert_eq!(
                udp.writable().await.unwrap_err().kind(),
                io::ErrorKind::Unsupported
            );
            Ok(())
        })
    })
}

/// The descriptor waited for is a kqueue of the test's own, which Darwin's
/// calls make and read.
#[cfg(ruio_kqueue)]
#[test]
fn a_tokio_task_waits_for_a_read_only_queue_after_leaving_its_origin() -> io::Result<()> {
    use std::os::fd::AsRawFd;

    use futures_util::FutureExt;
    use ruio::io::portable::{AsyncFd, Ready};
    use support::kqueue::{kevent, queue};

    drive_for(|| {
        let (pipe, mut writer) = io::pipe()?;
        let ident = pipe.as_raw_fd() as usize;
        let change = move || libc::kevent {
            ident,
            filter: libc::EVFILT_READ,
            flags: libc::EV_ADD | libc::EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        let origin = ruio::Runtime::new()?;
        let fd = origin.block_on(async {
            let fd = AsyncFd::with_interest(queue()?, Interest::READABLE)?;
            kevent(fd.get_ref(), &[change()], &mut [])?;
            assert!(
                poll_fn(|cx| fd.poll_read_ready(cx))
                    .now_or_never()
                    .is_none()
            );
            io::Result::Ok(fd)
        })?;

        let sidecar = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()?;
        let reader = sidecar.spawn(async move {
            assert!(ruio::try_handle().is_none());
            let guard = after_pending(poll_fn(|cx| fd.poll_read_ready(cx)), || {
                writer.write_all(b"x").unwrap();
            })
            .await?;
            assert_eq!(guard.ready(), Ready::READABLE);
            let mut events = [change()];
            assert_eq!(kevent(guard.get_inner(), &[], &mut events)?, 1);
            let event = events[0];
            assert_eq!(
                (event.ident, event.filter),
                (pipe.as_raw_fd() as usize, libc::EVFILT_READ)
            );
            Ok(())
        });
        sidecar.block_on(reader).unwrap()
    })
}
