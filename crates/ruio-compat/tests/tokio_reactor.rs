//! ruio's portable streams, listeners, UDP sockets and, on Unix, a child's pipes
//! polled by tokio's runtimes with `TokioReactor` as the foreign reactor:
//! their waits go to tokio's reactor. No foreign ring is set in this test
//! binary, so a wait that went to one would fail with `Unsupported` instead;
//! kqueue and IOCP also return `Unsupported` with nowhere to wait.

#![cfg(all(feature = "tokio-reactor", any(ruio_uring, ruio_iocp, ruio_kqueue)))]

use std::future::{Future, poll_fn};
use std::io;
use std::net::UdpSocket as StdUdp;
use std::pin::pin;
use std::process::Stdio;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use ruio::io::portable::Interest;
use ruio::net::portable::{TcpListener, TcpStream, UdpSocket};
use ruio::process::Command;
use ruio_compat::{PortableCompat, TokioReactor};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// How long a test waits for anything before it is considered hung.
const PATIENCE: Duration = Duration::from_secs(10);

/// `len` bytes that repeat only every 251.
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|index| (index % 251) as u8).collect()
}

/// Sets tokio's reactor as the foreign one, and checks that no foreign ring
/// is set.
fn set() {
    ruio::io::set_foreign_reactor(&TokioReactor);
    #[cfg(ruio_uring)]
    assert!(ruio::uring::foreign_ring().is_none());
}

/// Runs `future` on a current-thread runtime of tokio's.
fn on_current_thread<Fut: Future<Output = io::Result<()>>>(future: Fut) {
    set();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime
        .block_on(async { tokio::time::timeout(PATIENCE, future).await })
        .expect("finished in time")
        .unwrap();
}

/// Runs `future` as a task on the workers of a multi-threaded runtime of
/// tokio's.
fn on_workers<Fut>(future: Fut)
where
    Fut: Future<Output = io::Result<()>> + Send + 'static,
{
    set();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    runtime
        .block_on(async { tokio::time::timeout(PATIENCE, tokio::spawn(future)).await })
        .expect("finished in time")
        .unwrap()
        .unwrap();
}

/// Echoes what `stream` reads until the end, through tokio's traits.
async fn echo(stream: TcpStream) -> io::Result<()> {
    let mut stream = PortableCompat::new(stream);
    let mut buf = vec![0; 64 << 10];
    loop {
        let read = stream.read(&mut buf).await?;
        if read == 0 {
            return stream.shutdown().await;
        }
        stream.write_all(&buf[..read]).await?;
    }
}

/// The UDP receive driver drains on its own handle, not through Tokio.
/// Replacing its waker and clearing a stale hint must both reach the
/// underlying registration, including for an unconnected Winsock socket.
#[test]
fn udp_receive_rearms_on_tokios_reactor() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Wake, ready};

    struct Old(AtomicBool);
    impl Wake for Old {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    // The reactor cannot deliver a wake between installing and replacing
    // `old_waker`. A wake already in flight would legitimately reach it.
    on_current_thread(async {
        let original = StdUdp::bind("127.0.0.1:0")?;
        let calls = original.try_clone()?;
        let socket = Arc::new(UdpSocket::from_std(original)?);
        let addr = socket.local_addr()?;
        let sender = UdpSocket::from_std(StdUdp::bind("127.0.0.1:0")?)?;
        for packet in [&b"one"[..], &b""[..], &b"two"[..]] {
            let old = Arc::new(Old(AtomicBool::new(false)));
            let calls = calls.try_clone()?;
            let (armed, waiting) = ruio::sync::oneshot::channel();
            let rx = socket.clone();
            let old_waker = Waker::from(old.clone());
            let reader = tokio::spawn(async move {
                let mut buf = [0; 16];
                let mut recv = || rx.try_io(Interest::READABLE, |_| calls.recv_from(&mut buf));
                assert_eq!(recv().unwrap_err().kind(), io::ErrorKind::WouldBlock);
                assert!(
                    rx.poll_recv_ready(&mut Context::from_waker(&old_waker))
                        .is_pending()
                );
                assert!(poll_fn(|cx| Poll::Ready(rx.poll_recv_ready(cx).is_pending())).await);
                armed.send(()).unwrap();
                let (len, peer) = poll_fn(|cx| {
                    loop {
                        ready!(rx.poll_recv_ready(cx))?;
                        match recv() {
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                            result => return Poll::Ready(result),
                        }
                    }
                })
                .await?;
                io::Result::Ok((buf[..len].to_vec(), peer))
            });
            waiting.await.unwrap();
            sender.writable().await?;
            assert_eq!(
                sender.try_io(Interest::WRITABLE, |s| s.send_to(packet, addr))?,
                packet.len()
            );
            let (data, peer) = reader.await.unwrap()?;
            assert_eq!(data, packet);
            assert_eq!(peer, sender.local_addr()?);
            assert!(!old.0.load(Ordering::Relaxed));
        }
        Ok(())
    });
}

/// Until the current-thread reactor takes a turn, all three senders can
/// register against the same writable edge. Cancel one before that turn.
#[test]
fn udp_senders_have_independent_foreign_wakes() {
    use ruio::sync::oneshot;
    use std::sync::Mutex;
    use std::task::Wake;

    struct Signal(Mutex<Option<oneshot::Sender<()>>>);
    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            if let Some(sender) = self.0.lock().unwrap().take() {
                let _ = sender.send(());
            }
        }
    }
    on_current_thread(async {
        let socket = UdpSocket::from_std(StdUdp::bind("127.0.0.1:0")?)?;
        let mut senders = Vec::new();
        for _ in 0..3 {
            let (send, recv) = oneshot::channel();
            let waker = Waker::from(Arc::new(Signal(Mutex::new(Some(send)))));
            let mut future = Box::pin(socket.writable());
            assert!(
                future
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            senders.push((future, recv));
        }
        let (cancel, notified) = senders.pop().unwrap();
        drop(cancel);
        assert!(
            notified.await.is_err(),
            "cancelled sender's waker is still retained"
        );
        for (future, notified) in senders {
            notified.await.expect("live sender not woken");
            future.await?;
        }
        Ok(())
    });
}

/// Sends `data` over a new connection to `addr` and reads the echo back,
/// through tokio's traits, writing and reading at once.
async fn exchange(addr: std::net::SocketAddr, data: Arc<Vec<u8>>) -> io::Result<()> {
    let stream = PortableCompat::new(TcpStream::connect(addr).await?);
    let (mut reader, mut writer) = tokio::io::split(stream);
    let sent = Arc::clone(&data);
    let sending = tokio::spawn(async move {
        writer.write_all(&sent).await?;
        writer.shutdown().await
    });
    let mut back = Vec::with_capacity(data.len());
    reader.read_to_end(&mut back).await?;
    sending.await.unwrap()?;
    assert!(back == *data);
    Ok(())
}

/// A listener accepts on tokio's reactor, and echoes a connection that sends
/// more than the socket takes at once; both ends on one thread.
#[test]
fn a_portable_echo_waits_on_a_current_thread_runtime() {
    on_current_thread(async {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await?;
            echo(stream).await
        });
        exchange(addr, Arc::new(pattern(4 << 20))).await?;
        server.await.unwrap()
    });
}

/// Tasks on four workers accept from one listener at once, and echo the
/// connections of as many clients again, all of whose waits go to tokio's
/// reactor, which keeps one waker each way.
#[test]
fn many_tasks_wait_on_one_listener_across_workers() {
    on_workers(async {
        let listener = Arc::new(TcpListener::bind("127.0.0.1:0")?);
        let addr = listener.local_addr()?;
        let servers: Vec<_> = (0..4)
            .map(|_| {
                let listener = Arc::clone(&listener);
                tokio::spawn(async move {
                    for _ in 0..4 {
                        let (stream, _) = listener.accept().await?;
                        tokio::spawn(echo(stream));
                    }
                    io::Result::Ok(())
                })
            })
            .collect();
        let data = Arc::new(pattern(256 << 10));
        let clients: Vec<_> = (0..16)
            .map(|_| tokio::spawn(exchange(addr, Arc::clone(&data))))
            .collect();
        for client in clients {
            client.await.unwrap()?;
        }
        for server in servers {
            server.await.unwrap()?;
        }
        Ok(())
    });
}

/// Two separately bound shares can wait concurrently on Tokio. Only
/// connection readiness, not a timer on either accept, wakes its task.
#[cfg(ruio_iocp)]
#[test]
fn portable_reuseport_accepts_wake_on_tokios_reactor() {
    on_workers(async {
        let first = TcpListener::bind_reuseport("127.0.0.1:0")?;
        let addr = first.local_addr()?;
        let second = TcpListener::bind_reuseport(addr)?;
        let mut servers = Vec::new();
        for listener in [first, second] {
            let (armed, waiting) = ruio::sync::oneshot::channel();
            servers.push(tokio::spawn(async move {
                let mut accept = pin!(listener.accept());
                std::future::poll_fn(|cx| {
                    assert!(accept.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                armed.send(()).unwrap();
                Ok::<_, io::Error>(accept.await?.1)
            }));
            waiting.await.unwrap();
        }
        let clients = [
            std::net::TcpStream::connect(addr)?,
            std::net::TcpStream::connect(addr)?,
        ];
        let mut expected = [clients[0].local_addr()?, clients[1].local_addr()?];
        expected.sort();
        let mut peers = Vec::new();
        for server in servers {
            peers.push(server.await.unwrap()?);
        }
        peers.sort();
        assert_eq!(peers, expected);
        Ok(())
    });
}

/// A child's pipes wait on tokio's reactor: what is written to `cat` comes
/// back, through tokio's traits.
#[cfg(unix)]
#[test]
fn a_childs_pipes_wait_on_tokios_reactor() {
    on_current_thread(async {
        let mut child = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let mut stdin = PortableCompat::new(child.stdin.take().unwrap());
        let mut stdout = PortableCompat::new(child.stdout.take().unwrap());
        let data = pattern(1 << 20);
        let sent = data.clone();
        let writing = tokio::spawn(async move {
            stdin.write_all(&sent).await?;
            stdin.shutdown().await
        });
        let mut back = Vec::new();
        stdout.read_to_end(&mut back).await?;
        writing.await.unwrap()?;
        assert!(back == data);
        Ok(())
    });
}

/// Installing only the socket reactor does not route handle waits. With
/// no foreign handle port, a pending child-pipe read is unsupported.
#[cfg(ruio_iocp)]
#[test]
fn a_childs_pipe_does_not_wait_on_tokios_reactor() {
    on_current_thread(async {
        // Silent for a second or so, and then done.
        let mut child = Command::new("cmd")
            .args(["/d", "/c"])
            .raw_arg("ping -n 2 127.0.0.1 >nul")
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdout = PortableCompat::new(child.stdout.take().unwrap());
        let err = stdout.read(&mut [0; 16]).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
        Ok(())
    });
}

/// With only a socket reactor, flushing an idle pipe succeeds, but an
/// accepted write that still needs a handle wait must not report success.
#[cfg(ruio_iocp)]
#[test]
fn adapter_flush_and_close_do_not_hide_a_pending_stdin_write() {
    on_current_thread(async {
        // Holds stdin open without reading. Kill the process directly
        // (no shell or grandchildren), also on an assertion failure.
        let mut child = Command::new("ping")
            .args(["-t", "127.0.0.1"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdin = PortableCompat::new(child.stdin.take().unwrap());
        stdin.flush().await?;
        let data = vec![7; 64 << 10];
        let mut sent = 0;
        loop {
            match stdin.get_ref().try_write(&data) {
                Ok(n) => {
                    assert!(n > 0);
                    sent += n;
                    assert!(sent < 4 << 20, "no pipe backpressure");
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                Err(err) => return Err(err),
            }
        }
        assert!(sent > 0);
        for result in [stdin.flush().await, stdin.shutdown().await] {
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Unsupported);
        }
        child.start_kill()?;
        // Collect status without a handle port.
        while child.try_wait()?.is_none() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    });
}

/// A stream handed out after waiting on tokio's reactor has left it: tokio
/// registers it again as its own, which it could not were it still there.
#[cfg(unix)]
#[test]
fn a_stream_handed_out_has_left_the_reactor() {
    use futures_util::FutureExt;

    on_current_thread(async {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move { listener.accept().await });
        let stream = TcpStream::connect(addr).await?;
        let (peer, _) = server.await.unwrap()?;
        {
            let mut read = pin!(stream.read(Vec::with_capacity(1)));
            assert!(read.as_mut().now_or_never().is_none());
            peer.try_write(b"x")?;
            assert_eq!(read.await.0?, 1);
        }
        // Register the same descriptor with Tokio, then actually wait on
        // the new registration: no old filter may revoke the new one.
        let stream = stream.into_std();
        stream.set_nonblocking(true)?;
        let mut stream = tokio::net::TcpStream::from_std(stream)?;
        let mut byte = [0];
        let mut read = pin!(stream.read_exact(&mut byte));
        assert!(read.as_mut().now_or_never().is_none());
        peer.try_write(b"y")?;
        read.await?;
        assert_eq!(byte, *b"y");
        Ok(())
    });
}

/// Leave the native runtime idle after a borrowed-buffer read has armed
/// its filter. Only the Tokio reactor can wake the new polling task.
#[cfg(ruio_kqueue)]
#[test]
fn a_tokio_worker_resumes_a_read_from_an_idle_kqueue() -> io::Result<()> {
    use std::future::poll_fn;
    use std::io::Write as _;
    use std::os::unix::net::UnixStream as StdUnixStream;

    use futures_util::FutureExt;
    use ruio::net::portable::UnixStream;

    let native = ruio::Runtime::new()?;
    let (mut peer, fd) = StdUnixStream::pair()?;
    let mut socket = PortableCompat::new(UnixStream::from_std(fd)?);
    native.block_on(async {
        assert!(socket.read(&mut [0]).now_or_never().is_none());
    });

    on_workers(async move {
        let mut byte = [0];
        let mut read = pin!(socket.read_exact(&mut byte));
        let mut armed = false;
        poll_fn(|cx| {
            let result = read.as_mut().poll(cx);
            if !armed {
                assert!(result.is_pending());
                armed = true;
                peer.write_all(b"x")?;
            }
            result
        })
        .await?;
        assert_eq!(byte, *b"x");
        Ok(())
    });
    Ok(())
}

/// A stream that waited on tokio's reactor, which polled a duplicate of its
/// handle, and was then handed out still has its connection: the duplicate
/// closed as the stream left the reactor, and the socket stays open, both
/// ways, as the standard library's.
#[cfg(ruio_iocp)]
#[test]
fn a_stream_handed_out_keeps_its_connection() {
    use std::io::{Read as _, Write as _};

    on_current_thread(async {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move { listener.accept().await });
        let stream = TcpStream::connect(addr).await?;
        let (peer, _) = server.await.unwrap()?;
        let read = tokio::spawn(async move {
            let (read, _) = stream.read(Vec::with_capacity(1)).await;
            read.map(|_| stream)
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        peer.try_write(b"x")?;
        let stream = read.await.unwrap()?;
        let mut stream = stream.into_std();
        stream.set_nonblocking(false)?;
        stream.write_all(b"still here")?;
        let mut peer = peer.into_std();
        peer.set_nonblocking(false)?;
        let mut back = [0; 10];
        peer.read_exact(&mut back)?;
        assert_eq!(&back, b"still here");
        peer.write_all(b"and here")?;
        drop(peer);
        let mut rest = Vec::new();
        stream.read_to_end(&mut rest)?;
        assert_eq!(rest, b"and here");
        Ok(())
    });
}

/// With no current runtime or fallback, even an installed TokioReactor
/// takes no wait from this thread.
#[cfg(unix)]
#[test]
fn a_thread_of_no_runtime_does_not_wait_on_tokio() {
    set();
    let (peer, ours) = std::os::unix::net::UnixStream::pair().unwrap();
    let stream = ruio::net::portable::UnixStream::from_std(ours).unwrap();
    let poll = || {
        pin!(stream.read(Vec::with_capacity(1)))
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    };
    let unsupported = || {
        let Poll::Ready((read, _)) = poll() else {
            panic!("a wait with nowhere to go fails at once");
        };
        assert_eq!(read.unwrap_err().kind(), io::ErrorKind::Unsupported);
    };
    unsupported();

    // The socket now has a live registration. Leaving the Tokio runtime
    // must not leave this thread waiting for its reactor to turn.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();
    runtime.block_on(async {
        assert!(poll().is_pending());
    });
    unsupported();
    drop(peer);
}

/// A thread of no runtime has no port to wait on, and the reactor takes no
/// wait from it: a read that finds nothing fails as unsupported, at once.
#[cfg(ruio_iocp)]
#[test]
fn a_thread_of_no_runtime_does_not_wait_on_tokio() {
    set();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (ours, _) = listener.accept().unwrap();
    let stream = TcpStream::from_std(ours).unwrap();
    let mut read = pin!(stream.read(Vec::with_capacity(1)));
    let mut cx = Context::from_waker(Waker::noop());
    let Poll::Ready((read, _)) = read.as_mut().poll(&mut cx) else {
        panic!("a wait with nowhere to go fails at once");
    };
    assert_eq!(read.unwrap_err().kind(), io::ErrorKind::Unsupported);
    drop(peer);
}
