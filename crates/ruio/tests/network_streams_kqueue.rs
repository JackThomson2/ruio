//! Incoming connections and pooled socket receives on the readiness engines.
#![cfg(any(ruio_epoll, ruio_kqueue))]

mod support;

use std::io;
use std::net::Shutdown;
use std::pin::pin;
use std::task::{Context, Waker};

use futures_util::FutureExt;
use ruio::buf::BufPool;
use ruio::net::{TcpListener, TcpStream, UnixDatagram, UnixStream};
use ruio_buf::pool::Claim;
use support::within;

#[ruio::test]
async fn incoming_accepts_again_after_a_wait_conflict() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut incoming = listener.incoming();
    {
        let mut accept = pin!(listener.accept());
        assert!(accept.as_mut().now_or_never().is_none());
        let err = within(incoming.next())
            .await
            .expect("incoming never ends")
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    }

    let client = ruio::spawn(TcpStream::connect(listener.local_addr()?));
    let server = within(incoming.next())
        .await
        .expect("incoming never ends")?;
    let client = within(client).await.unwrap()?;
    within(client.write_all("ok")).await.0?;
    client.shutdown(Shutdown::Write).await?;
    let pool = BufPool::new(1, 8)?;
    let mut data = server.recv_stream(&pool);
    let mut received = Vec::new();
    while let Some(chunk) = within(data.next()).await {
        received.extend_from_slice(&chunk?.to_vec());
    }
    assert_eq!(received, b"ok");
    assert!(data.is_ended());
    Ok(())
}

#[ruio::test]
async fn idle_and_cancelled_readers_do_not_starve_ready_readers() -> io::Result<()> {
    let (_idle_peer, idle_socket) = UnixStream::pair()?;
    let (writer, reader) = UnixStream::pair()?;
    let pool = BufPool::new(1, 3)?;
    let held = Claim::new(&pool).take().unwrap();
    let mut idle = idle_socket.recv_stream(&pool);
    let mut abandoned = reader.recv_stream(&pool);
    let mut received = reader.recv_stream(&pool);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(idle.poll_next(&mut cx).is_pending());
    within(writer.write_all("abcdef")).await.0?;
    writer.shutdown(Shutdown::Write).await?;
    {
        let mut first = pin!(abandoned.next());
        assert!(first.as_mut().now_or_never().is_none());
        assert!(received.poll_next(&mut cx).is_pending());
        assert!(received.next_ready().is_none());
        drop(held);
        // The first waiter was handed the buffer, but its future is
        // cancelled without touching the queued bytes.
        assert_eq!(pool.available(), 0);
        assert!(received.next_ready().is_none());
    }
    assert_eq!(pool.available(), 0);
    let first = received.next_ready().expect("handed to the next reader")?;
    assert_eq!(first.to_vec(), b"abc");
    assert!(received.next_ready().is_none());
    drop(first);
    let last = within(received.next()).await.expect("bytes before EOF")?;
    assert_eq!(last.to_vec(), b"def");
    drop(last);
    assert!(within(received.next()).await.is_none());
    assert!(received.is_ended());
    assert_eq!(pool.available(), 1);
    Ok(())
}

#[cfg(ruio_kqueue)]
#[ruio::test]
async fn a_nonblocking_probe_leaves_the_readiness_waker_in_place() -> io::Result<()> {
    use ruio::net::UdpSocket;
    use std::future::poll_fn;
    use std::net::UdpSocket as StdUdpSocket;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Poll, Wake};

    struct Notified {
        fired: AtomicBool,
        task: Waker,
    }

    impl Wake for Notified {
        fn wake(self: Arc<Self>) {
            self.fired.store(true, Ordering::Relaxed);
            self.task.wake_by_ref();
        }
    }

    let socket = UdpSocket::bind("127.0.0.1:0")?;
    let addr = socket.local_addr()?;
    let peer = StdUdpSocket::bind("127.0.0.1:0")?;
    let pool = BufPool::new(1, 8)?;
    let mut packets = socket.recv_stream(&pool);
    let mut competing = socket.recv_stream(&pool);
    let mut notified: Option<Arc<Notified>> = None;
    let packet = within(poll_fn(|cx| {
        if let Some(notified) = &notified {
            // The timeout or another runtime wake cannot mask a lost
            // readiness wake by causing us to poll the stream again.
            if notified.fired.load(Ordering::Relaxed) {
                return packets.poll_next(cx);
            }
            return Poll::Pending;
        }
        let signal = Arc::new(Notified {
            fired: AtomicBool::new(false),
            task: cx.waker().clone(),
        });
        let waker = Waker::from(Arc::clone(&signal));
        let mut receive = Context::from_waker(&waker);
        assert!(packets.poll_next(&mut receive).is_pending());
        assert!(packets.next_ready().is_none());
        let Poll::Ready(Some(Err(err))) = competing.poll_next(cx) else {
            panic!("the second reader should report the wait conflict");
        };
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert!(competing.is_ended());
        assert!(matches!(competing.poll_next(cx), Poll::Ready(None)));
        assert_eq!(pool.available(), 1);
        // Even an empty datagram must wake the original reader.
        peer.send_to(b"", addr).unwrap();
        notified = Some(signal);
        Poll::Pending
    }))
    .await
    .expect("one empty datagram")?;
    assert!(packet.is_empty());
    assert!(!packets.is_ended());
    Ok(())
}

#[ruio::test]
async fn unix_datagram_stream_keeps_empty_messages_and_packet_boundaries() -> io::Result<()> {
    let (sender, receiver) = UnixDatagram::pair()?;
    let pool = BufPool::new(1, 3)?;
    let mut packets = receiver.recv_stream(&pool);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(packets.poll_next(&mut cx).is_pending());
    within(sender.send("now")).await.0?;
    let held = packets.next_ready().expect("arrived during a wait")?;
    assert_eq!(held.to_vec(), b"now");

    within(sender.send("")).await.0?;
    within(sender.send("long")).await.0?;
    assert!(packets.poll_next(&mut cx).is_pending());
    drop(held);
    let empty = packets.next_ready().expect("one empty datagram")?;
    assert!(empty.is_empty());
    assert!(!packets.is_ended());
    assert!(packets.next_ready().is_none());
    drop(empty);
    let short = packets.next_ready().expect("one truncated datagram")?;
    assert_eq!(short.to_vec(), b"lon");
    Ok(())
}

#[cfg(ruio_epoll)]
#[ruio::test]
async fn full_stream_reads_grow_bundles_without_reserving_idle_leases() -> io::Result<()> {
    let (writer, reader) = UnixStream::pair()?;
    let pool = BufPool::new(16, 64)?;
    let mut stream = reader.recv_stream(&pool);
    let data: Vec<_> = (0..300).map(|i| i as u8).collect();
    writer.write_all(data.clone()).await.0?;
    writer.shutdown(Shutdown::Write).await?;

    let mut received = Vec::new();
    let mut bundled = false;
    while let Some(item) = within(stream.next()).await {
        let bundle = item?;
        bundled |= bundle.buffers() > 1;
        received.extend(bundle.to_vec());
    }
    assert!(bundled);
    assert_eq!(received, data);
    assert_eq!(pool.available(), 16);
    Ok(())
}

#[cfg(ruio_kqueue)]
#[ruio::test]
async fn stream_recv_bundles_burst_bytes_into_one_readv_bundle() -> io::Result<()> {
    let (writer, reader) = UnixStream::pair()?;
    let pool = BufPool::new(16, 64)?;
    let mut stream = reader.recv_stream(&pool);
    let mut cx = Context::from_waker(Waker::noop());
    // Install the edge-triggered read filter so kqueue reports queued bytes.
    assert!(stream.poll_next(&mut cx).is_pending());

    let sent: Vec<u8> = (0..300usize).map(|i| (i % 251) as u8).collect();
    within(writer.write_all(sent.clone())).await.0?;
    writer.shutdown(Shutdown::Write).await?;

    let first = within(stream.next()).await.expect("burst bundle")?;
    // 300 bytes across 64-byte buffers = 5 buffers in one readv bundle.
    assert_eq!(first.to_vec(), sent);
    assert_eq!(first.buffers(), 5);
    assert_eq!(pool.available(), 16 - 5);
    drop(first);
    assert_eq!(pool.available(), 16);
    assert!(within(stream.next()).await.is_none());
    assert!(stream.is_ended());
    Ok(())
}
