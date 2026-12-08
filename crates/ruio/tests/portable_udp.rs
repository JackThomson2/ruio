//! Readiness for caller-supplied UDP operations, without posting a receive.
#![cfg(any(ruio_uring, ruio_iocp, ruio_kqueue))]

mod support;

use std::future::{Future, poll_fn};
use std::io;
use std::net::UdpSocket as StdUdp;
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};

use ruio::io::portable::Interest;
use ruio::net::portable::UdpSocket;
use support::{PATIENCE, within};

#[cfg(unix)]
fn identity(s: &impl std::os::fd::AsFd) -> std::os::fd::RawFd {
    use std::os::fd::AsRawFd as _;
    s.as_fd().as_raw_fd()
}

#[cfg(windows)]
fn identity(s: &impl std::os::windows::io::AsSocket) -> std::os::windows::io::RawSocket {
    use std::os::windows::io::AsRawSocket as _;
    s.as_socket().as_raw_socket()
}

#[test]
fn caller_io_uses_the_original_socket_even_without_a_runtime() -> io::Result<()> {
    let peer = StdUdp::bind("127.0.0.1:0")?;
    peer.set_read_timeout(Some(PATIENCE))?;
    let original = StdUdp::bind("127.0.0.1:0")?;
    let addr = original.local_addr()?;
    original.connect(peer.local_addr()?)?;
    original.set_broadcast(true)?;
    let raw = identity(&original);
    let socket = UdpSocket::from_std(original)?;
    assert_eq!(identity(&socket), raw);
    assert_eq!(socket.local_addr()?, addr);

    let n = socket.try_io(Interest::WRITABLE, |s| {
        assert_eq!(identity(s), raw);
        assert!(s.broadcast()?);
        s.send(b"packet")
    })?;
    assert_eq!(n, 6);
    let mut buf = [0; 16];
    assert_eq!(peer.recv_from(&mut buf)?, (6, addr));
    assert_eq!(&buf[..6], b"packet");
    assert_eq!(
        socket
            .try_io(Interest::READABLE, |s| s.recv(&mut buf))
            .unwrap_err()
            .kind(),
        io::ErrorKind::WouldBlock
    );

    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        matches!(socket.poll_recv_ready(&mut cx), Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::Unsupported)
    );
    let error = socket.try_io::<()>(Interest::READABLE | Interest::WRITABLE, |_| {
        panic!("ambiguous direction")
    });
    assert_eq!(error.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    Ok(())
}

#[ruio::test]
async fn would_block_rearms_without_consuming_or_merging_datagrams() -> io::Result<()> {
    let original = StdUdp::bind("127.0.0.1:0")?;
    let calls = original.try_clone()?;
    let socket = Arc::new(UdpSocket::from_std(original)?);
    let sender = StdUdp::bind("127.0.0.1:0")?;
    let to = socket.local_addr()?;
    let from = sender.local_addr()?;
    // A sender may store one owned, movable wait per task.
    let owner = socket.clone();
    let room: std::pin::Pin<Box<dyn Future<Output = io::Result<()>> + Send + Sync>> =
        Box::pin(async move { owner.writable().await });
    within(room).await?;

    for data in [&b"first"[..], &b""[..], &b"again"[..]] {
        let (armed, waiting) = ruio::sync::oneshot::channel();
        let socket = socket.clone();
        let calls = calls.try_clone()?;
        let reader = ruio::spawn(async move {
            let mut buf = [0; 16];
            // The calls may be made through a separate handle to the same
            // socket, as when another library owns the datagram operations.
            let receive =
                |buf: &mut [u8]| socket.try_io(Interest::READABLE, |_| calls.recv_from(buf));
            assert_eq!(
                receive(&mut buf).unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
            assert!(poll_fn(|cx| Poll::Ready(socket.poll_recv_ready(cx).is_pending())).await);
            armed.send(()).unwrap();
            let (n, peer) = poll_fn(|cx| {
                loop {
                    ready!(socket.poll_recv_ready(cx))?;
                    match receive(&mut buf) {
                        Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                        result => return Poll::Ready(result),
                    }
                }
            })
            .await?;
            io::Result::Ok((buf[..n].to_vec(), peer))
        });
        within(waiting).await.unwrap();
        assert_eq!(sender.send_to(data, to)?, data.len());
        // Bound the join, not the receive: only socket readiness wakes it.
        let (got, peer) = within(reader).await.unwrap()?;
        assert_eq!(got, data);
        assert_eq!(peer, from);
    }
    Ok(())
}
