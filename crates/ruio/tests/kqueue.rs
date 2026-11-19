//! Public TCP and descriptor readiness on the macOS engine.
#![cfg(ruio_kqueue)]

mod support;

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::os::unix::net::UnixStream;
use std::time::Duration;

use futures_util::FutureExt;
use ruio::io::unix::AsyncFd;
use ruio::net::{TcpListener, TcpStream};
use socket2::{Domain, Socket, Type};
use support::within;

fn loopback() -> SocketAddr {
    ([127, 0, 0, 1], 0).into()
}

#[ruio::test]
async fn tcp_roundtrip_after_cancelled_accept_and_read() -> io::Result<()> {
    within(async {
        let listener = TcpListener::bind(loopback())?;
        let short = Duration::from_millis(10);
        assert!(ruio::time::timeout(short, listener.accept()).await.is_err());
        let client = ruio::spawn(TcpStream::connect(listener.local_addr()?));
        let (server, peer) = listener.accept().await?;
        assert_eq!(peer.ip(), loopback().ip());
        let client = client.await.unwrap()?;
        let read = server.read(Vec::with_capacity(64));
        assert!(ruio::time::timeout(short, read).await.is_err());

        let data: Vec<u8> = (0..4 << 20).map(|i| (i % 251) as u8).collect();
        let sending = ruio::spawn(async move {
            let (sent, data) = client.write_all(data).await;
            sent?;
            client.shutdown(Shutdown::Write).await?;
            let (sent, original) = client.write("closed").await;
            assert_eq!(sent.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
            assert_eq!(original, "closed");
            let (read, ack) = client.read(Vec::with_capacity(1)).await;
            assert_eq!(read?, 1);
            assert_eq!(ack, b"!");
            io::Result::Ok(data)
        });
        let mut received = Vec::new();
        loop {
            let (read, chunk) = server.read(Vec::with_capacity(8192)).await;
            let n = read?;
            assert_eq!(chunk.len(), n);
            if n == 0 {
                break;
            }
            received.extend(chunk);
        }
        assert_eq!(server.write("!").await.0?, 1);
        assert!(sending.await.unwrap()? == received);
        Ok(())
    })
    .await
}

#[ruio::test]
async fn connect_reports_refusal() -> io::Result<()> {
    // Reserve a port without listening: it cannot be claimed by another test.
    let reserved = Socket::new(Domain::IPV4, Type::STREAM, None)?;
    reserved.bind(&loopback().into())?;
    let addr = reserved.local_addr()?.as_socket().unwrap();
    let err = within(TcpStream::connect(addr)).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::ConnectionRefused);
    Ok(())
}

#[ruio::test]
async fn descriptor_wait_is_cancellable_and_reusable() -> io::Result<()> {
    within(async {
        let (reader, mut peer) = UnixStream::pair()?;
        let err = AsyncFd::new(reader.try_clone()?).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        reader.set_nonblocking(true)?;
        peer.set_nonblocking(true)?;
        let fd = AsyncFd::new(reader)?;
        let mut pending = Box::pin(fd.readable());
        assert!(pending.as_mut().now_or_never().is_none());
        let err = fd.readable().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        fd.writable().await?;
        drop(pending);
        peer.write_all(b"x")?;
        fd.readable().await?;
        let mut byte = [0];
        fd.get_ref().read_exact(&mut byte)?;
        assert_eq!(&byte, b"x");
        drop(peer);
        fd.readable().await?;
        assert_eq!(fd.into_inner().read(&mut byte)?, 0);
        Ok(())
    })
    .await
}
