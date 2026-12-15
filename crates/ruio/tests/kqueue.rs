//! Local stream sockets and descriptor readiness on the readiness engines.
#![cfg(any(ruio_epoll, ruio_kqueue))]

mod support;

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::os::fd::{AsRawFd, BorrowedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures_util::FutureExt;
use ruio::io::unix::AsyncFd;
use ruio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use socket2::{Domain, SockAddr, SockRef, Socket, Type};
use support::within;

fn loopback() -> SocketAddr {
    ([127, 0, 0, 1], 0).into()
}

/// The address of the socket that `listener`'s descriptor is of.
fn bound(listener: &impl AsRawFd) -> io::Result<SockAddr> {
    // SAFETY: the listener keeps its descriptor open while it is borrowed.
    let fd = unsafe { BorrowedFd::borrow_raw(listener.as_raw_fd()) };
    SockRef::from(&fd).local_addr()
}

#[ruio::test]
async fn tcp_roundtrip_after_cancelled_accept_and_read() -> io::Result<()> {
    within(async {
        let listener = TcpListener::bind(loopback())?;
        let short = Duration::from_millis(10);
        assert!(ruio::time::timeout(short, listener.accept()).await.is_err());
        let err = listener.accept().timeout(short).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        let client = ruio::spawn(TcpStream::connect(listener.local_addr()?));
        let (server, peer) = listener.accept().await?;
        assert_eq!(peer.ip(), loopback().ip());
        let client = client.await.unwrap()?;
        let read = server.read(Vec::with_capacity(64));
        assert!(ruio::time::timeout(short, read).await.is_err());
        let (result, buf) = server.read(vec![7; 16]).timeout(short).await;
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(buf, [7; 16]);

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

/// A listener gives the descriptor of its socket, as io_uring's do, for the
/// options ruio has no call of its own for.
#[ruio::test]
async fn a_listener_gives_its_sockets_descriptor() -> io::Result<()> {
    let listener = TcpListener::bind(loopback())?;
    assert_eq!(bound(&listener)?.as_socket(), Some(listener.local_addr()?));
    Ok(())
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
async fn unix_listener_accepts_after_cancellation() -> io::Result<()> {
    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    // Darwin temp directories can be longer than a Unix socket pathname.
    let dir = Path::new("/tmp").join(format!("ruio-uds-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let scratch = Scratch(dir);
    let path = scratch
        .0
        .join(std::ffi::OsStr::from_bytes(b"listener-\xff"));
    let listener = UnixListener::bind(&path)?;
    assert_eq!(listener.local_addr()?.as_pathname(), Some(path.as_path()));
    assert_eq!(bound(&listener)?.as_pathname(), Some(path.as_path()));
    assert!(UnixListener::bind(&path).is_err());
    let mut incoming = listener.incoming();
    assert!(incoming.next().now_or_never().is_none());
    // A cancelled stream item must release the listener's read wait.
    let mut accept = std::pin::pin!(listener.accept());
    assert!(accept.as_mut().now_or_never().is_none());

    // An embedded NUL must not silently connect to the existing pathname.
    let mut invalid = path.clone().into_os_string();
    invalid.push("\0tail");
    let err = within(UnixStream::connect(invalid)).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    let client = within(UnixStream::connect(&path)).await?;
    let (server, peer) = within(accept).await?;
    assert!(peer.is_unnamed());

    let second = within(UnixStream::connect(&path)).await?;
    let accepted = within(incoming.next())
        .await
        .expect("incoming never ends")?;
    assert_eq!(within(second.write("?")).await.0?, 1);
    let (n, buf) = within(accepted.read(Vec::with_capacity(1))).await;
    assert_eq!(n?, 1);
    assert_eq!(buf, b"?");

    assert_eq!(within(client.write("!")).await.0?, 1);
    let (n, buf) = within(server.read(Vec::with_capacity(1))).await;
    assert_eq!(n?, 1);
    assert_eq!(buf, b"!");
    Ok(())
}

#[ruio::test]
async fn unix_pair_drains_before_eof_and_still_accepts_a_reply() -> io::Result<()> {
    within(async {
        let (writer, reader) = UnixStream::pair()?;
        assert!(reader.read(Vec::with_capacity(1)).now_or_never().is_none());
        writer.write_all("before EOF").await.0?;
        writer.shutdown(Shutdown::Write).await?;
        let (result, buf) = writer.write("too late").await;
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(buf, "too late");

        let mut received = Vec::new();
        loop {
            let (n, buf) = reader.read(Vec::with_capacity(3)).await;
            if n? == 0 {
                break;
            }
            received.extend(buf);
        }
        assert_eq!(received, b"before EOF");
        assert_eq!(reader.write("?").await.0?, 1);
        let (n, ack) = writer.read(Vec::with_capacity(1)).await;
        assert_eq!(n?, 1);
        assert_eq!(ack, b"?");
        Ok(())
    })
    .await
}

#[ruio::test]
async fn descriptor_wait_is_cancellable_and_reusable() -> io::Result<()> {
    within(async {
        let (reader, mut peer) = StdUnixStream::pair()?;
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
