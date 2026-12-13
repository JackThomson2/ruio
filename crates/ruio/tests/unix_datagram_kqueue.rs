//! Local datagrams on the readiness engines.
#![cfg(any(ruio_epoll, ruio_kqueue))]

mod support;

use std::ffi::OsStr;
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixDatagram as StdUnixDatagram;
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures_util::FutureExt;
use ruio::net::UnixDatagram;
use socket2::{Domain, SockAddr, Socket, Type};
use support::within;

#[ruio::test]
async fn a_pair_preserves_empty_packets_and_can_receive_after_cancellation() -> io::Result<()> {
    within(async {
        let (a, b) = UnixDatagram::pair()?;
        assert!(a.local_addr()?.is_unnamed());
        assert!(b.peer_addr()?.is_unnamed());

        // Even with zero receive capacity, an empty queue must wait.
        assert!(b.recv(Vec::new()).now_or_never().is_none());
        let mut empty = Box::pin(b.recv(Vec::with_capacity(8)));
        assert!(empty.as_mut().now_or_never().is_none());
        assert_eq!(a.send("").await.0?, 0);
        let (n, buf) = empty.await;
        assert_eq!(n?, 0);
        assert!(buf.is_empty());

        let mut cancelled = Box::pin(b.recv(buf));
        assert!(cancelled.as_mut().now_or_never().is_none());
        assert_eq!(a.send("discard").await.0?, 7);
        drop(cancelled);
        assert_eq!(a.send("last").await.0?, 4);

        // A cancelled receive did not take "discard", and the zero-capacity
        // receive consumes exactly that packet, leaving "last" in the queue.
        assert_eq!(b.recv(Vec::new()).await.0?, 0);
        let (n, buf) = b.recv(Vec::with_capacity(8)).await;
        assert_eq!(n?, 4);
        assert_eq!(buf, b"last");
        assert_eq!(b.send("!").await.0?, 1);
        let (n, buf) = a.recv(Vec::with_capacity(1)).await;
        assert_eq!(n?, 1);
        assert_eq!(buf, b"!");
        Ok(())
    })
    .await
}

#[ruio::test]
async fn pathname_and_unnamed_senders_report_their_addresses() -> io::Result<()> {
    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    // Darwin temp directories can be longer than a Unix socket pathname.
    let dir = Path::new("/tmp").join(format!("ruio-dgram-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let scratch = Scratch(dir);
    let to = scratch.0.join("receiver");
    let from = scratch.0.join(OsStr::from_bytes(b"sender-\xff"));
    let receiver = UnixDatagram::bind(&to)?;
    assert_eq!(receiver.local_addr()?.as_pathname(), Some(to.as_path()));

    within(async {
        let sender = Socket::new(Domain::UNIX, Type::DGRAM, None)?;
        sender.set_nonblocking(true)?;
        let mut addr = SockAddr::unix(&from)?;
        // SAFETY: shorten the initialized address by a byte, omitting the
        // trailing NUL as a native caller using SUN_LEN would do.
        unsafe { addr.set_length(addr.len() - 1) };
        sender.bind(&addr)?;
        let sender = StdUnixDatagram::from(OwnedFd::from(sender));
        assert_eq!(sender.send_to(b"hello", &to)?, 5);
        let (received, buf) = receiver.recv_from(Vec::with_capacity(8)).await;
        let (n, reply_to) = received?;
        assert_eq!(n, 5);
        assert_eq!(buf, b"hello");
        assert_eq!(reply_to.as_pathname(), Some(from.as_path()));
        assert_eq!(receiver.send_to_addr("reply", &reply_to).await.0?, 5);
        let mut reply = [0; 5];
        assert_eq!(sender.recv(&mut reply)?, reply.len());
        assert_eq!(&reply, b"reply");

        let unbound = UnixDatagram::unbound()?;
        assert_eq!(
            unbound.peer_addr().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
        let mut invalid = to.clone().into_os_string();
        invalid.push("\0tail");
        assert_eq!(
            UnixDatagram::bind(&invalid).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            unbound.connect(&invalid).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let ptr = buf.as_ptr();
        let (sent, buf) = unbound.send_to(buf, &invalid).await;
        assert_eq!(sent.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(buf.as_ptr(), ptr);
        assert_eq!(buf, b"hello");
        assert_eq!(unbound.send_to("anonymous", &to).await.0?, 9);
        let (received, buf) = receiver.recv_from(Vec::with_capacity(16)).await;
        let (n, addr) = received?;
        assert_eq!(n, 9);
        assert_eq!(buf, b"anonymous");
        assert!(addr.is_unnamed());
        let (sent, buf) = receiver.send_to_addr(buf, &addr).await;
        assert_eq!(sent.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(buf, b"anonymous");

        unbound.connect(&to)?;
        assert_eq!(unbound.peer_addr()?.as_pathname(), Some(to.as_path()));
        assert_eq!(unbound.send("connected").await.0?, 9);
        let (received, buf) = receiver.recv_from(Vec::with_capacity(16)).await;
        assert_eq!(received?.0, 9);
        assert_eq!(buf, b"connected");
        Ok(())
    })
    .await
}

#[ruio::test]
async fn a_timeout_returns_the_receive_buffer_and_cancels_the_wait() -> io::Result<()> {
    within(async {
        let (a, b) = UnixDatagram::pair()?;
        let buf = b"unchanged".to_vec();
        let ptr = buf.as_ptr();
        let (received, buf) = b.recv_from(buf).timeout(Duration::from_millis(10)).await;
        assert_eq!(received.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(buf.as_ptr(), ptr);
        assert_eq!(buf, b"unchanged");

        let mut next = Box::pin(b.recv_from(buf));
        assert!(next.as_mut().now_or_never().is_none());
        assert_eq!(a.send("!").await.0?, 1);
        let (received, buf) = next.await;
        let (n, addr) = received?;
        assert_eq!(n, 1);
        assert!(addr.is_unnamed());
        assert_eq!(buf, b"!nchanged");
        Ok(())
    })
    .await
}
