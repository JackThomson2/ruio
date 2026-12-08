//! Shared UDP members have independent sockets and receive from their own
//! bounded inbox, irrespective of which receive API the caller chooses.
#![cfg(ruio_kqueue)]

mod support;

use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use futures_util::FutureExt;
use ruio::buf::BufPool;
use ruio::net::UdpSocket;
use support::within;

#[ruio::test]
async fn connected_and_wild_members_keep_their_own_socket_state() -> io::Result<()> {
    for bind in ["127.0.0.1:0", "[::1]:0"] {
        let a = UdpSocket::bind_reuseport(bind)?;
        let addr = a.local_addr()?;
        let b = UdpSocket::bind_reuseport(addr)?;
        let peer = UdpSocket::bind(bind)?;
        let other = UdpSocket::bind(bind)?;
        let from = peer.local_addr()?;
        a.connect(from)?;
        assert_eq!(
            b.peer_addr().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
        assert_eq!(a.peer_addr()?, from);
        a.set_broadcast(true)?;
        assert!(a.broadcast()?);
        assert!(!b.broadcast()?);

        within(other.send_to("other", addr)).await.0?;
        within(peer.send_to("mine", addr)).await.0?;
        let (read, data) = within(a.recv(Vec::with_capacity(8))).await;
        assert_eq!((read?, data.as_slice()), (4, &b"mine"[..]));
        let (read, data) = within(b.recv_from(Vec::with_capacity(8))).await;
        assert_eq!(read?, (5, other.local_addr()?));
        assert_eq!(data, b"other");
        within(a.send("reply")).await.0?;
        let (read, data) = within(peer.recv_from(Vec::with_capacity(8))).await;
        assert_eq!(read?, (5, addr));
        assert_eq!(data, b"reply");

        drop(a);
        // With no matching connected member the next packet from the
        // old peer must go to the survivor, not to a retired slot.
        within(peer.send_to("next", addr)).await.0?;
        let (read, data) = within(b.recv_from(Vec::with_capacity(8))).await;
        assert_eq!(read?, (4, from));
        assert_eq!(data, b"next");
        drop(b);
        assert_eq!(std::net::UdpSocket::bind(addr)?.local_addr()?, addr);
    }
    Ok(())
}

#[ruio::test]
async fn shared_reads_preserve_packet_boundaries_across_timeout_and_pool_wait() -> io::Result<()> {
    let socket = UdpSocket::bind_reuseport("[::1]:0")?;
    let addr = socket.local_addr()?;
    let sender = UdpSocket::bind("[::1]:0")?;
    let from = sender.local_addr()?;

    let buf = vec![42; 9];
    let ptr = buf.as_ptr();
    let (res, buf) = socket
        .recv_from(buf)
        .timeout(Duration::from_millis(10))
        .await;
    assert_eq!(res.unwrap_err().kind(), io::ErrorKind::TimedOut);
    assert_eq!(buf.as_ptr(), ptr);
    assert_eq!(buf, [42; 9]);

    let pool = BufPool::new(1, 64)?;
    let mut addressed = socket.recv_from_stream(&pool)?;
    for bytes in [&[7; 17][..], b"", b"discarded", b"last"] {
        within(sender.send_to(bytes, addr)).await.0?;
    }
    let cut = within(addressed.next()).await.unwrap()?;
    assert_eq!(cut.from(), from);
    assert!(cut.is_truncated());
    assert_eq!(&*cut, &[7; 16]);
    {
        // No second lease. Cancelling a pool wait must leave the next
        // datagram and its notification for a fresh receive.
        let mut waiting = pin!(addressed.next());
        assert!(waiting.as_mut().now_or_never().is_none());
    }
    drop(cut);
    let empty = within(addressed.next()).await.unwrap()?;
    assert_eq!(empty.from(), from);
    assert!(empty.is_empty() && !empty.is_truncated());
    drop(empty);
    let (read, _) = within(socket.recv(Vec::new())).await;
    assert_eq!(read?, 0);
    let mut payloads = socket.recv_stream(&pool);
    assert_eq!(within(payloads.next()).await.unwrap()?.to_vec(), b"last");
    assert!(addressed.next_ready().is_none());
    assert_eq!(pool.available(), 1);
    Ok(())
}

#[ruio::test]
async fn bind_tries_all_addresses_and_zero_binds_are_distinct() -> io::Result<()> {
    let plain = std::net::UdpSocket::bind("127.0.0.1:0")?;
    let ephemeral: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let addrs = [plain.local_addr()?, ephemeral];
    let first = UdpSocket::bind_reuseport(&addrs[..])?;
    let other = UdpSocket::bind_reuseport(ephemeral)?;
    assert_ne!(first.local_addr()?, plain.local_addr()?);
    assert_ne!(first.local_addr()?, other.local_addr()?);
    assert_eq!(
        UdpSocket::bind_reuseport(&addrs[..0]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    Ok(())
}
