//! UDP through the public API shared by all three I/O engines.
#![cfg(any(ruio_uring, ruio_iocp, ruio_kqueue))]

mod support;

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use futures_util::FutureExt;
use ruio::buf::IoBuf;
use ruio::net::{Read, RecvFrom, SendTo, UdpSocket, Write};
use support::within;

/// Poll the replacement receive before sending, so it must wake up, not
/// just read a packet that was already queued. Then reply to the address
/// reported by recv_from, reusing the returned buffer.
#[ruio::test]
async fn a_cancelled_receiver_can_wake_and_reply_to_the_sender() -> io::Result<()> {
    let a = UdpSocket::bind("127.0.0.1:0")?;
    let b = UdpSocket::bind("127.0.0.1:0")?;
    let mut cancelled = Box::pin(b.recv_from(Vec::with_capacity(16)));
    assert!(cancelled.as_mut().now_or_never().is_none());
    drop(cancelled);

    let receive: RecvFrom<'_, Vec<u8>> = b.recv_from(Vec::with_capacity(16));
    let mut receive = Box::pin(receive);
    assert!(receive.as_mut().now_or_never().is_none());
    let send: SendTo<'_, _> = a.send_to("hello", b.local_addr()?);
    let (sent, original) = within(send.timeout(support::PATIENCE)).await;
    assert_eq!(sent?, 5);
    assert_eq!(original, "hello");
    let (received, buf) = within(receive).await;
    let (n, from) = received?;
    assert_eq!((n, from), (5, a.local_addr()?));
    assert_eq!(buf, b"hello");
    assert_eq!(within(b.send_to(buf, from)).await.0?, n);
    let (received, reply) = within(a.recv_from(Vec::with_capacity(16))).await;
    assert_eq!(received?, (5, b.local_addr()?));
    assert_eq!(reply, b"hello");
    Ok(())
}

/// The buffer holds the datagram's start, and the rest is lost, with no
/// error, whatever the system makes of it.
#[ruio::test]
async fn a_datagram_longer_than_its_buffer_is_cut() -> io::Result<()> {
    let a = UdpSocket::bind("127.0.0.1:0")?;
    let b = UdpSocket::bind("127.0.0.1:0")?;
    assert_eq!(within(a.send_to("12345678", b.local_addr()?)).await.0?, 8);
    let buf = Vec::with_capacity(4).slice(..4);
    let (received, buf) = within(b.recv_from(buf)).await;
    assert_eq!(received?, (4, a.local_addr()?));
    assert_eq!(buf.into_inner(), b"1234");
    Ok(())
}

#[ruio::test]
async fn empty_datagrams_and_empty_buffers_each_consume_one_packet() -> io::Result<()> {
    let sender = UdpSocket::bind("[::1]:0")?;
    let receiver = UdpSocket::bind("[::1]:0")?;
    let from = sender.local_addr()?;
    for packet in ["", "discard", "last"] {
        let (sent, _) = within(sender.send_to(packet, receiver.local_addr()?)).await;
        assert_eq!(sent?, packet.len());
    }
    for (capacity, expected) in [(8, ""), (0, ""), (8, "last")] {
        let (received, data) = within(receiver.recv_from(Vec::with_capacity(capacity))).await;
        assert_eq!(received?, (expected.len(), from));
        assert_eq!(data, expected.as_bytes());
    }
    Ok(())
}

#[ruio::test]
async fn a_receive_timeout_returns_the_buffer_and_leaves_the_socket_reusable() -> io::Result<()> {
    let a = UdpSocket::bind("127.0.0.1:0")?;
    let b = UdpSocket::bind("127.0.0.1:0")?;
    let original = b"untouched".to_vec();
    let ptr = original.as_ptr();
    let (received, buf) = within(b.recv_from(original).timeout(Duration::from_millis(10))).await;
    assert_eq!(received.unwrap_err().kind(), io::ErrorKind::TimedOut);
    assert_eq!(buf.as_ptr(), ptr);
    assert_eq!(buf, b"untouched");
    within(a.send_to("!", b.local_addr()?)).await.0?;
    let (received, buf) = within(b.recv_from(buf)).await;
    assert_eq!(received?, (1, a.local_addr()?));
    assert_eq!(buf, b"!ntouched");
    Ok(())
}

#[ruio::test]
async fn a_datagram_too_large_to_send_returns_its_buffer() -> io::Result<()> {
    let socket = UdpSocket::bind("127.0.0.1:0")?;
    // Larger than an entire IPv4 packet even before its headers.
    let packet = vec![42; 65_536];
    let ptr = packet.as_ptr();
    let (sent, packet) = within(socket.send_to(packet, socket.local_addr()?)).await;
    assert!(sent.is_err());
    assert_eq!(packet.as_ptr(), ptr);
    assert_eq!(packet.len(), 65_536);
    Ok(())
}

#[ruio::test]
async fn connected_sockets_only_receive_from_their_peer() -> io::Result<()> {
    let a = UdpSocket::bind("127.0.0.1:0")?;
    let b = UdpSocket::bind("127.0.0.1:0")?;
    let other = UdpSocket::bind("127.0.0.1:0")?;
    assert_eq!(
        a.peer_addr().unwrap_err().kind(),
        io::ErrorKind::NotConnected
    );
    let empty: &[SocketAddr] = &[];
    assert_eq!(
        a.connect(empty).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );

    // The first address cannot be a peer of this IPv4 socket.
    let peers = [
        SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, b.local_addr()?.port())),
        b.local_addr()?,
    ];
    a.connect(&peers[..])?;
    b.connect(a.local_addr()?)?;
    assert_eq!(a.peer_addr()?, b.local_addr()?);
    assert_eq!(b.peer_addr()?, a.local_addr()?);

    let mut cancelled = Box::pin(a.recv(Vec::with_capacity(8)));
    assert!(cancelled.as_mut().now_or_never().is_none());
    drop(cancelled);
    let receive: Read<'_, _> = a.recv(Vec::with_capacity(8));
    let mut receive = Box::pin(receive);
    assert!(receive.as_mut().now_or_never().is_none());
    within(other.send_to("other", a.local_addr()?)).await.0?;
    let send: Write<'_, _> = b.send("peer");
    let (sent, original) = within(send.timeout(support::PATIENCE)).await;
    assert_eq!(sent?, 4);
    assert_eq!(original, "peer");
    let (received, buf) = within(receive).await;
    assert_eq!(received?, 4);
    assert_eq!(buf, b"peer");
    assert_eq!(within(a.send(buf)).await.0?, 4);
    let (received, reply) = within(b.recv(Vec::with_capacity(4))).await;
    assert_eq!(received?, 4);
    assert_eq!(reply, b"peer");
    Ok(())
}

#[ruio::test]
async fn connected_udp_preserves_packet_boundaries_after_a_timeout() -> io::Result<()> {
    let a = UdpSocket::bind("[::1]:0")?;
    let b = UdpSocket::bind("[::1]:0")?;
    a.connect(b.local_addr()?)?;
    b.connect(a.local_addr()?)?;

    let original = b"unchanged".to_vec();
    let ptr = original.as_ptr();
    let (received, buf) = within(b.recv(original).timeout(Duration::from_millis(10))).await;
    assert_eq!(received.unwrap_err().kind(), io::ErrorKind::TimedOut);
    assert_eq!(buf.as_ptr(), ptr);
    assert_eq!(buf, b"unchanged");

    for (packet, capacity, expected) in [
        ("", 8, ""),
        ("discard", 0, ""),
        ("12345678", 4, "1234"),
        ("last", 8, "last"),
    ] {
        assert_eq!(within(a.send(packet)).await.0?, packet.len());
        let (received, buf) = within(b.recv(Vec::with_capacity(capacity).slice(..capacity))).await;
        assert_eq!(received?, expected.len());
        assert_eq!(buf.into_inner(), expected.as_bytes());
    }
    Ok(())
}
