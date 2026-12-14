//! Batched UDP send and receive operations on the readiness engines:
//! `sendmsg_x` and `recvmsg_x` on macOS, `sendmmsg` and `recvmmsg` on Linux.
#![cfg(any(ruio_epoll, ruio_kqueue))]

mod support;

use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU16;

use ruio::buf::BufPool;
use ruio::net::{EcnCodepoint, UdpRecvOptions, UdpSendMeta, UdpSocket};
use support::{on_emulator, within};

#[ruio::test]
async fn send_to_batch_and_recv_from_stream_preserve_order_empty_and_truncation() -> io::Result<()>
{
    for bind in ["127.0.0.1:0", "[::1]:0"] {
        let rx = UdpSocket::bind(bind)?;
        let tx = UdpSocket::bind(bind)?;
        let to = rx.local_addr()?;
        let from = tx.local_addr()?;

        // Empty batch is a no-op returning 0 and the same Vec.
        let empty: Vec<(Vec<u8>, SocketAddr)> = Vec::new();
        let (sent, returned) = within(tx.send_to_batch(empty)).await;
        assert_eq!(sent?, 0);
        assert!(returned.is_empty());

        let payloads: Vec<Vec<u8>> = (0..24)
            .map(|i| match i {
                0 => Vec::new(),
                5 => vec![0xab; 100], // larger than receive pool payload room -> truncated
                _ => vec![i as u8; (i % 16) + 1],
            })
            .collect();
        let batch: Vec<(Vec<u8>, SocketAddr)> = payloads.iter().cloned().map(|p| (p, to)).collect();
        let mut sent_total = 0;
        let mut remaining = batch;
        while sent_total < payloads.len() {
            let to_send = remaining.split_off(0);
            let (n, mut back) = within(tx.send_to_batch(to_send)).await;
            let n = n?;
            assert!(n >= 1);
            sent_total += n;
            remaining = back.split_off(n);
        }

        // Pool leaves room for 16 bytes of payload after IPv4 (32 B) / IPv6 (48 B) headroom.
        let pool_buf_size = if to.is_ipv4() { 32 + 16 } else { 48 + 16 };
        let pool = BufPool::new(32, pool_buf_size)?;
        let mut stream = rx.recv_from_stream(&pool)?;
        for (i, expected) in payloads.iter().enumerate() {
            let d = within(stream.next()).await.unwrap()?;
            assert_eq!(d.from(), from);
            if expected.len() > 16 {
                assert!(d.is_truncated(), "packet {i} should be truncated");
                assert_eq!(&*d, &expected[..16]);
            } else {
                assert!(!d.is_truncated(), "packet {i} should not be truncated");
                assert_eq!(&*d, expected.as_slice());
            }
        }
        assert_eq!(pool.available(), 32);
    }
    Ok(())
}

#[ruio::test]
async fn send_batch_and_recv_stream_round_trip_on_connected_socket() -> io::Result<()> {
    let rx = UdpSocket::bind("127.0.0.1:0")?;
    let tx = UdpSocket::bind("127.0.0.1:0")?;
    tx.connect(rx.local_addr()?)?;
    rx.connect(tx.local_addr()?)?;

    let packets: Vec<Vec<u8>> = (0..40)
        .map(|i| vec![(i as u8).wrapping_mul(3); (i % 32) + 1])
        .collect();
    let mut offset = 0;
    while offset < packets.len() {
        let slice = packets[offset..].to_vec();
        let (n, returned) = within(tx.send_batch(slice)).await;
        let n = n?;
        assert!(n >= 1);
        assert_eq!(returned.len(), packets.len() - offset);
        offset += n;
    }

    let pool = BufPool::new(64, 128)?;
    let mut stream = rx.recv_stream(&pool);
    for expected in &packets {
        let got = within(stream.next()).await.unwrap()?;
        assert_eq!(got.to_vec(), *expected);
    }
    assert_eq!(pool.available(), 64);
    Ok(())
}

#[ruio::test]
async fn send_msg_batch_and_recv_msg_stream_preserve_controls_and_partial_errors() -> io::Result<()>
{
    let darling = on_emulator("darling");
    let mut rx = UdpSocket::bind("[::1]:0")?;
    let mut opts = UdpRecvOptions::default();
    opts.timestamp = true;
    rx.configure_messages(opts)?;
    let to = rx.local_addr()?;

    let tx = UdpSocket::bind("[::1]:0")?;
    let from = tx.local_addr()?;

    // Build a batch of 10 valid messages with ECN + src_ip, followed by a
    // message at index 10 that the system refuses: the prefix [0..10] should
    // transmit first, and retrying index 10 must report its error.
    let mut batch = Vec::with_capacity(11);
    for i in 0..10u8 {
        let mut meta = UdpSendMeta::new(to);
        if !darling {
            meta.src_ip = Some(Ipv6Addr::LOCALHOST.into());
            meta.ecn = Some(if i % 2 == 0 {
                EcnCodepoint::Ect0
            } else {
                EcnCodepoint::Ect1
            });
        }
        batch.push((vec![i; 8], meta));
    }
    let mut bad = UdpSendMeta::new(to);
    // Darwin has no segmentation, and no system sends from an address of
    // another family than the destination's.
    let refused = if cfg!(ruio_kqueue) {
        bad.segment_size = NonZeroU16::new(4);
        io::ErrorKind::Unsupported
    } else {
        bad.src_ip = Some(Ipv4Addr::LOCALHOST.into());
        io::ErrorKind::InvalidInput
    };
    batch.push((vec![0xff; 8], bad));

    let mut sent = 0;
    let mut pending = batch;
    while sent < 10 {
        let (n, mut back) = within(tx.send_msg_batch(pending)).await;
        let n = n?;
        assert!(n >= 1);
        sent += n;
        pending = back.split_off(n);
    }
    assert_eq!(pending.len(), 1);
    let (err, returned) = within(tx.send_msg_batch(pending)).await;
    assert_eq!(err.unwrap_err().kind(), refused);
    assert_eq!(returned.len(), 1);

    // Also test IPv4 batch send_msg_batch + RecvMsgStream.
    let mut rx4 = UdpSocket::bind("127.0.0.1:0")?;
    rx4.configure_messages(UdpRecvOptions::default())?;
    let tx4 = UdpSocket::bind("127.0.0.1:0")?;
    let to4 = rx4.local_addr()?;
    let mut b4 = Vec::new();
    for i in 0..8u8 {
        let mut meta = UdpSendMeta::new(to4);
        if !darling {
            meta.src_ip = Some(Ipv4Addr::LOCALHOST.into());
        }
        b4.push((vec![i; 4], meta));
    }
    let (n4, _) = within(tx4.send_msg_batch(b4)).await;
    assert!(n4? >= 1);

    let pool = BufPool::new(32, 64)?;
    let mut stream = rx.recv_msg_stream(&pool)?;
    for i in 0..10u8 {
        let msg = within(stream.next()).await.unwrap()?;
        assert_eq!(&*msg.data, &[i; 8]);
        assert_eq!(msg.meta.peer, from);
        assert_eq!(msg.stride(), Some(8));
        if !darling {
            let expected_ecn = if i % 2 == 0 {
                EcnCodepoint::Ect0
            } else {
                EcnCodepoint::Ect1
            };
            assert_eq!(msg.meta.ecn, Some(expected_ecn));
            assert_eq!(msg.meta.dst_ip, Some(Ipv6Addr::LOCALHOST.into()));
            assert!(msg.meta.timestamp.is_some());
        }
    }
    assert_eq!(pool.available(), 32);
    Ok(())
}
