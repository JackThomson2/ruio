//! Linux UDP packet controls on loopback, on either of its engines.
#![cfg(any(ruio_uring, ruio_epoll))]

mod support;

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket as StdUdp};
use std::num::NonZeroU16;
use std::os::fd::AsRawFd;

use ruio::buf::BufPool;
use ruio::net::{EcnCodepoint, UdpRecvOptions, UdpSendMeta, UdpSocket};
use support::within;

#[ruio::test]
async fn source_and_segmentation_apply_to_one_send() -> io::Result<()> {
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    let peer = UdpSocket::bind("127.0.0.1:0")?;
    let ordinary = UdpSendMeta::new(peer.local_addr()?);
    let mut batch = ordinary;
    let source = Ipv4Addr::new(127, 0, 0, 2).into();
    batch.src_ip = Some(source);
    batch.ecn = Some(EcnCodepoint::Ect1);
    batch.segment_size = NonZeroU16::new(3);
    let (sent, buf) = within(socket.send_msg(b"abcdefg".to_vec(), batch)).await;
    assert_eq!(sent?, 7);
    assert_eq!(buf, b"abcdefg");
    for expected in [&b"abc"[..], b"def", b"g"] {
        let (result, buf) = within(peer.recv_from(Vec::with_capacity(16))).await;
        let (_, from) = result?;
        assert_eq!(from.ip(), source);
        assert_eq!(buf, expected);
    }
    within(socket.send_msg(buf, ordinary)).await.0?;
    let (result, buf) = within(peer.recv_from(Vec::with_capacity(16))).await;
    assert_eq!(result?.1.ip(), Ipv4Addr::LOCALHOST);
    assert_eq!(buf, b"abcdefg");

    let mut invalid = ordinary;
    invalid.src_ip = Some(Ipv6Addr::LOCALHOST.into());
    let (failed, buf) = socket.send_msg(buf, invalid).await;
    assert_eq!(failed.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    assert_eq!(buf, b"abcdefg");
    Ok(())
}

#[ruio::test]
async fn wildcard_destination_ecn_and_empty_datagrams() -> io::Result<()> {
    for (bind, source, destination) in [
        (
            "0.0.0.0:0",
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)),
        ),
        (
            "[::]:0",
            IpAddr::V6(Ipv6Addr::LOCALHOST),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ),
    ] {
        let bound = match StdUdp::bind(bind) {
            Err(_) if destination.is_ipv6() => continue,
            other => other?,
        };
        let local = bound.local_addr()?;
        let mut opts = UdpRecvOptions::default();
        opts.timestamp = true;
        let (socket, caps) = UdpSocket::from_std_with_messages(bound, opts)?;
        assert_eq!(caps.max_receive_segments, 1);
        assert_eq!(socket.local_addr()?, local);
        let sender = UdpSocket::bind(bind)?;
        let mut meta = UdpSendMeta::new(SocketAddr::new(destination, local.port()));
        meta.src_ip = Some(source);
        meta.ecn = Some(EcnCodepoint::Ect0);
        let pool = BufPool::new(2, 513)?;
        let mut stream = socket.recv_msg_stream(&pool)?;
        for payload in ["", "after", "again"] {
            within(sender.send_msg(payload, meta)).await.0?;
            let msg = within(stream.next()).await.unwrap()?;
            assert_eq!(msg.stride(), Some(payload.len()));
            assert_eq!(&*msg.data, payload.as_bytes());
            assert_eq!(msg.meta.dst_ip, Some(destination));
            assert_eq!(msg.meta.peer.ip(), source);
            assert_eq!(msg.meta.ecn, meta.ecn);
            assert!(msg.meta.interface_index.is_some());
            assert!(msg.meta.timestamp.is_some());
        }
        assert_eq!(pool.available(), 2);
    }
    Ok(())
}

#[ruio::test]
async fn a_coalesced_receive_occupies_one_lease_with_a_short_last_segment() -> io::Result<()> {
    let mut options = UdpRecvOptions::default();
    options.gro = true;
    let (socket, caps) = UdpSocket::from_std_with_messages(StdUdp::bind("127.0.0.1:0")?, options)?;
    if caps.max_receive_segments == 1 || caps.max_transmit_segments == 1 {
        return Ok(());
    }
    let mut meta = UdpSendMeta::new(socket.local_addr()?);
    meta.segment_size = NonZeroU16::new(400);
    let pool = BufPool::new(2, 2049)?;
    let mut stream = socket.recv_msg_stream(&pool)?;
    let sent = (0..999).map(|n| (n % 251) as u8).collect::<Vec<_>>();
    let (n, buf) = within(socket.send_msg(sent, meta)).await;
    assert_eq!(n?, 999);
    let msg = within(stream.next()).await.unwrap()?;
    assert_eq!(msg.meta.gro_segment_size, meta.segment_size);
    assert_eq!(msg.stride(), Some(400));
    assert_eq!(&*msg.data, &buf);
    assert_eq!(pool.available(), 1);
    Ok(())
}

fn set(socket: &StdUdp, level: i32, name: i32, value: i32) -> io::Result<()> {
    // SAFETY: each option takes a native int; the socket is live for the call.
    let rc = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            name,
            (&raw const value).cast(),
            size_of::<i32>() as _,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[ruio::test]
async fn payload_and_control_loss_are_independent() -> io::Result<()> {
    for extra_controls in [false, true] {
        let bound = StdUdp::bind("127.0.0.1:0")?;
        if extra_controls {
            // Options inherited from another owner can exceed our reservation.
            set(&bound, libc::IPPROTO_IP, libc::IP_RECVTTL, 1)?;
            set(&bound, libc::IPPROTO_IP, libc::IP_RECVORIGDSTADDR, 1)?;
        }
        let mut opts = UdpRecvOptions::default();
        opts.timestamp = true;
        let (socket, _) = UdpSocket::from_std_with_messages(bound, opts)?;
        let pool = BufPool::new(2, 256)?;
        let mut stream = socket.recv_msg_stream(&pool)?;
        let payload = vec![42; if extra_controls { 5 } else { 300 }];
        StdUdp::bind("127.0.0.1:0")?.send_to(&payload, socket.local_addr()?)?;
        let msg = within(stream.next()).await.unwrap()?;
        // io_uring keeps room in each buffer for the controls it asked for,
        // which inherited ones overflow. Epoll receives them beside the
        // buffer, with room for these too.
        let controls_cut = extra_controls && cfg!(ruio_uring);
        assert_eq!(msg.meta.payload_truncated, !extra_controls);
        assert_eq!(msg.meta.control_truncated, controls_cut);
        assert_eq!(
            msg.stride(),
            (extra_controls && !controls_cut).then_some(payload.len())
        );
        assert!(!msg.data.is_empty());
        assert_eq!(&*msg.data, &payload[..msg.data.len()]);
    }
    Ok(())
}

#[ruio::test]
async fn ordinary_send_overrides_an_inherited_gso_default() -> io::Result<()> {
    let bound = StdUdp::bind("127.0.0.1:0")?;
    set(&bound, libc::IPPROTO_UDP, libc::UDP_SEGMENT, 3)?;
    set(
        &bound,
        libc::IPPROTO_IP,
        libc::IP_MTU_DISCOVER,
        libc::IP_PMTUDISC_DO,
    )?;
    let (socket, caps) = UdpSocket::from_std_with_messages(bound, Default::default())?;
    assert!(!caps.may_fragment);
    let peer = UdpSocket::bind("127.0.0.1:0")?;
    let meta = UdpSendMeta::new(peer.local_addr()?);
    within(socket.send_msg("one packet", meta)).await.0?;
    let (n, buf) = within(peer.recv(Vec::with_capacity(12))).await;
    assert_eq!(n?, 10);
    assert_eq!(buf, b"one packet");
    Ok(())
}
