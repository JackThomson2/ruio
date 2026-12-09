//! UDP message I/O through the Windows completion port.

#![cfg(ruio_iocp)]

mod support;

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, UdpSocket as StdUdpSocket};
use std::num::NonZeroU16;
use std::task::{Context, Waker};

use ruio::buf::BufPool;
use ruio::net::{EcnCodepoint, UdpRecvMeta, UdpRecvOptions, UdpSendMeta, UdpSocket};

use support::{on_emulator, within};

#[ruio::test]
async fn adopted_socket_delivers_complete_short_and_empty_messages() -> io::Result<()> {
    let loopback = Ipv4Addr::LOCALHOST.into();
    check_adopted_messages(loopback, loopback).await
}

#[ruio::test]
async fn adopted_wildcard_ipv6_socket_delivers_messages() -> io::Result<()> {
    check_adopted_messages(Ipv6Addr::UNSPECIFIED.into(), Ipv6Addr::LOCALHOST.into()).await
}

async fn check_adopted_messages(bind: IpAddr, loopback: IpAddr) -> io::Result<()> {
    let socket = StdUdpSocket::bind((bind, 0))?;
    let local = socket.local_addr()?;
    let sender = UdpSocket::bind((loopback, 0))?;
    let meta = UdpSendMeta::new((loopback, local.port()).into());
    // A datagram queued before adoption stays with the same socket.
    assert_eq!(within(sender.send_msg(vec![1; 32], meta)).await.0?, 32);
    let (socket, caps) = UdpSocket::from_std_with_messages(socket, UdpRecvOptions::default())?;
    assert_eq!(local, socket.local_addr()?);
    assert_eq!(caps.max_receive_segments, 1);
    if on_emulator("wine") {
        assert_eq!(caps.max_transmit_segments, 1);
    }

    let pool = BufPool::new(1, 32)?;
    let mut messages = socket.recv_msg_stream(&pool)?;
    let complete = within(messages.next()).await.expect("complete message")?;
    assert_eq!(&*complete.data, &[1; 32]);
    assert_eq!(complete.meta.peer, sender.local_addr()?);
    assert_eq!(complete.stride(), Some(32));
    drop(complete);

    assert_eq!(within(sender.send_msg(vec![2; 33], meta)).await.0?, 33);
    let short = within(messages.next()).await.expect("short message")?;
    assert_eq!(&*short.data, &[2; 32]);
    assert_eq!(short.meta.peer, sender.local_addr()?);
    assert!(short.meta.payload_truncated);
    assert!(!short.meta.control_truncated);
    assert_eq!(short.stride(), None);
    drop(short);

    // Drop a stream with a peek in flight, then read another datagram on
    // the same socket. The cancelled peek must not take it from the queue.
    assert!(
        messages
            .poll_next(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop(messages);
    assert_eq!(within(sender.send_msg(Vec::new(), meta)).await.0?, 0);
    let mut messages = socket.recv_msg_stream(&pool)?;
    let empty = within(messages.next()).await.expect("empty message")?;
    assert!(empty.data.is_empty());
    assert_eq!(empty.meta.peer, sender.local_addr()?);
    assert_eq!(empty.stride(), Some(0));
    assert!(!messages.is_ended());
    Ok(())
}

async fn assert_unsupported_send(sender: &UdpSocket, meta: UdpSendMeta) {
    let buf = vec![4; 5];
    let ptr = buf.as_ptr();
    let (result, buf) = within(sender.send_msg(buf, meta)).await;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Unsupported);
    assert_eq!(buf.as_ptr(), ptr);
    assert_eq!(buf, [4; 5]);
}

#[ruio::test]
async fn packet_controls_do_not_change_the_next_send() -> io::Result<()> {
    let mut receiver = UdpSocket::bind("0.0.0.0:0")?;
    receiver.configure_messages(UdpRecvOptions::default())?;
    let mut options = UdpRecvOptions::default();
    options.dst_ip = false;
    options.ecn = false;
    receiver.configure_messages(options)?;

    let sender = UdpSocket::bind("0.0.0.0:0")?;
    let destination = (Ipv4Addr::LOCALHOST, receiver.local_addr()?.port()).into();
    let plain = UdpSendMeta::new(destination);
    let mut source = plain;
    source.src_ip = Some(Ipv4Addr::LOCALHOST.into());
    let mut ecn = plain;
    ecn.ecn = Some(EcnCodepoint::Ect0);

    let pool = BufPool::new(1, 32)?;
    let mut messages = receiver.recv_msg_stream(&pool)?;
    let wine = on_emulator("wine");
    if wine {
        // Source alone must be rejected too: Wine can accept the packet
        // info socket option but silently discard the send's control.
        assert_unsupported_send(&sender, source).await;
        assert_unsupported_send(&sender, ecn).await;
    } else {
        let mut marked = source;
        marked.ecn = ecn.ecn;
        for meta in [marked, plain] {
            assert_eq!(within(sender.send_msg(vec![3; 3], meta)).await.0?, 3);
            let msg = within(messages.next())
                .await
                .expect("message with controls")?;
            assert_eq!(&*msg.data, &[3; 3]);
            assert_eq!(msg.meta.dst_ip, Some(Ipv4Addr::LOCALHOST.into()));
            assert!(msg.meta.interface_index.is_some_and(|index| index != 0));
            if meta.ecn.is_some() {
                assert_eq!(msg.meta.ecn, meta.ecn);
            } else {
                assert!(matches!(msg.meta.ecn, None | Some(EcnCodepoint::NotEct)));
            }
            assert_eq!(msg.stride(), Some(3));
        }
    }

    // The failed sends must not have left a datagram ahead of this one.
    assert_eq!(within(sender.send_msg(vec![5], plain)).await.0?, 1);
    let msg = within(messages.next()).await.expect("ordinary message")?;
    assert_eq!(&*msg.data, &[5]);
    if wine {
        let peer = (Ipv4Addr::LOCALHOST, sender.local_addr()?.port()).into();
        assert_eq!(msg.meta, UdpRecvMeta::new(peer));
        assert_eq!(msg.stride(), Some(1));
    }
    drop(msg);
    assert!(messages.next_ready().is_none());
    Ok(())
}

#[ruio::test]
async fn segmentation_preserves_packet_boundaries_and_the_next_send() -> io::Result<()> {
    for ip in [
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(Ipv6Addr::LOCALHOST),
    ] {
        let mut sender = UdpSocket::bind((ip, 0))?;
        let caps = sender.configure_messages(UdpRecvOptions::default())?;
        let receiver = UdpSocket::bind((ip, 0))?;
        let plain = UdpSendMeta::new(receiver.local_addr()?);
        let mut batch = plain;
        batch.segment_size = NonZeroU16::new(1200);
        if caps.max_transmit_segments > 1 {
            let data: Vec<u8> = (0..2437).map(|i| (i % 251) as u8).collect();
            let ptr = data.as_ptr();
            let (sent, data) = within(sender.send_msg(data, batch)).await;
            assert_eq!(sent?, data.len());
            assert_eq!(data.as_ptr(), ptr);
            for expected in data.chunks(1200) {
                let (result, got) = within(receiver.recv_from(Vec::with_capacity(4096))).await;
                assert_eq!(result?, (expected.len(), sender.local_addr()?));
                assert_eq!(got, expected);
            }
        } else {
            assert_unsupported_send(&sender, batch).await;
        }
        // Longer than one segment: an option left on the socket would split it.
        let data = vec![7; 1300];
        let (sent, data) = within(sender.send_msg(data, plain)).await;
        assert_eq!(sent?, 1300);
        let (result, got) = within(receiver.recv_from(Vec::with_capacity(4096))).await;
        assert_eq!(result?, (1300, sender.local_addr()?));
        assert_eq!(got, data);
    }
    Ok(())
}

#[test]
fn adopting_without_a_runtime_is_an_error() -> io::Result<()> {
    let socket = StdUdpSocket::bind("127.0.0.1:0")?;
    assert!(UdpSocket::from_std_with_messages(socket, UdpRecvOptions::default()).is_err());
    Ok(())
}

#[ruio::test]
async fn coalescing_is_opt_in_and_preserves_udp_framing() -> io::Result<()> {
    let mut receiver = UdpSocket::bind("127.0.0.1:0")?;
    let mut sender = UdpSocket::bind("127.0.0.1:0")?;
    let defaults = UdpRecvOptions::default();
    let mut options = defaults;
    options.gro = true;
    let caps = receiver.configure_messages(options)?;
    // Not asking again does not disable an active option.
    assert_eq!(
        receiver.configure_messages(defaults)?.max_receive_segments,
        caps.max_receive_segments
    );
    let room = u32::try_from(caps.receive_payload_capacity(1200)).expect("a Winsock DWORD length");
    let pool = BufPool::new(1, room)?;
    if caps.max_receive_segments > 1 {
        assert_eq!(
            receiver.recv_from_stream(&pool).unwrap_err().kind(),
            io::ErrorKind::Unsupported
        );
    } else if on_emulator("wine") {
        assert_eq!(caps.max_transmit_segments, 1);
    }
    let plain = UdpSendMeta::new(receiver.local_addr()?);
    let payload: Vec<u8> = (0..2437).map(|i| (i / 1200) as u8).collect();
    if sender.configure_messages(defaults)?.max_transmit_segments > 1 {
        let mut batch = plain;
        batch.segment_size = NonZeroU16::new(1200);
        assert_eq!(
            within(sender.send_msg(payload.clone(), batch)).await.0?,
            payload.len()
        );
    } else {
        for packet in payload.chunks(1200) {
            assert_eq!(
                within(sender.send_msg(packet.to_vec(), plain)).await.0?,
                packet.len()
            );
        }
    }
    let mut stream = receiver.recv_msg_stream(&pool)?;
    let mut expected = payload.chunks(1200).peekable();
    // Coalescing is permitted, not guaranteed (in particular on loopback).
    while expected.peek().is_some() {
        let msg = within(stream.next()).await.expect("message")?;
        assert_eq!(msg.meta.peer, sender.local_addr()?);
        let stride = msg.stride().expect("complete control and data");
        for datagram in msg.data.chunks(stride) {
            assert_eq!(datagram, expected.next().expect("no extra datagrams"));
        }
    }
    assert!(stream.next_ready().is_none());
    assert_eq!(within(sender.send_msg(Vec::new(), plain)).await.0?, 0);
    let empty = within(stream.next()).await.expect("one empty datagram")?;
    assert_eq!(empty.stride(), Some(0));
    Ok(())
}
