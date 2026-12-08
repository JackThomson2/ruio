//! UDP message I/O through the Windows completion port.

#![cfg(ruio_iocp)]

mod support;

use std::io;
use std::net::{Ipv4Addr, UdpSocket as StdUdpSocket};
use std::num::NonZeroU16;
use std::task::{Context, Waker};

use ruio::buf::BufPool;
use ruio::net::{EcnCodepoint, UdpRecvOptions, UdpSendMeta, UdpSocket};

use support::within;

#[ruio::test]
async fn adopted_socket_delivers_complete_short_and_empty_messages() -> io::Result<()> {
    let socket = StdUdpSocket::bind("127.0.0.1:0")?;
    let destination = socket.local_addr()?;
    let sender = UdpSocket::bind("127.0.0.1:0")?;
    let meta = UdpSendMeta::new(destination);
    // A datagram queued before adoption stays with the same socket.
    assert_eq!(within(sender.send_msg(vec![1; 32], meta)).await.0?, 32);
    let (socket, caps) = UdpSocket::from_std_with_messages(socket, UdpRecvOptions::default())?;
    assert_eq!(destination, socket.local_addr()?);
    assert_eq!(
        (caps.max_transmit_segments, caps.max_receive_segments),
        (1, 1)
    );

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
    assert_eq!(empty.stride(), Some(0));
    assert!(!messages.is_ended());
    Ok(())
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
    let mut marked = plain;
    marked.src_ip = Some(Ipv4Addr::LOCALHOST.into());
    marked.ecn = Some(EcnCodepoint::Ect0);

    let pool = BufPool::new(1, 32)?;
    let mut messages = receiver.recv_msg_stream(&pool)?;
    for meta in [marked, plain] {
        assert_eq!(within(sender.send_msg(vec![3; 3], meta)).await.0?, 3);
        let msg = within(messages.next())
            .await
            .expect("message with controls")?;
        assert_eq!(msg.meta.dst_ip, Some(Ipv4Addr::LOCALHOST.into()));
        assert!(msg.meta.interface_index.is_some_and(|index| index != 0));
        if meta.ecn.is_some() {
            assert_eq!(msg.meta.ecn, meta.ecn);
        } else {
            assert!(matches!(msg.meta.ecn, None | Some(EcnCodepoint::NotEct)));
        }
        assert_eq!(msg.stride(), Some(3));
    }

    let mut segmented = plain;
    segmented.segment_size = NonZeroU16::new(2);
    let (result, buf) = within(sender.send_msg(vec![4; 5], segmented)).await;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Unsupported);
    assert_eq!(buf, vec![4; 5]);
    assert_eq!(within(sender.send_msg(vec![5], plain)).await.0?, 1);
    assert_eq!(
        &*within(messages.next())
            .await
            .expect("ordinary message")?
            .data,
        &[5]
    );
    Ok(())
}

#[test]
fn adopting_without_a_runtime_is_an_error() -> io::Result<()> {
    let socket = StdUdpSocket::bind("127.0.0.1:0")?;
    assert!(UdpSocket::from_std_with_messages(socket, UdpRecvOptions::default()).is_err());
    Ok(())
}
