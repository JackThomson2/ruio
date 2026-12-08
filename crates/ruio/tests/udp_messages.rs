//! Linux UDP packet controls on loopback.
#![cfg(ruio_uring)]

mod support;

use std::io;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::num::NonZeroU16;

use ruio::net::{EcnCodepoint, UdpSendMeta, UdpSocket};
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
