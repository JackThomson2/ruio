//! Native UDP message I/O and the reuseport inbox fallback.
#![cfg(ruio_kqueue)]

mod support;

use std::ffi::CStr;
use std::future::{Future, poll_fn};
use std::io;
use std::mem::MaybeUninit;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket as StdUdp};
use std::num::NonZeroU16;
use std::os::fd::AsRawFd;
use std::pin::pin;
use std::task::Poll;

use futures_util::FutureExt;
use ruio::buf::BufPool;
use ruio::net::{EcnCodepoint, UdpRecvOptions, UdpSendMeta, UdpSocket};
use support::{on_emulator, within};

#[ruio::test]
async fn ancillary_data_describes_each_packet() -> io::Result<()> {
    let darling = on_emulator("darling");
    let ipv4_ecn = !darling && native_ipv4_ecn();
    let mut options = UdpRecvOptions::default();
    options.timestamp = true;
    for (bind, ip) in [
        ("0.0.0.0:0", Ipv4Addr::LOCALHOST.into()),
        ("[::]:0", Ipv6Addr::LOCALHOST.into()),
    ] {
        let mut receiver = UdpSocket::bind(bind)?;
        receiver.configure_messages(options)?;
        let to = SocketAddr::new(ip, receiver.local_addr()?.port());
        let sender = UdpSocket::bind(bind)?;
        let pool = BufPool::new(1, 4)?;
        let mut stream = receiver.recv_msg_stream(&pool)?;
        let send_ecn = !darling && (ip.is_ipv6() || ipv4_ecn);
        for (src, ecn, unsupported) in [
            (Some(ip), None, darling),
            (None, Some(EcnCodepoint::Ect1), !send_ecn),
        ] {
            if unsupported {
                let mut meta = UdpSendMeta::new(to);
                meta.src_ip = src;
                meta.ecn = ecn;
                let (sent, data) = within(sender.send_msg("must not send", meta)).await;
                assert_eq!(sent.unwrap_err().kind(), io::ErrorKind::Unsupported);
                assert_eq!(data, "must not send");
                assert!(stream.next_ready().is_none());
            }
        }

        let mut meta = UdpSendMeta::new(to);
        meta.src_ip = (!darling).then_some(ip);
        meta.ecn = send_ecn.then_some(EcnCodepoint::Ect1);
        assert_eq!(within(sender.send_msg("abcd", meta)).await.0?, 4);
        let expected_ecn = if darling {
            None
        } else {
            Some(meta.ecn.unwrap_or(EcnCodepoint::NotEct))
        };
        let from = SocketAddr::new(ip, sender.local_addr()?.port());

        let msg = within(stream.next()).await.unwrap()?;
        assert_eq!(msg.stride(), Some(4));
        assert_eq!(&*msg.data, b"abcd");
        assert_eq!(msg.meta.peer, from);
        assert_eq!(msg.meta.dst_ip, (!darling).then_some(ip));
        assert_eq!(msg.meta.interface_index.is_some(), !darling);
        assert_eq!(msg.meta.ecn, expected_ecn);
        if darling {
            assert_eq!(msg.meta.timestamp, None);
        } else {
            assert!(msg.meta.timestamp.is_some_and(|ts| !ts.is_zero()));
        }
        drop(msg);

        let (sent, _) = within(sender.send_msg("", UdpSendMeta::new(to))).await;
        assert_eq!(sent?, 0);
        let msg = within(stream.next()).await.unwrap()?;
        assert_eq!(msg.stride(), Some(0));
        assert!(msg.data.is_empty());
        assert_eq!(msg.meta.peer, from);
        assert_eq!(msg.meta.ecn, (!darling).then_some(EcnCodepoint::NotEct));
        assert!(!stream.is_ended());
    }
    Ok(())
}

fn native_ipv4_ecn() -> bool {
    // Early Catalina silently ignored the transmit cmsg. Decide from the
    // kernel release, not from the library's response to a requested send.
    let mut name = MaybeUninit::zeroed();
    // SAFETY: uname has room to write the complete structure.
    assert_eq!(unsafe { libc::uname(name.as_mut_ptr()) }, 0);
    // SAFETY: uname wrote the strings; unused array bytes remain zeroed.
    let name = unsafe { name.assume_init() };
    // SAFETY: uname NUL-terminates release.
    let release = unsafe { CStr::from_ptr(name.release.as_ptr()) };
    let mut parts = release.to_str().unwrap().split('.');
    let mut number = || parts.next().unwrap().parse::<u32>().unwrap();
    (number(), number()) >= (19, 2)
}

#[ruio::test]
async fn cancelled_message_wait_rearms_for_plain_and_shared_sockets() -> io::Result<()> {
    for bind in [
        UdpSocket::bind("127.0.0.1:0"),
        UdpSocket::bind_reuseport("127.0.0.1:0"),
    ] {
        let socket = bind?;
        let to = socket.local_addr()?;
        let sender = UdpSocket::bind("127.0.0.1:0")?;
        let from = sender.local_addr()?;
        let (armed, waiting) = ruio::sync::oneshot::channel();
        let received = ruio::spawn(async move {
            let pool = BufPool::new(1, 4)?;
            let mut stream = socket.recv_msg_stream(&pool)?;
            assert!(stream.next().now_or_never().is_none());
            assert_eq!(pool.available(), 1);

            let msg = {
                let mut pending = pin!(stream.next());
                assert!(poll_fn(|cx| Poll::Ready(pending.as_mut().poll(cx).is_pending())).await);
                armed.send(()).unwrap();
                pending.await.unwrap()?
            };
            assert_eq!(msg.meta.peer, from);
            assert_eq!(&*msg.data, b"long");
            assert!(msg.meta.payload_truncated);
            assert!(!msg.meta.control_truncated);
            assert_eq!(msg.meta.dst_ip, None);
            assert_eq!(msg.stride(), None);
            drop(msg);

            let msg = stream.next().await.unwrap()?;
            assert_eq!(msg.meta.peer, from);
            assert_eq!(&*msg.data, b"next");
            assert_eq!(msg.stride(), Some(4));
            Ok::<_, io::Error>(())
        });

        within(waiting).await.unwrap();
        let mut meta = UdpSendMeta::new(to);
        meta.segment_size = NonZeroU16::new(2);
        let data = Vec::from(*b"must not send");
        let ptr = data.as_ptr();
        let (sent, data) = within(sender.send_msg(data, meta)).await;
        assert_eq!(sent.unwrap_err().kind(), io::ErrorKind::Unsupported);
        assert_eq!(data.as_ptr(), ptr);
        assert_eq!(data, b"must not send");
        let (sent, _) = within(sender.send_msg("longer", UdpSendMeta::new(to))).await;
        assert_eq!(sent?, 6);
        let (sent, _) = within(sender.send_msg("next", UdpSendMeta::new(to))).await;
        assert_eq!(sent?, 4);
        // Bound the join, not the receive: only readiness can wake the reader.
        within(received).await.unwrap()?;
    }
    Ok(())
}

#[ruio::test]
async fn adopting_keeps_queued_packets_and_inherited_controls() -> io::Result<()> {
    let sender = StdUdp::bind("127.0.0.1:0")?;
    let original = StdUdp::bind("127.0.0.1:0")?;
    let to = original.local_addr()?;
    let from = sender.local_addr()?;
    original.connect(from)?;
    let timestamp = optional(set_int(&original, libc::SOL_SOCKET, libc::SO_TIMESTAMP))?;
    let dont_frag = optional(set_int(&original, libc::IPPROTO_IP, libc::IP_DONTFRAG))?;
    sender.send_to(b"queued", to)?;

    let mut options = UdpRecvOptions::default();
    options.dst_ip = false;
    options.ecn = false;
    options.gro = true;
    let (receiver, capabilities) = UdpSocket::from_std_with_messages(original, options)?;
    assert_eq!(receiver.local_addr()?, to);
    assert_eq!(receiver.peer_addr()?, from);
    assert_eq!(capabilities.max_receive_segments, 1);
    assert_eq!(capabilities.max_transmit_segments, 1);
    assert_eq!(capabilities.may_fragment, !dont_frag);
    let pool = BufPool::new(1, 8)?;
    let mut stream = receiver.recv_msg_stream(&pool)?;
    let msg = within(stream.next()).await.unwrap()?;
    assert_eq!(&*msg.data, b"queued");
    assert_eq!(msg.meta.peer, from);
    assert_eq!(msg.stride(), Some(6));
    assert_eq!(msg.meta.dst_ip, None);
    assert_eq!(msg.meta.ecn, None);
    assert_eq!(msg.meta.timestamp.is_some(), timestamp);

    drop(msg);
    sender.send_to(b"again", to)?;
    // This time the packet has crossed the socket after adoption, so a
    // timestamp can't come from a control that was queued by the old owner.
    let msg = within(stream.next()).await.unwrap()?;
    assert_eq!(&*msg.data, b"again");
    assert_eq!(msg.stride(), Some(5));
    assert_eq!(msg.meta.timestamp.is_some(), timestamp);
    Ok(())
}

#[ruio::test]
async fn adopting_checks_if_datagram_tails_are_retained() -> io::Result<()> {
    let original = StdUdp::bind("127.0.0.1:0")?;
    let configured = set_int(&original, libc::SOL_SOCKET, libc::SO_DONTTRUNC);
    let options = UdpRecvOptions::default();
    if on_emulator("darling") {
        assert_eq!(configured.unwrap_err().raw_os_error(), Some(libc::EINVAL));
        UdpSocket::from_std_with_messages(original, options)?;
    } else {
        configured?;
        let err = UdpSocket::from_std_with_messages(original, options).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
    }
    Ok(())
}

#[ruio::test]
async fn discarded_controls_do_not_make_a_complete_message() -> io::Result<()> {
    let original = StdUdp::bind("127.0.0.1:0")?;
    // Both providers can request TTL, a control ruio doesn't expose.
    set_int(&original, libc::IPPROTO_IP, libc::IP_RECVTTL)?;
    let sender = StdUdp::bind("127.0.0.1:0")?;
    sender.send_to(b"ttl", original.local_addr()?)?;

    let mut options = UdpRecvOptions::default();
    options.dst_ip = false;
    options.ecn = false;
    let (receiver, _) = UdpSocket::from_std_with_messages(original, options)?;
    let pool = BufPool::new(1, 4)?;
    let mut stream = receiver.recv_msg_stream(&pool)?;
    let msg = within(stream.next()).await.unwrap()?;
    assert_eq!(&*msg.data, b"ttl");
    assert!(!msg.meta.payload_truncated);
    let darling = on_emulator("darling");
    assert_eq!(msg.meta.control_truncated, darling);
    assert_eq!(msg.stride(), (!darling).then_some(3));
    Ok(())
}

fn optional(result: io::Result<()>) -> io::Result<bool> {
    match result {
        Ok(()) => Ok(true),
        Err(err)
            if matches!(
                err.raw_os_error(),
                Some(libc::ENOPROTOOPT | libc::ENOTSUP | libc::EOPNOTSUPP)
            ) =>
        {
            Ok(false)
        }
        Err(err) => Err(err),
    }
}

fn set_int(socket: &StdUdp, level: libc::c_int, name: libc::c_int) -> io::Result<()> {
    let on: libc::c_int = 1;
    // SAFETY: the socket is live and these options take a C int.
    if unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            name,
            std::ptr::from_ref(&on).cast(),
            size_of_val(&on) as _,
        )
    } == -1
    {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
