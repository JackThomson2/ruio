//! UDP sockets inside the runtime.

#![cfg(any(ruio_uring, ruio_iocp, ruio_kqueue))]

mod support;

use std::io;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::time::Duration;

use ruio::buf::BufPool;
use ruio::net::UdpSocket;

use support::within;

#[ruio::test]
async fn datagrams_go_to_and_come_from_addresses() -> io::Result<()> {
    let a = UdpSocket::bind("127.0.0.1:0")?;
    let b = UdpSocket::bind("127.0.0.1:0")?;
    let to: SocketAddr = b.local_addr()?;
    assert_eq!(within(a.send_to("hello", to)).await.0?, 5);
    let (received, buf) = within(b.recv_from(Vec::with_capacity(16))).await;
    assert_eq!(received?, (5, a.local_addr()?));
    assert_eq!(buf, b"hello");

    // Connected, a socket needs no address to send.
    b.connect(a.local_addr()?)?;
    assert_eq!(b.peer_addr()?, a.local_addr()?);
    within(b.send("back")).await.0?;
    let (received, buf) = within(a.recv(Vec::with_capacity(16))).await;
    assert_eq!(received?, 4);
    assert_eq!(buf, b"back");

    #[cfg(ruio_uring)]
    {
        assert_eq!(within(a.send_zc_to(vec![1; 100], to)).await.0?, 100);
        let (received, _) = within(b.recv(Vec::with_capacity(128))).await;
        assert_eq!(received?, 100);
    }

    let recv = a
        .recv(Vec::with_capacity(8))
        .timeout(Duration::from_millis(10));
    assert_eq!(recv.await.0.unwrap_err().kind(), ErrorKind::TimedOut);
    Ok(())
}

/// Sockets of the standard library's, taken with `from_std` and `From`,
/// send and receive as the runtime's own do: a datagram that found nobody
/// at its port fails no receive after it.
#[cfg(any(ruio_uring, ruio_iocp))]
#[ruio::test]
async fn sockets_from_the_standard_library_send_and_receive() -> io::Result<()> {
    let a = UdpSocket::from_std(std::net::UdpSocket::bind("127.0.0.1:0")?);
    let b = UdpSocket::from(std::net::UdpSocket::bind("127.0.0.1:0")?);
    assert_eq!(within(a.send_to("hello", b.local_addr()?)).await.0?, 5);
    let (received, buf) = within(b.recv_from(Vec::with_capacity(16))).await;
    assert_eq!(received?, (5, a.local_addr()?));
    assert_eq!(buf, b"hello");

    let nobody = std::net::UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
    within(a.send_to("lost", nobody)).await.0?;
    within(b.send_to("after", a.local_addr()?)).await.0?;
    let (received, buf) = within(a.recv_from(Vec::with_capacity(16))).await;
    assert_eq!(received?, (5, b.local_addr()?));
    assert_eq!(buf, b"after");
    Ok(())
}

/// Bind the first member before testing group behavior. Some Winsock
/// providers refuse CPU affinity; native CI requires it to be exercised.
fn first_shared_socket() -> io::Result<Option<UdpSocket>> {
    match UdpSocket::bind_reuseport("127.0.0.1:0") {
        Err(err)
            if cfg!(ruio_iocp)
                && err.kind() == ErrorKind::Unsupported
                && std::env::var_os("RUIO_REQUIRE_UDP_PORT_SHARING").is_none() =>
        {
            eprintln!("per-processor UDP port sharing unavailable: {err}");
            Ok(None)
        }
        result => result.map(Some),
    }
}

/// Neither kind of bind can join a socket bound with the other. A provider
/// without port sharing refuses the shared bind even on an occupied port.
#[ruio::test]
async fn reuseport_does_not_share_with_an_ordinary_bind() -> io::Result<()> {
    let plain = UdpSocket::bind("127.0.0.1:0")?;
    let Some(shared) = first_shared_socket()? else {
        let err = UdpSocket::bind_reuseport(plain.local_addr()?).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported, "{err}");
        return Ok(());
    };
    let err = UdpSocket::bind(shared.local_addr()?).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::AddrInUse, "{err}");

    let err = UdpSocket::bind_reuseport(plain.local_addr()?).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::AddrInUse, "{err}");
    Ok(())
}

/// With membership fixed, every datagram from one sender reaches the same
/// socket, and where flows are spread by a hash, as Linux and ruio's own
/// routing on macOS spread them, different senders reach different sockets.
#[test]
fn reuseport_keeps_a_senders_datagrams_on_one_core() -> io::Result<()> {
    use std::collections::HashMap;
    use std::sync::Mutex;

    const SENDERS_PER_CORE: usize = 16;
    let all = ruio::Cores::all()?;
    if all.count() < 2 {
        eprintln!("per-core UDP port sharing needs two distinct CPUs");
        return Ok(());
    }
    // Decide before starting workers: once one has bound, every peer must
    // reach the barrier. Never turn a failure to join a group into a skip.
    #[cfg(ruio_iocp)]
    if ruio::Runtime::new()?.block_on(async { first_shared_socket().map(|s| s.is_none()) })? {
        return Ok(());
    }
    let cores = ruio::Cores::cpus(all.cpu_list().iter().take(2).copied());
    let address = Mutex::new(SocketAddr::from(([127, 0, 0, 1], 0)));
    let barrier = ruio::sync::Barrier::new(cores.count());
    let counts = cores.run(|_| async {
        let (socket, addr) = {
            let mut addr = address.lock().unwrap();
            let socket = UdpSocket::bind_reuseport(*addr)?;
            if addr.port() == 0 {
                *addr = socket.local_addr()?;
            }
            (socket, *addr)
        };
        assert_eq!(socket.local_addr()?, addr);
        let senders = (0..SENDERS_PER_CORE)
            .map(|_| std::net::UdpSocket::bind("127.0.0.1:0"))
            .collect::<io::Result<Vec<_>>>()?;
        within(barrier.wait()).await;
        // Windows can steer loopback by sending CPU, so send from both
        // pinned cores and keep each sender on its CPU for both rounds.
        for round in [0, 1] {
            for sender in &senders {
                sender.send_to(&[round], addr)?;
            }
        }
        within(barrier.wait()).await;

        let mut flows = HashMap::new();
        loop {
            let recv = socket.recv_from(Vec::with_capacity(1));
            let (result, buf) = recv.timeout(Duration::from_millis(100)).await;
            match result {
                Ok((len, peer)) => {
                    assert_eq!(len, 1);
                    flows.entry(peer).or_insert([0; 2])[usize::from(buf[0])] += 1;
                }
                Err(err) if err.kind() == ErrorKind::TimedOut => break,
                Err(err) => return Err(err),
            }
        }
        // Windows spreads flows by its receive-side scaling, which can send
        // every flow from loopback to one socket: one machine sent 28 to 32
        // of the 32 to one, and all 32 in 5 runs of 12.
        #[cfg(not(ruio_iocp))]
        assert!(!flows.is_empty(), "a core received no datagrams");
        for (peer, rounds) in &flows {
            assert_eq!(*rounds, [1, 1], "split or missing datagrams from {peer}");
        }
        Ok(flows.len())
    })?;
    assert_eq!(
        counts.into_iter().sum::<io::Result<usize>>()?,
        cores.count() * SENDERS_PER_CORE
    );
    Ok(())
}

#[ruio::test]
async fn a_recv_stream_takes_datagram_after_datagram() -> io::Result<()> {
    let receiver = UdpSocket::bind("127.0.0.1:0")?;
    let sender = UdpSocket::bind("127.0.0.1:0")?;
    // Fewer buffers than datagrams: the pool runs dry and refills.
    let pool = BufPool::new(4, 64)?;
    for size in 1..=10 {
        let datagram = vec![size as u8; size];
        within(sender.send_to(datagram, receiver.local_addr()?))
            .await
            .0?;
    }
    let mut datagrams = receiver.recv_stream(&pool);
    for size in 1..=10 {
        let datagram = within(datagrams.next()).await.unwrap()?;
        assert_eq!(datagram.to_vec(), vec![size as u8; size]);
    }
    Ok(())
}

/// A socket that is not connected answers its senders from the stream of
/// its datagrams, taking those that have arrived together: each sender gets
/// its own datagrams back, in order, and only those.
#[ruio::test]
async fn a_recv_from_stream_answers_each_sender() -> io::Result<()> {
    let server = UdpSocket::bind("127.0.0.1:0")?;
    let addr = server.local_addr()?;
    let clients = [
        UdpSocket::bind("127.0.0.1:0")?,
        UdpSocket::bind("127.0.0.1:0")?,
    ];
    for round in 0..3 {
        for (index, client) in clients.iter().enumerate() {
            within(client.send_to(vec![index as u8, round], addr))
                .await
                .0?;
        }
    }
    let pool = BufPool::new(8, 2048)?;
    let mut datagrams = server.recv_from_stream(&pool)?;
    let mut answered = 0;
    while answered < 6 {
        let mut batch = vec![within(datagrams.next()).await.unwrap()?];
        while let Some(datagram) = datagrams.next_ready() {
            batch.push(datagram?);
        }
        for datagram in batch {
            assert!(!datagram.is_truncated());
            let (data, from) = datagram.into_parts();
            within(server.send_to(data, from)).await.0?;
            answered += 1;
        }
    }
    for (index, client) in clients.iter().enumerate() {
        for round in 0..3 {
            let (received, buf) = within(client.recv_from(Vec::with_capacity(8))).await;
            assert_eq!(received?, (2, addr));
            assert_eq!(buf, [index as u8, round]);
        }
    }
    assert_eq!(pool.available(), 8);
    assert!(!datagrams.is_ended());
    Ok(())
}

/// A datagram longer than its buffer has room for after the header and the
/// address is cut short, and says so; the next one comes whole.
#[ruio::test]
async fn a_recv_from_stream_cuts_short_what_its_buffers_cannot_hold() -> io::Result<()> {
    let receiver = UdpSocket::bind("127.0.0.1:0")?;
    let sender = UdpSocket::bind("127.0.0.1:0")?;
    // Of each buffer's 64 bytes, the header and an IPv4 address take 32.
    let pool = BufPool::new(4, 64)?;
    within(sender.send_to(vec![7; 33], receiver.local_addr()?))
        .await
        .0?;
    within(sender.send_to(vec![8; 32], receiver.local_addr()?))
        .await
        .0?;
    within(sender.send_to("", receiver.local_addr()?)).await.0?;
    let mut datagrams = receiver.recv_from_stream(&pool)?;
    let cut = within(datagrams.next()).await.unwrap()?;
    assert_eq!((&*cut, cut.is_truncated()), (&[7; 32][..], true));
    let whole = within(datagrams.next()).await.unwrap()?;
    assert_eq!((&*whole, whole.is_truncated()), (&[8; 32][..], false));
    assert_eq!(whole.from(), sender.local_addr()?);
    assert_eq!(whole.into_data().capacity(), 32);
    let empty = within(datagrams.next()).await.unwrap()?;
    assert!(empty.is_empty());
    assert!(!empty.is_truncated());
    assert_eq!(empty.from(), sender.local_addr()?);
    Ok(())
}

/// The header and an IPv4 address take 32 bytes of each buffer, and an
/// IPv6 one 48, which a pool's buffers must have more than.
#[ruio::test]
async fn a_recv_from_stream_needs_room_for_a_payload() -> io::Result<()> {
    let v4 = UdpSocket::bind("127.0.0.1:0")?;
    let small = BufPool::new(2, 32)?;
    let err = v4.recv_from_stream(&small).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    let pool = BufPool::new(2, 48)?;
    assert!(v4.recv_from_stream(&pool).is_ok());

    let Ok(v6) = UdpSocket::bind("[::1]:0") else {
        eprintln!("skipped: no IPv6 loopback address");
        return Ok(());
    };
    let err = v6.recv_from_stream(&pool).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    let sender = UdpSocket::bind("[::1]:0")?;
    within(sender.send_to("six", v6.local_addr()?)).await.0?;
    let pool = BufPool::new(2, 64)?;
    let mut datagrams = v6.recv_from_stream(&pool)?;
    let datagram = within(datagrams.next()).await.unwrap()?;
    assert_eq!(
        (&*datagram, datagram.from()),
        (&b"six"[..], sender.local_addr()?)
    );
    Ok(())
}
