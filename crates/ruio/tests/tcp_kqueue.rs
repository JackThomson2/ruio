//! Local TCP address resolution and shared listeners on macOS.
#![cfg(ruio_kqueue)]

mod support;

use std::io::{self, ErrorKind};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::mpsc;
use std::thread;
use std::time::Instant;

use futures_util::future::try_join;
use ruio::net::{TcpListener, TcpStream, ToSocketAddrs, portable};
use socket2::{Domain, Socket, Type};
use support::{PATIENCE, within};

async fn accepts(listener: &TcpListener, addr: impl ToSocketAddrs) -> io::Result<()> {
    let ((server, peer), client) =
        within(try_join(listener.accept(), TcpStream::connect(addr))).await?;
    assert_eq!(peer, client.local_addr().await?);
    assert_eq!(client.peer_addr().await?, server.local_addr().await?);
    Ok(())
}

#[ruio::test]
async fn either_kqueue_accepts_while_the_other_listener_is_idle() -> io::Result<()> {
    let a = TcpListener::bind_reuseport("127.0.0.1:0")?;
    let addr = a.local_addr()?;
    let (ready, bound) = mpsc::channel();
    let (turn, wait_turn) = mpsc::channel();
    let second = thread::spawn(move || {
        ruio::Runtime::new()?.block_on(async {
            let b = TcpListener::bind_reuseport(addr)?;
            ready.send(()).map_err(io::Error::other)?;
            // Stay bound but do not accept until A has accepted.
            wait_turn.recv_timeout(PATIENCE).map_err(io::Error::other)?;
            accepts(&b, addr).await
        })
    });

    bound.recv_timeout(PATIENCE).map_err(io::Error::other)?;
    accepts(&a, addr).await?;
    turn.send(()).map_err(io::Error::other)?;
    let second = second.join().unwrap();
    drop(a);
    second
}

#[ruio::test]
async fn shared_binds_are_fresh_at_port_zero_and_hold_the_port_until_last_drop() -> io::Result<()> {
    let a = TcpListener::bind_reuseport("127.0.0.1:0")?;
    let other = TcpListener::bind_reuseport("127.0.0.1:0")?;
    let addr = a.local_addr()?;
    assert_ne!(addr, other.local_addr()?);
    let b = TcpListener::bind_reuseport(addr)?;
    assert_eq!(addr, b.local_addr()?);

    drop(a);
    // The surviving listener must still be discoverable by later binds.
    let c = TcpListener::bind_reuseport(addr)?;
    assert_eq!(addr, c.local_addr()?);
    drop(c);
    let err = TcpListener::bind(addr).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::AddrInUse);
    drop(b);

    let ordinary = TcpListener::bind(addr)?;
    let err = TcpListener::bind_reuseport(addr).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::AddrInUse);
    drop(ordinary);

    let rebound = TcpListener::bind_reuseport(addr)?;
    assert_eq!(addr, rebound.local_addr()?);
    Ok(())
}

#[ruio::test]
async fn bind_and_connect_try_addresses_in_order() -> io::Result<()> {
    let occupied = TcpListener::bind("127.0.0.1:0")?;
    let occupied_addr = occupied.local_addr()?;
    let ephemeral = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let listener = TcpListener::bind(&[occupied_addr, ephemeral][..])?;
    let addr = listener.local_addr()?;
    assert_ne!(addr, occupied_addr);
    let shared = TcpListener::bind_reuseport(&[occupied_addr, ephemeral][..])?;
    assert_ne!(shared.local_addr()?, occupied_addr);

    // A port bound without listening refuses connects and cannot be taken
    // by another test. Both addresses after it are reachable.
    let reserved = Socket::new(Domain::IPV4, Type::STREAM, None)?;
    reserved.bind(&ephemeral.into())?;
    let refused = reserved.local_addr()?.as_socket().unwrap();
    let client = within(TcpStream::connect(&[refused, addr, occupied_addr][..])).await?;
    assert_eq!(client.peer_addr().await?, addr);
    let (_, peer) = within(listener.accept()).await?;
    assert_eq!(peer, client.local_addr().await?);

    let none: &[SocketAddr] = &[];
    assert_eq!(
        TcpListener::bind(none).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        TcpListener::bind_reuseport(none).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        TcpStream::connect(none).await.unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    Ok(())
}

/// An address that does not answer, as one of TEST-NET-1 (RFC 5737) goes
/// unanswered where a route sends it anywhere, holds the connection up for
/// Happy Eyeballs' attempt delay rather than the kernel's connect timeout,
/// over a minute.
#[ruio::test]
async fn an_unanswered_address_holds_up_a_connect_briefly() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let unanswered = SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), 9));
    let started = Instant::now();
    let client = within(TcpStream::connect(&[unanswered, addr][..])).await?;
    assert_eq!(client.peer_addr().await?, addr);
    let portable = within(portable::TcpStream::connect(&[unanswered, addr][..])).await?;
    assert_eq!(portable.peer_addr()?, addr);
    assert!(started.elapsed() < PATIENCE / 2, "{:?}", started.elapsed());
    Ok(())
}

#[ruio::test]
async fn local_tcp_resolves_host_names() -> io::Result<()> {
    let listener = TcpListener::bind(("localhost", 0))?;
    let addr = listener.local_addr()?;
    assert!(addr.ip().is_loopback());
    accepts(&listener, ("localhost", addr.port())).await
}
