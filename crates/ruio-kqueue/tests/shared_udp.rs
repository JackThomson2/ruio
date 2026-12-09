//! Native ingress and wakeup through the shared UDP router.
#![cfg(any(target_os = "macos", target_os = "ios", target_os = "watchos"))]

use std::io;
use std::mem::MaybeUninit;
use std::net::{SocketAddr, UdpSocket};
use std::os::fd::{AsFd, AsRawFd};

use ruio_engine::{Build, Engine};
use ruio_kqueue::{Builder, SharedUdp};

fn local_addr(member: &SharedUdp) -> SocketAddr {
    UdpSocket::from(member.socket().as_fd().try_clone_to_owned().unwrap())
        .local_addr()
        .unwrap()
}

fn readable(member: &SharedUdp, millis: libc::c_int) -> bool {
    let mut fd = libc::pollfd {
        fd: member.readable().as_fd().as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: fd describes one live poll entry.
    let n = unsafe { libc::poll(&mut fd, 1, millis) };
    assert!(n >= 0, "{}", io::Error::last_os_error());
    fd.revents & libc::POLLIN != 0
}

#[test]
fn empty_ingress_wakes_and_last_drop_releases_the_port() {
    let engine = Builder::new().build().unwrap();
    let _entered = engine.enter();
    let member = SharedUdp::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = local_addr(&member);
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    let from = sender.local_addr().unwrap();

    sender.send_to(&[], addr).unwrap();
    assert!(readable(&member, 5_000));
    member.peek().unwrap();
    assert_eq!(member.recv(&mut []).unwrap(), (0, from, false));
    assert!(!readable(&member, 0));

    sender.send_to(b"x", addr).unwrap();
    assert!(readable(&member, 5_000));
    assert_eq!(member.recv(&mut []).unwrap(), (0, from, true));
    assert!(!readable(&member, 0));

    // Ordinary binds must conflict while the real socket is alive; after
    // the last drop this must work without waiting for the worker to exit.
    assert_eq!(
        UdpSocket::bind(addr).unwrap_err().kind(),
        io::ErrorKind::AddrInUse
    );
    drop(member);
    UdpSocket::bind(addr).unwrap();
}

#[test]
fn connect_purges_old_peer_and_keeps_members_independent() {
    let first = Builder::new().build().unwrap();
    let entered = first.enter();
    let a = SharedUdp::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = local_addr(&a);
    let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
    let other = UdpSocket::bind("127.0.0.1:0").unwrap();
    other.send_to(b"old", addr).unwrap();
    assert!(readable(&a, 5_000));

    a.connect(peer.local_addr().unwrap()).unwrap();
    assert!(!readable(&a, 0));
    assert_eq!(a.peek().unwrap_err().kind(), io::ErrorKind::WouldBlock);

    drop(entered);
    let second = Builder::new().build().unwrap();
    let _entered = second.enter();
    let b = SharedUdp::bind(addr).unwrap();
    drop(first);
    peer.send_to(b"a", addr).unwrap();
    other.send_to(b"b", addr).unwrap();

    assert!(readable(&a, 5_000));
    assert!(readable(&b, 5_000));
    let mut dst = [MaybeUninit::uninit(); 1];
    assert_eq!(
        a.recv(&mut dst).unwrap(),
        (1, peer.local_addr().unwrap(), false)
    );
    assert_eq!(
        b.recv(&mut dst).unwrap(),
        (1, other.local_addr().unwrap(), false)
    );

    b.connect(other.local_addr().unwrap()).unwrap();
    drop(a);
    b.connect(peer.local_addr().unwrap()).unwrap();
    peer.send_to(b"c", addr).unwrap();
    assert!(readable(&b, 5_000));
    assert_eq!(
        b.recv(&mut dst).unwrap(),
        (1, peer.local_addr().unwrap(), false)
    );
}
