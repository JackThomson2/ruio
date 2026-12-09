//! Creation, ownership and cancellation of ring-native descriptors.
#![cfg(target_os = "linux")]

mod support;

use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};

use ruio_sys as sys;
use ruio_uring::ops::{Accept, Bind, InstallFd, Listen, Pipe, Socket};
use ruio_uring::{Driver, Probe};

use support::{block_on, poll_once, settle};

#[test]
fn a_direct_listener_accepts_a_connection() {
    let probe = Probe::current().unwrap();
    if !probe.supports_opcode(sys::IORING_OP_BIND) || !probe.supports_opcode(sys::IORING_OP_LISTEN)
    {
        return;
    }
    let driver = Driver::new().unwrap();
    block_on(&driver, async {
        let listener = driver
            .op(Socket::new(libc::AF_INET, libc::SOCK_STREAM, 0).direct(&driver))
            .await
            .unwrap();
        assert!(listener.is_direct());
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let listener = driver.op(Bind::new(listener, addr)).await.unwrap();
        let listener = driver.op(Listen::new(listener, 16)).await.unwrap();

        // Install a plain descriptor only to discover the assigned port.
        let installed = driver.op(InstallFd::new(listener.fd())).await.unwrap();
        let addr = TcpListener::from(installed).local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (accepted, peer) = driver
            .op(Accept::new(listener.fd()).direct(&driver))
            .await
            .unwrap();
        assert!(accepted.is_direct());
        assert_eq!(peer.as_inet().unwrap(), client.local_addr().unwrap());
    });
}

#[test]
fn dropped_pipe_requests_release_both_slots() {
    if !Probe::current()
        .unwrap()
        .supports_opcode(sys::IORING_OP_PIPE)
    {
        return;
    }
    let driver = Driver::builder().files(2).build().unwrap();
    let pipe = || driver.op(Pipe::new(0).direct(&driver));

    // Drop once while queued and once after creation but before the result
    // was collected. The latter must release two live slots.
    for completed in [false, true] {
        let mut request = pipe();
        assert!(poll_once(&mut request).is_pending());
        if completed {
            settle(&driver);
            let full = block_on(&driver, pipe()).unwrap_err();
            assert_eq!(full.raw_os_error(), Some(libc::ENFILE));
        }
        drop(request);
        settle(&driver);
        let (read, write) = block_on(&driver, pipe()).unwrap();
        assert!(read.is_direct() && write.is_direct());
    }
}
