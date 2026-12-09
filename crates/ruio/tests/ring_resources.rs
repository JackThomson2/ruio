//! Native listener setup and pipe transfers through the public API.
#![cfg(ruio_uring)]

mod support;

use std::io::{self, Read as _, Write as _};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::os::fd::AsRawFd;

use ruio::io::pipe_ring;
use ruio::net::TcpListener;
use ruio::uring::{Descriptor, Probe, ops, sys};

use support::within;

#[ruio::test]
async fn a_ring_bound_tcp_listener_accepts_a_connection() {
    let probe = Probe::current().unwrap();
    let supported =
        probe.supports_opcode(sys::IORING_OP_BIND) && probe.supports_opcode(sys::IORING_OP_LISTEN);
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let listener = TcpListener::bind_ring(addr, 16).await;
    if !supported {
        assert_eq!(listener.unwrap_err().kind(), io::ErrorKind::Unsupported);
        return;
    }

    let listener = listener.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (_, peer) = within(listener.accept()).await.unwrap();
    assert_eq!(peer, client.local_addr().unwrap());
}

#[ruio::test]
async fn ring_pipes_carry_spliced_bytes() {
    const DATA: &[u8] = b"splice through a ring-created pipe";
    let supported = Probe::current()
        .unwrap()
        .supports_opcode(sys::IORING_OP_PIPE);
    let driver = ruio::driver();
    for direct in [false, true] {
        let pipe = pipe_ring(0, direct).await;
        if !supported {
            assert_eq!(pipe.unwrap_err().kind(), io::ErrorKind::Unsupported);
            continue;
        }
        let (read, write) = pipe.unwrap();
        for end in [&read, &write] {
            assert_eq!(end.is_direct(), direct);
            if let Descriptor::Plain(fd) = end {
                // SAFETY: F_GETFD only reads the open descriptor's flags.
                let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) };
                assert_eq!(flags, libc::FD_CLOEXEC);
            }
        }

        let (input, mut source) = io::pipe().unwrap();
        let (mut output, sink) = io::pipe().unwrap();
        source.write_all(DATA).unwrap();
        let len = DATA.len() as u32;
        for (from, to) in [
            (input.as_raw_fd().into(), write.fd()),
            (read.fd(), sink.as_raw_fd().into()),
        ] {
            let op = ops::Splice::new(from, to, len).flags(libc::SPLICE_F_NONBLOCK);
            assert_eq!(within(driver.op(op)).await.unwrap(), len);
        }
        drop(sink);
        let mut bytes = Vec::new();
        output.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, DATA);
    }
}
