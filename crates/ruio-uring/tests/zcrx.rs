//! The live registration test reserves a hardware queue. Run it explicitly
//! with `RUIO_ZCRX_IFINDEX` and `RUIO_ZCRX_QUEUE` naming a prepared queue.
#![cfg(target_os = "linux")]

mod support;

use std::io::Write;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::fd::OwnedFd;

use ruio_uring::{Descriptor, Driver, ZcRxConfig};

#[test]
fn a_normal_ring_does_not_claim_to_receive_zero_copy() {
    let driver = Driver::new().unwrap();
    let fd = std::fs::File::open("/dev/null").unwrap();
    assert_eq!(
        driver
            .recv_zc(Descriptor::Plain(fd.into()))
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::Unsupported
    );
}

#[test]
#[ignore = "requires CAP_NET_ADMIN and an explicitly reserved NIC queue"]
fn receive_with_a_registered_queue_and_keep_data_past_eof() {
    let number = |key| std::env::var(key).unwrap().parse().unwrap();
    let driver = Driver::builder()
        .zc_rx(ZcRxConfig {
            if_index: number("RUIO_ZCRX_IFINDEX"),
            rx_queue: number("RUIO_ZCRX_QUEUE"),
            area_bytes: 1 << 20,
            refill_entries: 256,
        })
        .build()
        .unwrap();
    // Loopback exercises the kernel's copy fallback on the registered area.
    // It checks the ABI and lifetime, not whether a NIC used DMA.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = OwnedFd::from(listener.accept().unwrap().0);
    let mut rx = driver.recv_zc(socket.into()).unwrap();
    client.write_all(b"payload").unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    let chunks = support::block_on(&driver, async {
        let mut chunks = Vec::new();
        while let Some(chunk) = rx.next().await {
            chunks.push(chunk.unwrap());
        }
        chunks
    });
    drop(rx);
    drop(driver);
    assert_eq!(
        chunks
            .iter()
            .flat_map(|chunk| chunk.iter().copied())
            .collect::<Vec<_>>(),
        b"payload"
    );
}
