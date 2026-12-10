//! End-to-end integration tests for the WASI Preview 2 (`wasi:io/poll`)
//! runtime, sockets, DNS, and filesystem facade (`ruio-wasip2`).
#![cfg(ruio_wasip2)]

use std::net::Shutdown;
use std::time::Duration;

use ruio::buf::BufPool;
use ruio::fs::{self, File};
use ruio::io::{AsyncRead, AsyncWrite};
use ruio::net::{TcpListener, TcpStream, UdpSocket, lookup_host};

#[ruio::test]
async fn tcp_loopback_echo_and_pooled_recv_stream() {
    let listener = match TcpListener::bind("127.0.0.1:0") {
        Ok(l) => l,
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
            // Test runner did not grant `-S inherit-network`; skip socket tests.
            return;
        }
        Err(err) => panic!("bind failed: {err}"),
    };
    let addr = listener.local_addr().unwrap();

    let server = ruio::spawn(async move {
        let (stream, peer) = listener.accept().await.unwrap();
        assert!(peer.ip().is_loopback());
        let pool = BufPool::new(8, 256).unwrap();
        let mut recv = stream.recv_stream(&pool);
        while let Some(chunk) = recv.next().await {
            let data = chunk.unwrap().to_vec();
            let (res, _) = stream.write_all(data).await;
            res.unwrap();
        }
        stream.shutdown(Shutdown::Write).await.unwrap();
    });

    let client = TcpStream::connect(addr).await.unwrap();
    assert_eq!(client.peer_addr().await.unwrap(), addr);
    let payload = b"hello from ruio on wasm32-wasip2!".to_vec();
    let (res, _) = client.write_all(payload.clone()).await;
    res.unwrap();
    client.shutdown(Shutdown::Write).await.unwrap();

    let (res, echoed) = client.read_to_end(Vec::new()).await;
    assert_eq!(res.unwrap(), payload.len());
    assert_eq!(echoed, payload);
    server.await.unwrap();
}

#[ruio::test]
async fn udp_loopback_send_and_recv() {
    let server = match UdpSocket::bind("127.0.0.1:0") {
        Ok(s) => s,
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("udp bind failed: {err}"),
    };
    let server_addr = server.local_addr().unwrap();
    let client = UdpSocket::bind("127.0.0.1:0").unwrap();

    let echo = ruio::spawn(async move {
        let (res, buf) = server.recv_from(Vec::with_capacity(64)).await;
        let (n, from) = res.unwrap();
        assert_eq!(&buf[..n], b"ping");
        let (res, _) = server.send_to(b"pong".to_vec(), from).await;
        assert_eq!(res.unwrap(), 4);
    });

    client.connect(server_addr).await.unwrap();
    let (res, _) = client.send(b"ping".to_vec()).await;
    assert_eq!(res.unwrap(), 4);
    let (res, reply) = client.recv(Vec::with_capacity(64)).await;
    assert_eq!(res.unwrap(), 4);
    assert_eq!(&reply, b"pong");
    echo.await.unwrap();
}

#[ruio::test]
async fn async_dns_lookup_resolves_localhost() {
    match lookup_host("localhost:8080").await {
        Ok(addrs) => {
            assert!(!addrs.is_empty());
            assert!(
                addrs
                    .iter()
                    .all(|a| a.port() == 8080 && a.ip().is_loopback())
            );
        }
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {}
        Err(err) => panic!("lookup_host failed: {err}"),
    }
}

#[ruio::test]
async fn custom_pollable_wait_and_timers() {
    let pollable = ruio_wasip2::wasip2::clocks::monotonic_clock::subscribe_duration(
        Duration::from_millis(15).as_nanos() as u64,
    );
    let started = ruio::time::Instant::now();
    ruio::io::wait(pollable).await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(10));
}

#[ruio::test]
async fn file_io_and_copy_work_on_wasip2() {
    if fs::metadata("/tmp").await.is_err() {
        return;
    }
    let src_path = "/tmp/ruio_wasip2_test_src.bin";
    let dst_path = "/tmp/ruio_wasip2_test_dst.bin";
    let _ = fs::remove_file(src_path).await;
    let _ = fs::remove_file(dst_path).await;

    let file = File::create(src_path).await.unwrap();
    let (res, _) = file.write_all(b"hello from wasip2!".to_vec()).await;
    res.unwrap();
    let (res, _) = file.write_at(b"WASIP2".to_vec(), 11).await;
    assert_eq!(res.unwrap(), 6);
    drop(file);

    let reader = File::open(src_path).await.unwrap();
    let (res, buf) = reader.read_at(Vec::with_capacity(6), 11).await;
    assert_eq!(res.unwrap(), 6);
    assert_eq!(&buf, b"WASIP2");

    let writer = File::create(dst_path).await.unwrap();
    let copied = ruio::io::copy(&reader, &writer).await.unwrap();
    assert_eq!(copied, 18);
    drop(reader);
    drop(writer);

    assert_eq!(fs::read(dst_path).await.unwrap(), b"hello from WASIP2!");
    fs::remove_file(src_path).await.unwrap();
    fs::remove_file(dst_path).await.unwrap();
}

#[ruio::test(cores = "all")]
async fn macro_cores_all_works_on_wasip2() {
    assert_eq!(ruio::core_count(), 1);
    let out = ruio::spawn_on(0, async { 123u32 }).await.unwrap();
    assert_eq!(out, 123);
}
