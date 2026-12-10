//! Integration tests for `ruio-compat` on WASI Preview 2 (`Compat` with
//! `tokio::io`, `futures-io`, and Hyper HTTP/1.1 with `Executor` + `Timer`).
#![cfg(all(
    feature = "tokio",
    feature = "futures-io",
    feature = "hyper",
    ruio_wasip2
))]

use std::convert::Infallible;

use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Bytes;
use hyper::client::conn::http1 as client_http1;
use hyper::server::conn::http1 as server_http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use ruio::buf::BufPool;
use ruio::net::{TcpListener, TcpStream};
use ruio_compat::{Compat, Timer};

#[ruio::test]
async fn compat_tokio_and_futures_io_echo_on_wasip2() {
    let listener = match TcpListener::bind("127.0.0.1:0") {
        Ok(l) => l,
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("bind failed: {err}"),
    };
    let addr = listener.local_addr().unwrap();

    let server = ruio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let pool = BufPool::new(4, 256).unwrap();
        let mut compat = Compat::with_pool(&pool, stream);
        let mut buf = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut compat, &mut buf)
            .await
            .unwrap();
        tokio::io::AsyncWriteExt::write_all(&mut compat, &buf)
            .await
            .unwrap();
        tokio::io::AsyncWriteExt::shutdown(&mut compat)
            .await
            .unwrap();
    });

    let stream = TcpStream::connect(addr).await.unwrap();
    let mut compat = Compat::new(stream);
    futures_util::AsyncWriteExt::write_all(&mut compat, b"compat over wasip2")
        .await
        .unwrap();
    futures_util::AsyncWriteExt::close(&mut compat)
        .await
        .unwrap();
    let mut reply = Vec::new();
    futures_util::AsyncReadExt::read_to_end(&mut compat, &mut reply)
        .await
        .unwrap();
    assert_eq!(reply, b"compat over wasip2");
    server.await.unwrap();
}

#[ruio::test]
async fn hyper_http1_roundtrip_on_wasip2() {
    let listener = match TcpListener::bind("127.0.0.1:0") {
        Ok(l) => l,
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("bind failed: {err}"),
    };
    let addr = listener.local_addr().unwrap();

    let server = ruio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        server_http1::Builder::new()
            .timer(Timer::new())
            .serve_connection(
                Compat::new(stream),
                service_fn(|_req: Request<hyper::body::Incoming>| async {
                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(
                        b"hello hyper on wasip2",
                    ))))
                }),
            )
            .await
            .unwrap();
    });

    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = client_http1::handshake(Compat::new(stream)).await.unwrap();
    let driver = ruio::spawn(async move {
        conn.await.unwrap();
    });

    let req = Request::builder()
        .uri("/")
        .header("host", "localhost")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"hello hyper on wasip2");
    drop(sender);
    driver.await.unwrap();
    server.await.unwrap();
}
