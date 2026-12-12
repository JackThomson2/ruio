//! Include the runtime, file engine and loopback transport in each sample.
use std::io::{self, Write};

use super::{compare, irregular, read_ruio, read_tokio};

// Use the same synchronous peer on its own thread for both receivers.
fn loopback<T>(
    addr: std::net::SocketAddr,
    data: &[u8],
    read: impl FnOnce() -> io::Result<T>,
) -> io::Result<T> {
    let mut peer = std::net::TcpStream::connect(addr)?;
    std::thread::scope(|scope| {
        let writer = scope.spawn(move || peer.write_all(data));
        let result = read();
        writer.join().unwrap()?;
        result
    })
}

pub(super) fn measure() -> io::Result<()> {
    let ruio = ruio::Runtime::new()?;
    let tokio = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (data, records) = irregular(true);
    let expected = (records, data.len());
    println!("Reference: Tokio, mixed UTF-8, 1-256 B lines");
    let path = std::env::temp_dir().join(format!("ruio-buffered-{}", std::process::id()));
    let mut file = std::fs::File::create_new(&path)?;
    file.write_all(&data)?;
    drop(file);
    compare(
        "cached file read_line",
        records,
        expected,
        || {
            ruio.block_on(async { read_ruio::<false>(ruio::fs::File::open(&path).await?).await })
                .unwrap()
        },
        || {
            tokio
                .block_on(async { read_tokio(tokio::fs::File::open(&path).await?).await })
                .unwrap()
        },
    );
    std::fs::remove_file(&path)?;
    let listener = ruio.block_on(async { ruio::net::TcpListener::bind("127.0.0.1:0") })?;
    let addr = listener.local_addr()?;
    let other = tokio.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let other_addr = other.local_addr()?;
    compare(
        "TCP read_line",
        records,
        expected,
        || {
            loopback(addr, &data, || {
                ruio.block_on(async {
                    let (rx, _) = listener.accept().await?;
                    read_ruio::<false>(rx).await
                })
            })
            .unwrap()
        },
        || {
            loopback(other_addr, &data, || {
                tokio.block_on(async {
                    let (rx, _) = other.accept().await?;
                    read_tokio(rx).await
                })
            })
            .unwrap()
        },
    );
    Ok(())
}
