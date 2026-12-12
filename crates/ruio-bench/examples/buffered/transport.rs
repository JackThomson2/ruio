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

// One peer sends and receives concurrently so flow control cannot
// deadlock a payload larger than the socket queues.
fn echo(
    rt: &ruio::Runtime,
    listener: &ruio::net::TcpListener,
    data: &[u8],
    pooled: bool,
) -> io::Result<Vec<u8>> {
    use std::io::Read;
    let mut peer = std::net::TcpStream::connect(listener.local_addr()?)?;
    let mut rx = peer.try_clone()?;
    std::thread::scope(|scope| {
        let send = scope.spawn(move || {
            peer.write_all(data)?;
            peer.shutdown(std::net::Shutdown::Write)
        });
        let receive = scope.spawn(move || {
            let mut out = Vec::with_capacity(data.len());
            rx.read_to_end(&mut out)?;
            Ok(out)
        });
        rt.block_on(async {
            let (socket, _) = listener.accept().await?;
            if pooled {
                let pool = ruio::buf::BufPool::new(2, super::CAP as u32)?;
                let mut input = socket.recv_stream(&pool);
                while let Some(chunk) = input.next().await {
                    socket.write_behind(chunk?).await?;
                }
                socket.flush().await?;
            } else {
                let mut reader = ruio::io::BufReader::new(&socket);
                let mut writer = ruio::io::BufWriter::new(&socket);
                loop {
                    let bytes = reader.fill_buf().await?;
                    let n = bytes.len();
                    if n == 0 {
                        break;
                    }
                    writer.write_bytes(bytes).await?;
                    reader.consume(n);
                }
                writer.flush().await?;
            }
            Ok::<_, io::Error>(())
        })?;
        send.join().unwrap()?;
        receive.join().unwrap()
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
    println!("Reference: ruio single-line reader, then ruio buffered echo");
    let read = |batch| {
        loopback(addr, &data, || {
            ruio.block_on(async {
                let (rx, _) = listener.accept().await?;
                if batch {
                    super::batches(rx).await
                } else {
                    read_ruio::<false>(rx).await
                }
            })
        })
        .unwrap()
    };
    compare(
        "TCP batch vs read_line",
        records,
        expected,
        || read(true),
        || read(false),
    );
    compare(
        "TCP pooled vs buffered echo",
        records,
        data.clone(),
        || echo(&ruio, &listener, &data, true).unwrap(),
        || echo(&ruio, &listener, &data, false).unwrap(),
    );
    Ok(())
}
