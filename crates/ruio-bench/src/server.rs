//! The echo servers: each sends back whatever its connections send, on one
//! thread.

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::os::fd::AsRawFd;
use std::str::FromStr;
use std::time::Duration;

use ruio::buf::BufPool;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::sys;

/// The size of the buffers every server receives into.
pub(crate) const BUFFER_SIZE: u32 = 16 << 10;

/// An echo server implementation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Server {
    /// ruio: a multishot accept, and per connection a multishot receive
    /// into a shared pool; whatever has arrived goes back out with one
    /// vectored send, written behind.
    Ruio,
    /// The same, with the connections as direct descriptors.
    RuioDirect,
    /// tokio's current-thread runtime, the single-threaded equal of a ruio
    /// runtime: an accept loop, and per connection a task that reads into
    /// a buffer of its own and writes back what it read.
    Tokio,
}

impl Server {
    /// Every server, in the order they are run and reported in.
    pub(crate) const ALL: &[Server] = &[Server::Tokio, Server::Ruio, Server::RuioDirect];

    /// What the server goes by, on the command line and in the tables.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Server::Ruio => "ruio",
            Server::RuioDirect => "ruio-direct",
            Server::Tokio => "tokio",
        }
    }
}

/// The one of `all` that `name_of` gives `name`, or an error that names
/// them all.
pub(crate) fn named<S: Copy>(
    all: &[S],
    name_of: fn(S) -> &'static str,
    name: &str,
) -> Result<S, String> {
    let found = all.iter().copied().find(|&server| name_of(server) == name);
    found.ok_or_else(|| {
        let names: Vec<_> = all.iter().map(|&server| name_of(server)).collect();
        format!("unknown server {name:?}; try {}", names.join(", "))
    })
}

impl FromStr for Server {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, String> {
        named(Self::ALL, Self::name, name)
    }
}

impl fmt::Display for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Runs `server` on `addr` until the process is killed. `buffers` sizes
/// ruio's pool; tokio's connections have a buffer each. `spin` is how long
/// a ruio runtime polls before it parks (see
/// [`ruio::Builder::spin`]); tokio's parks at once.
pub(crate) fn run(
    server: Server,
    addr: SocketAddr,
    buffers: u16,
    spin: Duration,
    zc_min_bytes: Option<NonZeroUsize>,
) -> io::Result<()> {
    let direct = match server {
        Server::Ruio => false,
        Server::RuioDirect => true,
        Server::Tokio => return tokio(addr),
    };
    ruio(addr, buffers, spin, direct, zc_min_bytes)
}

fn ruio(
    addr: SocketAddr,
    buffers: u16,
    spin: Duration,
    direct: bool,
    zc_min_bytes: Option<NonZeroUsize>,
) -> io::Result<()> {
    let mut builder = ruio::Runtime::builder().entries(4096).spin(spin);
    if direct {
        builder = builder.files(1 << 16);
    }
    builder.build()?.block_on(async move {
        let listener = ruio::net::TcpListener::bind(addr)?;
        sys::set_nodelay(listener.as_raw_fd())?;
        listener.set_direct(direct);
        let pool = BufPool::new(buffers, BUFFER_SIZE)?;
        serve_ruio(listener, pool, zc_min_bytes).await;
        Ok(())
    })
}

/// ruio's server, on `listener`, with `pool` to receive into.
pub(crate) async fn serve_ruio(
    listener: ruio::net::TcpListener,
    pool: BufPool,
    zc_min_bytes: Option<NonZeroUsize>,
) {
    let mut incoming = listener.incoming();
    while let Some(stream) = incoming.next().await {
        let stream = match stream {
            Ok(stream) => stream,
            Err(err) => {
                eprintln!("ruio echo server: accept failed: {err}");
                continue;
            }
        };
        let pool = pool.clone();
        let _detached = ruio::spawn(async move {
            let mut received = stream.recv_stream(&pool);
            while let Some(Ok(mut data)) = received.next().await {
                while let Some(Ok(more)) = received.next_ready() {
                    data.append(more);
                }
                let write = if zc_min_bytes.is_some_and(|min| data.len() >= min.get()) {
                    stream.write_behind_zc(data)
                } else {
                    stream.write_behind(data)
                };
                if let Err(err) = write.await {
                    eprintln!("ruio echo server: write failed: {err}");
                    break;
                }
            }
        });
    }
}

fn tokio(addr: SocketAddr) -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()?;
    runtime.block_on(async move {
        serve_tokio(sys::tokio_listener(addr)?).await;
        Ok(())
    })
}

/// tokio's server, on `listener`: it never returns.
pub(crate) async fn serve_tokio(listener: tokio::net::TcpListener) {
    loop {
        let mut stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(err) => {
                eprintln!("tokio echo server: accept failed: {err}");
                continue;
            }
        };
        tokio::spawn(async move {
            let mut buf = vec![0; BUFFER_SIZE as usize];
            loop {
                match stream.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(read) => {
                        if stream.write_all(&buf[..read]).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });
    }
}
