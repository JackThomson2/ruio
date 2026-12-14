//! Helpers shared by the integration tests.

#![allow(dead_code)]

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

#[cfg(any(ruio_compat_ring, ruio_compat_generic))]
use ruio::buf::BufPool;
use ruio::net::{TcpListener, TcpStream};
#[cfg(ruio_compat_readiness)]
use ruio_compat::Adaptable;
use ruio_compat::Compat;
#[cfg(any(ruio_compat_ring, ruio_compat_generic))]
use ruio_compat::StreamSocket;

/// How long a test waits for anything before it is considered hung.
pub(crate) const PATIENCE: Duration = Duration::from_secs(10);

/// Waits for `future`, failing the test if it takes longer than
/// [`PATIENCE`].
pub(crate) async fn within<F: Future>(future: F) -> F::Output {
    ruio::time::timeout(PATIENCE, future)
        .await
        .expect("still waiting after PATIENCE")
}

/// Drive the fallback used by portable I/O until `test` returns or
/// unwinds. Only one test in a process may select a port or ring at once.
#[cfg(any(ruio_uring, ruio_iocp))]
pub(crate) fn with_foreign_io<T>(test: impl FnOnce() -> T) -> T {
    use std::sync::{Mutex, PoisonError, mpsc};

    static SETTING: Mutex<()> = Mutex::new(());
    let _exclusive = SETTING.lock().unwrap_or_else(PoisonError::into_inner);
    std::thread::scope(|scope| {
        let (publish, ready) = mpsc::channel();
        let (stop, stopped) = ruio::sync::oneshot::channel::<()>();
        scope.spawn(move || {
            ruio::Runtime::new().unwrap().block_on(async move {
                #[cfg(ruio_uring)]
                ruio::uring::set_foreign_ring(ruio::handle().ring());
                #[cfg(ruio_iocp)]
                ruio::io::set_foreign_handle_port().unwrap();
                if publish.send(()).is_ok() {
                    let _ = stopped.await;
                }
                #[cfg(ruio_uring)]
                ruio::uring::clear_foreign_ring();
                #[cfg(ruio_iocp)]
                ruio::io::clear_foreign_handle_port();
            });
        });
        ready
            .recv_timeout(PATIENCE)
            .expect("foreign I/O runtime started");
        let result = test();
        drop(stop);
        result
    })
}

/// The readiness engines' portable file uses blocking workers, not a
/// foreign engine.
#[cfg(any(ruio_epoll, ruio_kqueue))]
pub(crate) fn with_foreign_io<T>(test: impl FnOnce() -> T) -> T {
    test()
}

/// An ephemeral loopback port, without name resolution.
pub(crate) fn loopback() -> SocketAddr {
    ([127, 0, 0, 1], 0).into()
}

/// A connected pair of streams on the loopback interface, the client's and
/// the server's, made with what every engine's `net` has.
pub(crate) async fn connected() -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind(loopback())?;
    let addr = listener.local_addr()?;
    let client = ruio::spawn(TcpStream::connect(addr));
    let (server, _) = within(listener.accept()).await?;
    Ok((client.await.unwrap()?, server))
}

/// A connected pair of streams on the loopback interface: the client's and
/// the server's, the server's direct if `direct` is set.
#[cfg(ruio_uring)]
pub(crate) async fn pair(direct: bool) -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    listener.set_direct(direct);
    let addr = listener.local_addr()?;
    let client = ruio::spawn(TcpStream::connect(addr));
    let (server, _) = within(listener.accept()).await?;
    assert_eq!(server.is_direct(), direct);
    Ok((client.await.unwrap()?, server))
}

/// How an adapter under test reads.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Reads {
    /// Into a buffer of its own, this many bytes at a time.
    Buffer(usize),
    /// Into a pool of its own, of this many buffers of this many bytes.
    #[cfg(any(ruio_compat_ring, ruio_compat_generic))]
    Pool(u16, u32),
}

impl Reads {
    /// Adapts `stream` to read so.
    #[cfg(any(ruio_compat_ring, ruio_compat_generic))]
    pub(crate) fn adapt<S: StreamSocket>(self, stream: S) -> Compat<S> {
        match self {
            Reads::Buffer(capacity) => Compat::with_capacity(capacity, stream),
            Reads::Pool(count, size) => {
                let pool = BufPool::new(count, size).unwrap();
                Compat::with_pool(&pool, stream)
            }
        }
    }

    /// Adapts `stream` to read so.
    #[cfg(ruio_compat_readiness)]
    pub(crate) fn adapt<S: Adaptable>(self, stream: S) -> Compat<S> {
        let Reads::Buffer(capacity) = self;
        Compat::with_capacity(capacity, stream)
    }
}

/// `len` bytes that differ with `seed`, and repeat only every 251.
pub(crate) fn pattern(len: usize, seed: usize) -> Vec<u8> {
    (0..len).map(|index| ((index + seed) % 251) as u8).collect()
}
