//! TCP streams handed from one runtime to another.
#![cfg(any(ruio_io, ruio_epoll))]

mod support;

use std::io::{self, Read as _, Write as _};
use std::net::TcpStream as StdTcpStream;
use std::pin::pin;

use futures_util::FutureExt;
use ruio::net::{TcpListener, TcpStream};
use support::{PATIENCE, within};

/// A connection accepted on one core moves to another, which serves it
/// after the source's write behind. On io_uring exercise direct sockets too.
#[test]
fn a_stream_moves_to_another_core() {
    let all = ruio::Cores::all().unwrap();
    // Two cores, sharing a CPU on a machine with one.
    let cores = ruio::Cores::cpus(all.cpu_list().iter().copied().cycle().take(2));
    let outputs = cores
        .run(|core| async move {
            // Core 1 serves what core 0 sends it, until the run ends.
            if core.index() != 0 {
                return Ok(());
            }
            #[cfg(ruio_uring)]
            let kinds = [false, true];
            #[cfg(not(ruio_uring))]
            let kinds = [false];
            for direct in kinds {
                let listener = TcpListener::bind("127.0.0.1:0")?;
                #[cfg(ruio_uring)]
                listener.set_direct(direct);
                let addr = listener.local_addr()?;
                let head: Vec<_> = (0..8 << 20)
                    .map(|i| ((i + usize::from(direct)) % 251) as u8)
                    .collect();
                let expected = [&head[..], b"tail"].concat();
                let client = ruio::spawn(async move {
                    let client = within(TcpStream::connect(addr)).await?;
                    let received = Vec::with_capacity(expected.len());
                    let (read, received) = within(client.read_exact(received)).await;
                    read?;
                    assert!(received == expected, "out of order");
                    within(client.write_all("ping")).await.0?;
                    let (read, echo) = within(client.read_exact(Vec::with_capacity(4))).await;
                    read?;
                    assert_eq!(echo, b"ping");
                    io::Result::Ok(())
                });
                let (server, _) = within(listener.accept()).await?;
                // Larger than the socket holds, so still in flight as the
                // stream is sent: it goes out before what the other core
                // writes.
                within(server.write_behind(vec![head])).await?;
                let sent = within(server.send_to(1)).await.map_err(|(err, _)| err)?;
                let served = ruio::handle_of(1).spawn_with(move || async move {
                    let stream = sent.receive();
                    #[cfg(ruio_uring)]
                    assert_eq!(stream.is_direct(), direct);
                    within(stream.write_all("tail")).await.0?;
                    let (read, buf) = within(stream.read_exact(Vec::with_capacity(4))).await;
                    read?;
                    within(stream.write_all(buf)).await.0?;
                    io::Result::Ok(ruio::core().unwrap().index())
                });
                client.await.unwrap()?;
                assert_eq!(within(served).await.unwrap()?, 1);
            }
            io::Result::Ok(())
        })
        .unwrap();
    for output in outputs {
        output.unwrap();
    }
}

async fn with_peer() -> io::Result<(TcpStream, StdTcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let peer = StdTcpStream::connect_timeout(&listener.local_addr()?, PATIENCE)?;
    peer.set_read_timeout(Some(PATIENCE))?;
    peer.set_write_timeout(Some(PATIENCE))?;
    let (stream, _) = within(listener.accept()).await?;
    Ok((stream, peer))
}

fn on_source<F, T>(main: impl Fn() -> F + Sync) -> io::Result<T>
where
    F: Future<Output = io::Result<T>>,
    T: Send,
{
    ruio::Cores::first(1)?.run(|_| main())?.pop().unwrap()
}

/// An immediate syscall could succeed on any thread; a pending read must
/// use the receiving runtime. The source no longer exists when the peer writes.
#[test]
fn received_stream_waits_after_the_source_runtime_is_gone() -> io::Result<()> {
    let (sent, mut peer, local, remote) = on_source(|| async {
        let (stream, peer) = with_peer().await?;
        let local = stream.local_addr().await?;
        let remote = stream.peer_addr().await?;
        stream.set_nodelay(true).await?;
        let sent = stream.send_to(0).await.map_err(|(err, _)| err)?;
        Ok((sent, peer, local, remote))
    })?;

    ruio::Runtime::new()?.block_on(async move {
        let stream = sent.receive();
        assert_eq!(stream.local_addr().await?, local);
        assert_eq!(stream.peer_addr().await?, remote);
        assert!(stream.nodelay().await?);
        let (armed, waiting) = ruio::sync::oneshot::channel();
        let reader = ruio::spawn(async move {
            let mut read = pin!(stream.read_exact(Vec::with_capacity(4)));
            assert!(read.as_mut().now_or_never().is_none());
            armed.send(()).unwrap();
            let (result, bytes) = read.await;
            result?;
            assert_eq!(bytes, b"wake");
            Ok(())
        });
        within(waiting).await.unwrap();
        peer.write_all(b"wake")?;
        // Time out the join, not the read: only its real waker can run it.
        within(reader).await.unwrap()
    })
}

#[test]
fn dropping_an_unreceived_stream_closes_its_socket() -> io::Result<()> {
    let (sent, mut peer) = on_source(|| async {
        let (stream, peer) = with_peer().await?;
        let sent = stream.send_to(0).await.map_err(|(err, _)| err)?;
        Ok((sent, peer))
    })?;
    drop(sent);
    assert_eq!(peer.read(&mut [0])?, 0);
    Ok(())
}

#[cfg(any(ruio_epoll, ruio_kqueue))]
#[test]
fn failed_handoff_returns_a_readable_stream_with_its_failed_write_gate() -> io::Result<()> {
    on_source(|| async {
        let (stream, mut peer) = with_peer().await?;
        peer.write_all(b"r")?;
        stream.shutdown(std::net::Shutdown::Write).await?;
        let failure = stream.write_behind([b"x".to_vec()]).await.unwrap_err();
        let (error, stream) = stream.send_to(0).await.unwrap_err();
        assert_eq!(error.raw_os_error(), failure.raw_os_error());
        assert_eq!(
            stream.flush().await.unwrap_err().raw_os_error(),
            failure.raw_os_error()
        );
        let (read, bytes) = within(stream.read(Vec::with_capacity(1))).await;
        assert_eq!(read?, 1);
        assert_eq!(bytes, b"r");
        Ok(())
    })
}
