//! Admission, cancellation and ordering of detached local socket writes.
#![cfg(any(ruio_epoll, ruio_kqueue))]

mod support;

use std::future::poll_fn;
use std::io::{self, ErrorKind, IoSlice};
use std::time::Duration;

use futures_util::FutureExt;
use ruio::io::AsyncRead;
use ruio::net::{PollStream, UnixStream};
use support::within;

#[ruio::test]
async fn a_borrowed_writer_and_close_do_not_overtake_a_detached_send() -> io::Result<()> {
    let (writer, reader) = UnixStream::pair()?;
    let mut writer = PollStream::new(writer);
    let pieces: Vec<_> = (0..160u8).map(|i| vec![i; 8192]).collect();
    let mut expected = pieces.concat();
    expected.push(b'!');
    within(writer.get_ref().write_behind(pieces)).await?;
    if writer.get_ref().try_flush().is_none() {
        assert_eq!(
            writer.shutdown_write().unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        // Dropping a flush cancels that waiter, not the admitted bytes.
        assert!(writer.get_ref().flush().now_or_never().is_none());
    }
    let reading = ruio::spawn(async move { reader.read_to_end(Vec::new()).await });
    let sent = within(poll_fn(|cx| {
        writer.poll_write_vectored(cx, &[IoSlice::new(b"!")])
    }))
    .await?;
    assert_eq!(sent, 1);
    within(poll_fn(|cx| writer.poll_shutdown_write(cx))).await?;
    let (read, bytes) = within(reading).await.unwrap();
    read?;
    assert!(bytes == expected);
    Ok(())
}

#[ruio::test]
async fn dropping_the_last_stream_preserves_its_unfinished_tail() -> io::Result<()> {
    let (writer, reader) = UnixStream::pair()?;
    let pieces: Vec<_> = (0..192u8).map(|i| vec![i; 8192]).collect();
    let expected = pieces.concat();
    within(writer.write_behind(pieces)).await?;
    drop(writer);
    let (read, bytes) = within(reader.read_to_end(Vec::new())).await;
    read?;
    assert!(bytes == expected, "EOF after the last admitted byte");
    Ok(())
}

#[test]
fn stopping_the_runtime_settles_an_admitted_send() -> io::Result<()> {
    let runtime = ruio::Runtime::new()?;
    let (writer, _peer) = runtime.block_on(async {
        let (writer, peer) = UnixStream::pair()?;
        writer.write_behind([vec![7; 8 << 20]]).await?;
        io::Result::Ok((writer, peer))
    })?;
    drop(runtime);
    let err = writer
        .try_flush()
        .expect("no task left to drive the send")
        .unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::ECANCELED));
    Ok(())
}

#[ruio::test]
async fn a_detached_timeout_is_sticky_but_does_not_poison_reads() -> io::Result<()> {
    let (writer, peer) = UnixStream::pair()?;
    let late = writer.write_all("late");
    let flush = writer.flush();
    peer.write_all("r").await.0?;
    // The peer never reads. The accepted send cannot fit in the socket.
    within(
        writer
            .write_behind([vec![7; 8 << 20]])
            .timeout(Duration::from_millis(20)),
    )
    .await?;
    assert_eq!(within(flush).await.unwrap_err().kind(), ErrorKind::TimedOut);
    let (result, buf) = within(late).await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
    assert_eq!(buf, "late");
    assert_eq!(
        writer.try_flush().unwrap().unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    let (read, bytes) = within(writer.read(Vec::with_capacity(1))).await;
    assert_eq!(read?, 1);
    assert_eq!(bytes, b"r");
    Ok(())
}
