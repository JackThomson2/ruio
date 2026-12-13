//! Whole-buffer transfers on the local readiness streams.
#![cfg(any(ruio_epoll, ruio_kqueue))]

mod support;

use std::io::{self, ErrorKind};
use std::net::Shutdown;
use std::pin::Pin;
use std::time::Duration;

use futures_util::FutureExt;
use ruio::io::AsyncRead;
use ruio::net::UnixStream;
use support::within;

#[ruio::test]
async fn read_exact_timeout_keeps_the_prefix_and_releases_the_wait() -> io::Result<()> {
    let (writer, reader) = UnixStream::pair()?;
    writer.write_all("ab").await.0?;
    // An empty read must succeed without taking the queued bytes.
    reader
        .read_exact(Vec::new())
        .timeout(Duration::ZERO)
        .await
        .0?;

    let buf = Vec::with_capacity(4);
    let ptr = buf.as_ptr();
    let mut first = reader.read_exact(buf).timeout(Duration::from_millis(10));
    let (read, buf) = within(&mut first).await;
    assert_eq!(read.unwrap_err().kind(), ErrorKind::TimedOut);
    assert_eq!(buf.as_ptr(), ptr);
    assert_eq!(buf, b"ab");

    // A new read can wait before the completed future has been dropped.
    let mut next = reader.read_exact(vec![0; 2].into_boxed_slice());
    assert!(Pin::new(&mut next).now_or_never().is_none());
    drop(first);
    writer.write_all("cd").await.0?;
    let (read, buf) = within(next).await;
    read?;
    assert_eq!(&*buf, b"cd");
    Ok(())
}

#[ruio::test]
async fn read_exact_eof_keeps_progress_across_polls() -> io::Result<()> {
    let (writer, reader) = UnixStream::pair()?;
    writer.write_all("ab").await.0?;
    let mut read = reader.read_exact(Vec::with_capacity(8));
    assert!(Pin::new(&mut read).now_or_never().is_none());
    writer.write_all("cde").await.0?;
    writer.shutdown(Shutdown::Write).await?;

    let (read, buf) = within(read).await;
    assert_eq!(read.unwrap_err().kind(), ErrorKind::UnexpectedEof);
    assert_eq!(buf, b"abcde");
    Ok(())
}

#[ruio::test]
async fn write_all_vectored_keeps_order_across_batches_and_short_writes() -> io::Result<()> {
    let (writer, reader) = UnixStream::pair()?;
    // More empty fragments than fit in a batch, followed by enough data
    // to fill the socket and then continue on a writable notification.
    let mut bufs = vec![Vec::new(); 64];
    bufs.extend((0..128u8).flat_map(|byte| [Vec::new(), vec![byte; 8192]]));
    let expected = bufs.concat();
    let receive = ruio::spawn(async move { reader.read_to_end(Vec::new()).await });

    let (sent, bufs) = within(writer.write_all_vectored(bufs)).await;
    sent?;
    writer.shutdown(Shutdown::Write).await?;
    let (read, received) = within(receive).await.unwrap();
    read?;
    assert_eq!(received, expected);
    assert_eq!(bufs.concat(), expected);
    Ok(())
}
