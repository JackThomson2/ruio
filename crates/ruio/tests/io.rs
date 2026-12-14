//! The owned-buffer read and write traits, and what is built on them, as
//! offered on io_uring, epoll, kqueue and the I/O completion port.

#![cfg(any(ruio_io, ruio_epoll))]

mod support;

use std::cell::{Cell, RefCell};
use std::future::{Future, ready};
use std::io::{self, ErrorKind};
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use ruio::buf::{BufResult, IoBuf, IoBufMut};
use ruio::fs::{File, OpenOptions};
use ruio::io::{AsyncRead, AsyncWrite, BufReader, BufStream, BufWriter, copy};
#[cfg(unix)]
use ruio::net::UnixStream;
use ruio::net::{TcpListener, TcpStream};

use support::within;

/// A connected pair of TCP streams on the loopback interface.
async fn tcp_pair() -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let client = ruio::spawn(TcpStream::connect(addr));
    let (server, _) = within(listener.accept()).await?;
    Ok((client.await.unwrap()?, server))
}

/// A directory of the test's own, removed when dropped.
struct Scratch(std::path::PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("ruio-io-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self, name: &str) -> std::path::PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Bytes that repeat with a long period, so a copy that drops or reorders
/// a chunk shows.
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// A reader of a vector, in pieces of at most `chunk` bytes, with a boxed
/// future: a reader outside the crate, and short reads on demand.
struct Pieces {
    data: Vec<u8>,
    pos: Cell<usize>,
    chunk: usize,
    reads: Cell<usize>,
}

impl Pieces {
    fn new(data: Vec<u8>, chunk: usize) -> Self {
        Self {
            data,
            pos: Cell::new(0),
            chunk,
            reads: Cell::new(0),
        }
    }
}

impl AsyncRead for Pieces {
    type Read<'a, B: IoBufMut> = Pin<Box<dyn Future<Output = BufResult<usize, B>> + 'a>>;

    fn read<B: IoBufMut>(&self, mut buf: B) -> Self::Read<'_, B> {
        self.reads.set(self.reads.get() + 1);
        let pos = self.pos.get();
        let len = (self.data.len() - pos)
            .min(self.chunk)
            .min(buf.bytes_total());
        // SAFETY: the buffer has room for `bytes_total` bytes, of which `len`
        // are written here from the data, which has that many from `pos`.
        unsafe {
            buf.stable_mut_ptr()
                .copy_from_nonoverlapping(self.data[pos..].as_ptr(), len);
        }
        // SAFETY: the first `len` bytes were just written.
        unsafe { buf.set_init(len) };
        self.pos.set(pos + len);
        Box::pin(ready((Ok(len), buf)))
    }
}

/// A writer that keeps what it is given, taking at most `chunk` bytes a
/// write.
struct Sink {
    data: RefCell<Vec<u8>>,
    chunk: usize,
    writes: Cell<usize>,
}

impl Sink {
    fn new(chunk: usize) -> Self {
        Self {
            data: RefCell::new(Vec::new()),
            chunk,
            writes: Cell::new(0),
        }
    }
}

impl AsyncWrite for Sink {
    type Write<'a, B: IoBuf> = std::future::Ready<BufResult<usize, B>>;

    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        self.writes.set(self.writes.get() + 1);
        let len = buf.bytes_init().min(self.chunk);
        // SAFETY: the buffer's first `bytes_init` bytes are initialized.
        let bytes = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), len) };
        self.data.borrow_mut().extend_from_slice(bytes);
        ready((Ok(len), buf))
    }
}

/// Fills `buf` through the trait, however many reads it takes.
async fn fill<R: AsyncRead>(reader: &R, buf: Vec<u8>) -> BufResult<(), Vec<u8>> {
    reader.read_exact(buf).await
}

/// Writes all of `buf` through the trait, however many writes it takes.
async fn drain<W: AsyncWrite, B: IoBuf>(writer: &W, buf: B) -> BufResult<(), B> {
    writer.write_all(buf).await
}

#[test]
fn buffered_reads_share_the_window_and_bypass_it_when_empty() {
    futures_executor::block_on(async {
        let data = pattern(32);
        let mut reader = BufReader::with_capacity(8, Pieces::new(data.clone(), 32));
        let (empty, _) = reader.read(Vec::new()).await;
        assert_eq!(empty.unwrap(), 0);
        assert_eq!(reader.get_ref().reads.get(), 0);

        let (read, buf) = fill(&reader, Vec::with_capacity(3)).await;
        read.unwrap();
        assert_eq!(buf, &data[..3]);
        assert_eq!(reader.fill_buf().await.unwrap(), &data[3..8]);
        reader.consume(2);
        let (read, buf) = reader.read(Vec::with_capacity(16)).await;
        assert_eq!(read.unwrap(), 3);
        assert_eq!(buf, &data[5..8]);
        assert_eq!(reader.get_ref().reads.get(), 1);

        let (read, buf) = reader.read(buf).await;
        assert_eq!(read.unwrap(), 16);
        assert_eq!(buf, &data[8..24]);
        assert_eq!(reader.get_ref().reads.get(), 2);
        assert_eq!(reader.fill_buf().await.unwrap(), &data[24..]);
        reader.consume(usize::MAX);
        assert!(reader.fill_buf().await.unwrap().is_empty());
    });
}

#[test]
fn buffered_lines_validate_whole_records_and_recover_after_invalid_utf8() {
    futures_executor::block_on(async {
        let data = b"a:\xf0\x9f\x8d\x90\r\nx\n\xff\n\nend\r";
        for chunk in 1..=data.len() {
            let mut reader = BufReader::new(Pieces::new(data.to_vec(), chunk));
            let mut bytes = vec![b'>'];
            assert_eq!(reader.read_until(b':', &mut bytes).await.unwrap(), 2);
            assert_eq!(bytes, b">a:");
            let mut dst = String::from("prefix:");
            assert_eq!(reader.read_line(&mut dst).await.unwrap(), 6);
            assert_eq!(dst, "prefix:🍐\r\n");
            assert_eq!(reader.read_line_ref().await.unwrap(), "x\n");
            let err = reader.read_line(&mut dst).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidData);
            assert_eq!(dst, "prefix:🍐\r\n");
            assert_eq!(reader.read_line_ref().await.unwrap(), "\n");
            assert_eq!(reader.read_line_ref().await.unwrap(), "end\r");
            assert_eq!(reader.read_line(&mut dst).await.unwrap(), 0);

            let mut lines = BufReader::new(Pieces::new(data.to_vec(), chunk)).lines();
            assert_eq!(lines.next_line().await.unwrap().as_deref(), Some("a:🍐"));
            assert_eq!(lines.next_line().await.unwrap().as_deref(), Some("x"));
            assert_eq!(
                lines.next_line().await.unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            assert_eq!(lines.next_line().await.unwrap().as_deref(), Some(""));
            assert_eq!(lines.next_line().await.unwrap().as_deref(), Some("end\r"));
            assert!(lines.next_line().await.unwrap().is_none());
        }
    });
}

#[test]
fn batches_keep_terminators_and_recover_after_individual_utf8_errors() {
    futures_executor::block_on(async {
        let data = "a\r\n\npear:🍐\nlast";
        for chunk in 1..=data.len() {
            let mut reader = BufReader::new(Pieces::new(data.as_bytes().to_vec(), chunk));
            let mut expected = data.split_inclusive('\n');
            while let Some(batch) = reader.read_lines().await.unwrap() {
                for line in batch {
                    assert_eq!(line.unwrap(), expected.next().unwrap());
                }
            }
            assert!(expected.next().is_none());
        }
        let mut reader = BufReader::new(Pieces::new(b"a\n\xff\nb\nc".to_vec(), 32));
        let mut batch = reader.read_lines().await.unwrap().unwrap();
        assert_eq!(batch.next().unwrap().unwrap(), "a\n");
        assert_eq!(
            batch.next().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(batch.next().unwrap().unwrap(), "b\n");
        assert!(batch.next().is_none());
        assert_eq!(reader.read_line_ref().await.unwrap(), "c");
    });
}

#[test]
fn batch_scanning_checks_every_lane_and_preserves_the_following_record() {
    futures_executor::block_on(async {
        for len in 1..=289 {
            let mut data = vec![b'x'; len];
            data.extend_from_slice(b"\na\n");
            let mut reader = BufReader::new(Pieces::new(data.clone(), 512));
            let mut batch = reader.read_lines().await.unwrap().unwrap();
            assert_eq!(batch.next().unwrap().unwrap().as_bytes(), &data[..=len]);
            assert_eq!(batch.next().unwrap().unwrap(), "a\n");

            data[len - 1] = 0xff;
            let mut reader = BufReader::new(Pieces::new(data, 512));
            let mut batch = reader.read_lines().await.unwrap().unwrap();
            assert_eq!(
                batch.next().unwrap().unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            assert_eq!(batch.next().unwrap().unwrap(), "a\n");
        }
    });
}

#[test]
fn binary_scan_honors_the_delimiter_and_leaves_following_text_unread() {
    futures_executor::block_on(async {
        for delimiter in [0, 0x80, 0xff] {
            for n in [0, 1, 15, 16, 17, 255, 256, 257] {
                let mut data = vec![b'\n'; n];
                data.push(delimiter);
                let prefix = data.clone();
                data.extend_from_slice(b"next\n\xff\nlast\n");
                let mut reader = BufReader::new(Pieces::new(data, 512));
                let mut bytes = Vec::new();
                assert_eq!(
                    reader.read_until(delimiter, &mut bytes).await.unwrap(),
                    n + 1
                );
                assert_eq!(bytes, prefix);
                assert_eq!(reader.read_line_ref().await.unwrap(), "next\n");
                assert_eq!(
                    reader.read_line_ref().await.unwrap_err().kind(),
                    ErrorKind::InvalidData
                );
                assert_eq!(reader.read_line_ref().await.unwrap(), "last\n");
            }
        }
    });
}

#[test]
fn ascii_fast_path_rechecks_each_window_including_the_tail() {
    futures_executor::block_on(async {
        for offset in 0..34 {
            let mut data = vec![b'a'; 70];
            data[34] = b'\n';
            data[35 + offset] = 0xff;
            data[69] = b'\n';
            let mut reader = BufReader::with_capacity(35, Pieces::new(data, 35));
            assert_eq!(reader.read_line_ref().await.unwrap().len(), 35);
            let err = reader.read_line_ref().await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidData);
        }
    });
}

#[test]
fn cancelled_refill_releases_the_window_and_preserves_a_line_prefix() {
    struct Pause(Pieces, Cell<bool>);

    impl AsyncRead for Pause {
        type Read<'a, B: IoBufMut> = Pin<Box<dyn Future<Output = BufResult<usize, B>> + 'a>>;

        fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
            if self.1.replace(false) {
                return Box::pin(std::future::pending());
            }
            self.1.set(true);
            self.0.read(buf)
        }
    }

    futures_executor::block_on(async {
        let source = Pause(Pieces::new(b"prefix\n".to_vec(), 4), Cell::new(true));
        let reader = BufReader::new(source);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        {
            let mut pending = std::pin::pin!(reader.read(Vec::with_capacity(1)));
            assert!(pending.as_mut().poll(&mut cx).is_pending());
            let (other, _) = reader.read(Vec::with_capacity(1)).await;
            assert_eq!(other.unwrap_err().kind(), ErrorKind::AlreadyExists);
        }
        let mut lines = reader.lines();
        assert!(std::pin::pin!(lines.next_line()).poll(&mut cx).is_pending());
        assert_eq!(lines.next_line().await.unwrap().as_deref(), Some("prefix"));

        let source = Pause(Pieces::new(b"more\n".to_vec(), 3), Cell::new(false));
        let mut reader = BufReader::new(source);
        let mut dst = String::from("preserved:");
        assert!(
            std::pin::pin!(reader.read_line(&mut dst))
                .poll(&mut cx)
                .is_pending()
        );
        assert_eq!(dst, "preserved:");
        assert_eq!(reader.read_line(&mut dst).await.unwrap(), 2);
        assert_eq!(dst, "preserved:e\n");
    });
}

#[test]
fn buffered_writes_coalesce_and_large_owned_writes_bypass_the_buffer() {
    futures_executor::block_on(async {
        let mut writer = BufWriter::with_capacity(8, Sink::new(32));
        drain(&writer, "one").await.0.unwrap();
        writer.write_bytes(b"two").await.unwrap();
        assert_eq!(writer.get_ref().writes.get(), 0);
        let (write, original) = writer.write("12345678").await;
        assert_eq!(write.unwrap(), 8);
        assert_eq!(original, "12345678");
        assert_eq!(writer.get_ref().writes.get(), 2);
        assert!(writer.buffer().is_empty());
        writer.write_bytes(b"abcdefghi").await.unwrap();
        assert_eq!(writer.buffer(), b"i");
        writer.flush().await.unwrap();
        writer.flush().await.unwrap();
        let sink = writer.into_inner();
        assert_eq!(sink.writes.get(), 4);
        assert_eq!(sink.data.into_inner(), b"onetwo12345678abcdefghi");
    });
}

#[test]
fn failed_drain_preserves_only_unwritten_bytes_and_returns_the_new_input() {
    struct FailOnce(Sink, Cell<bool>);

    impl AsyncWrite for FailOnce {
        type Write<'a, B: IoBuf> = std::future::Ready<BufResult<usize, B>>;

        fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
            if self.0.writes.get() == 1 && !self.1.replace(true) {
                return ready((Err(ErrorKind::BrokenPipe.into()), buf));
            }
            self.0.write(buf)
        }
    }

    futures_executor::block_on(async {
        let mut writer = BufWriter::with_capacity(6, FailOnce(Sink::new(2), Cell::new(false)));
        writer.write_bytes(b"first").await.unwrap();
        let (write, buf) = writer.write("next").await;
        assert_eq!(write.unwrap_err().kind(), ErrorKind::BrokenPipe);
        assert_eq!(buf, "next");
        assert_eq!(writer.buffer(), b"rst");
        writer.write(buf).await.0.unwrap();
        writer.flush().await.unwrap();
        assert_eq!(writer.into_inner().0.data.into_inner(), b"firstnext");

        let mut writer = BufWriter::new(Sink::new(0));
        writer.write_bytes(b"unsent").await.unwrap();
        assert_eq!(
            writer.flush().await.unwrap_err().kind(),
            ErrorKind::WriteZero
        );
        assert_eq!(writer.buffer(), b"unsent");
    });
}

#[test]
fn direct_records_commit_only_on_success() {
    futures_executor::block_on(async {
        let mut writer = BufWriter::with_capacity(6, Sink::new(2));
        writer.write_bytes(b"abc").await.unwrap();
        let err = writer.write_record(7, |_| Ok(())).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        let err = writer
            .write_record(3, |dst| {
                dst[0] = 1;
                Err(ErrorKind::InvalidData.into())
            })
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert_eq!(writer.get_ref().writes.get(), 0);
        assert_eq!(writer.buffer(), b"abc");
        writer
            .write_record(4, |dst| {
                assert_eq!(dst, &[0; 4]);
                dst.copy_from_slice(b"1234");
                Ok(())
            })
            .await
            .unwrap();
        writer.flush().await.unwrap();
        assert_eq!(writer.into_inner().data.into_inner(), b"abc1234");
    });
}

#[test]
fn cancelled_flush_can_resume_after_a_short_write() {
    struct Pause(Sink, Cell<bool>);

    impl AsyncWrite for Pause {
        type Write<'a, B: IoBuf> = Pin<Box<dyn Future<Output = BufResult<usize, B>> + 'a>>;

        fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
            if self.0.writes.get() == 1 && !self.1.replace(true) {
                return Box::pin(async move {
                    std::future::pending::<()>().await;
                    (Ok(0), buf)
                });
            }
            Box::pin(self.0.write(buf))
        }
    }

    futures_executor::block_on(async {
        let mut writer = BufWriter::new(Pause(Sink::new(2), Cell::new(false)));
        writer.write_bytes(b"hello").await.unwrap();
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::pin::pin!(writer.flush()).poll(&mut cx).is_pending());
        assert_eq!(writer.buffer(), b"llo");
        writer.flush().await.unwrap();
        assert_eq!(writer.into_inner().0.data.into_inner(), b"hello");
    });
}

#[test]
fn borrowed_writes_drain_the_prefix_and_retry_only_the_suffix() {
    struct Short(Sink, Cell<usize>);
    impl AsyncWrite for Short {
        type Write<'a, B: IoBuf> = std::future::Ready<BufResult<usize, B>>;

        fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
            self.0.write(buf)
        }

        async fn write_borrowed(&self, bytes: &[u8]) -> Option<io::Result<usize>> {
            self.1.set(self.1.get() + 1);
            let n = self.0.chunk.min(bytes.len());
            self.0.data.borrow_mut().extend_from_slice(&bytes[..n]);
            Some(Ok(n))
        }
    }

    futures_executor::block_on(async {
        let sink = Short(Sink::new(2), Cell::new(0));
        let mut writer = BufWriter::with_capacity(4, &sink);
        writer.write_bytes(b"ab").await.unwrap();
        writer.write_bytes(b"cdefghi").await.unwrap();
        assert_eq!(sink.1.get(), 2);
        assert_eq!(writer.buffer(), b"ghi");
        writer.flush().await.unwrap();
        assert_eq!(*sink.0.data.borrow(), b"abcdefghi");

        let mut writer = BufWriter::with_capacity(2, Short(Sink::new(0), Cell::new(0)));
        assert_eq!(
            writer.write_bytes(b"xy").await.unwrap_err().kind(),
            ErrorKind::WriteZero
        );
    });
}

#[test]
fn borrowed_tcp_write_follows_pending_output() {
    ruio::Runtime::new().unwrap().block_on(async {
        let (client, server) = tcp_pair().await.unwrap();
        let mut writer = BufWriter::with_capacity(8, client);
        writer.write_bytes(b"head").await.unwrap();
        writer.write_bytes(b"123456789").await.unwrap();
        writer.flush().await.unwrap();
        let (result, bytes) = within(fill(&server, Vec::with_capacity(13))).await;
        result.unwrap();
        assert_eq!(bytes, b"head123456789");
    });
}

#[test]
fn buffered_stream_keeps_input_and_output_independent() {
    ruio::Runtime::new().unwrap().block_on(async {
        let (client, server) = tcp_pair().await.unwrap();
        let mut client = BufStream::new(client);
        let mut server = BufStream::with_capacity(16, 16, server);
        server.write_bytes(b"ready\n").await.unwrap();
        drain(&client, "one\ntwo\n").await.0.unwrap();
        client.flush().await.unwrap();
        assert_eq!(within(server.read_line_ref()).await.unwrap(), "one\n");
        assert_eq!(server.write_buffer(), b"ready\n");
        server.flush().await.unwrap();
        assert_eq!(within(client.read_line_ref()).await.unwrap(), "ready\n");
        let (read, buf) = within(fill(&server, Vec::with_capacity(4))).await;
        read.unwrap();
        assert_eq!(buf, b"two\n");
    });
}

#[test]
fn read_exact_takes_as_many_reads_as_it_needs() {
    let data = pattern(1000);
    let reader = Pieces::new(data.clone(), 64);
    ruio::Runtime::new().unwrap().block_on(async {
        let (read, buf) = fill(&reader, Vec::with_capacity(700)).await;
        read.unwrap();
        assert_eq!(buf, &data[..700]);
        assert_eq!(reader.reads.get(), 11, "700 bytes in pieces of 64");

        let (read, buf) = fill(&reader, Vec::new()).await;
        read.unwrap();
        assert!(buf.is_empty(), "a buffer with no room is full at once");
        assert_eq!(reader.reads.get(), 11);

        let (read, buf) = fill(&reader, Vec::with_capacity(400)).await;
        assert_eq!(read.unwrap_err().kind(), ErrorKind::UnexpectedEof);
        assert_eq!(buf, &data[700..], "what arrived is kept");
    });
}

#[test]
fn read_to_end_grows_the_vector_after_what_it_holds() {
    let data = pattern(100_000);
    let reader = Pieces::new(data.clone(), 7000);
    ruio::Runtime::new().unwrap().block_on(async {
        let (read, buf) = reader.read_to_end(b"head:".to_vec()).await;
        assert_eq!(read.unwrap(), data.len());
        assert_eq!(&buf[..5], b"head:");
        assert_eq!(&buf[5..], &data[..]);
        assert!(buf.capacity() >= buf.len());
    });
}

#[test]
fn read_to_end_keeps_a_buffer_with_room_for_data_and_eof() {
    let reader = Pieces::new(b"tail".to_vec(), 2);
    let mut buf = Vec::with_capacity(16);
    buf.extend_from_slice(b"head:");
    let capacity = buf.capacity();
    let (read, buf) = futures_executor::block_on(reader.read_to_end(buf));
    assert_eq!(read.unwrap(), 4);
    assert_eq!(buf, b"head:tail");
    assert_eq!(buf.capacity(), capacity);
}

#[test]
fn write_all_takes_as_many_writes_as_it_needs() {
    let data = pattern(1000);
    let sink = Sink::new(300);
    ruio::Runtime::new().unwrap().block_on(async {
        let (written, buf) = drain(&sink, data.clone()).await;
        written.unwrap();
        assert_eq!(buf, data);
        assert_eq!(*sink.data.borrow(), data);
        assert_eq!(sink.writes.get(), 4, "1000 bytes in writes of 300");

        let (written, _) = drain(&sink, Vec::<u8>::new()).await;
        written.unwrap();
        assert_eq!(sink.writes.get(), 4, "nothing to write takes no write");

        let (written, _) = drain(&sink, b"tail".to_vec()).await;
        written.unwrap();
        assert_eq!(sink.data.borrow().len(), 1004);
    });
}

#[test]
fn write_all_reports_a_writer_that_takes_nothing() {
    let sink = Sink::new(0);
    ruio::Runtime::new().unwrap().block_on(async {
        let (written, buf) = drain(&sink, b"data".to_vec()).await;
        assert_eq!(written.unwrap_err().kind(), ErrorKind::WriteZero);
        assert_eq!(buf, b"data");
    });
}

#[test]
fn copy_moves_everything_in_order_through_short_reads_and_writes() {
    let data = pattern(1_000_000);
    let reader = Pieces::new(data.clone(), 50_000);
    let sink = Sink::new(30_000);
    ruio::Runtime::new().unwrap().block_on(async {
        let copied = copy(&reader, &sink).await.unwrap();
        assert_eq!(copied, data.len() as u64);
        assert_eq!(*sink.data.borrow(), data);
    });
}

#[test]
fn copy_of_nothing_is_nothing() {
    let reader = Pieces::new(Vec::new(), 100);
    let sink = Sink::new(100);
    ruio::Runtime::new().unwrap().block_on(async {
        assert_eq!(copy(&reader, &sink).await.unwrap(), 0);
        assert!(sink.data.borrow().is_empty());
        assert_eq!(sink.writes.get(), 0);
    });
}

#[test]
fn the_traits_reach_the_streams_own_operations() {
    ruio::Runtime::new().unwrap().block_on(async {
        let (client, server) = tcp_pair().await.unwrap();
        let data = pattern(200_000);
        let writer = ruio::spawn({
            let data = data.clone();
            async move {
                drain(&client, data).await.0.unwrap();
                client.shutdown(std::net::Shutdown::Write).await.unwrap();
                client
            }
        });
        let (read, buf) = within(fill(&server, Vec::with_capacity(200_000))).await;
        read.unwrap();
        assert_eq!(buf, data);
        let (read, buf) = within(fill(&server, Vec::with_capacity(1))).await;
        assert_eq!(read.unwrap_err().kind(), ErrorKind::UnexpectedEof);
        assert!(buf.is_empty());
        writer.await.unwrap();
    });
}

#[test]
fn read_to_end_reads_a_stream_until_the_peer_shuts_down() {
    ruio::Runtime::new().unwrap().block_on(async {
        let (client, server) = tcp_pair().await.unwrap();
        let data = pattern(300_000);
        let writer = ruio::spawn({
            let data = data.clone();
            async move {
                for chunk in data.chunks(70_000) {
                    client.write_all(chunk.to_vec()).await.0.unwrap();
                }
                client.shutdown(std::net::Shutdown::Write).await.unwrap();
                client
            }
        });
        let (read, buf) = within(AsyncRead::read_to_end(&server, Vec::new())).await;
        assert_eq!(read.unwrap(), data.len());
        assert_eq!(buf, data);
        writer.await.unwrap();
    });
}

#[test]
fn copy_relays_one_connection_to_another() {
    ruio::Runtime::new().unwrap().block_on(async {
        let (source, relay_in) = tcp_pair().await.unwrap();
        let (relay_out, sink) = tcp_pair().await.unwrap();
        let data = pattern(4_000_000);
        let feeder = ruio::spawn({
            let data = data.clone();
            async move {
                for chunk in data.chunks(100_000) {
                    source.write_all(chunk.to_vec()).await.0.unwrap();
                }
                source.shutdown(std::net::Shutdown::Write).await.unwrap();
                source
            }
        });
        let relay = ruio::spawn(async move {
            let copied = copy(&relay_in, &relay_out).await.unwrap();
            relay_out.shutdown(std::net::Shutdown::Write).await.unwrap();
            copied
        });
        let (read, buf) = within(AsyncRead::read_to_end(&sink, Vec::new())).await;
        assert_eq!(read.unwrap(), data.len());
        assert_eq!(buf, data);
        assert_eq!(within(relay).await.unwrap(), data.len() as u64);
        feeder.await.unwrap();
    });
}

#[test]
fn copy_reads_a_file_into_a_socket_and_a_socket_into_a_file() {
    let scratch = Scratch::new("copy");
    let data = pattern(1_500_000);
    std::fs::write(scratch.path("source"), &data).unwrap();
    ruio::Runtime::new().unwrap().block_on(async {
        let source = File::open(scratch.path("source")).await.unwrap();
        let target = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(scratch.path("target"))
            .await
            .unwrap();
        let (client, server) = tcp_pair().await.unwrap();
        let sender = ruio::spawn(async move {
            let copied = copy(&source, &client).await.unwrap();
            client.shutdown(std::net::Shutdown::Write).await.unwrap();
            copied
        });
        let copied = within(copy(&server, &target)).await.unwrap();
        assert_eq!(copied, data.len() as u64);
        assert_eq!(within(sender).await.unwrap(), data.len() as u64);
        target.sync_all().await.unwrap();
    });
    assert_eq!(std::fs::read(scratch.path("target")).unwrap(), data);
}

#[test]
fn copy_between_files_goes_at_their_positions() {
    let scratch = Scratch::new("copy-files");
    let data = pattern(300_000);
    std::fs::write(scratch.path("a"), &data).unwrap();
    ruio::Runtime::new().unwrap().block_on(async {
        let a = File::open(scratch.path("a")).await.unwrap();
        let b = File::create(scratch.path("b")).await.unwrap();
        // The first 1000 bytes read by hand move the position on.
        let (read, _) = a.read_exact(Vec::with_capacity(1000)).await;
        read.unwrap();
        assert_eq!(copy(&a, &b).await.unwrap(), data.len() as u64 - 1000);
        b.sync_all().await.unwrap();
    });
    assert_eq!(std::fs::read(scratch.path("b")).unwrap(), &data[1000..]);
}

#[test]
fn references_and_pointers_to_a_reader_or_writer_are_one() {
    ruio::Runtime::new().unwrap().block_on(async {
        let (client, server) = tcp_pair().await.unwrap();
        let client = Rc::new(client);
        let server = Box::new(server);
        let by_rc = Rc::clone(&client);
        let writer = ruio::spawn(async move {
            drain(&by_rc, b"through an Rc".to_vec()).await.0.unwrap();
            drain(&&*by_rc, b" and a reference".to_vec())
                .await
                .0
                .unwrap();
        });
        let (read, buf) = within(fill(&server, Vec::with_capacity(29))).await;
        read.unwrap();
        assert_eq!(buf, b"through an Rc and a reference");
        writer.await.unwrap();
        drop(client);
    });
}

/// A Unix stream is a reader and a writer as a TCP stream is.
#[cfg(unix)]
#[test]
fn a_unix_stream_reads_and_writes_through_the_traits() {
    ruio::Runtime::new().unwrap().block_on(async {
        let (client, server) = UnixStream::pair().unwrap();
        let writer = ruio::spawn(async move {
            drain(&client, b"over a Unix stream".to_vec())
                .await
                .0
                .unwrap();
            client
        });
        let (read, buf) = within(fill(&server, Vec::with_capacity(18))).await;
        read.unwrap();
        assert_eq!(buf, b"over a Unix stream");
        writer.await.unwrap();
    });
}

/// A read exact on a stream dropped before the peer writes leaves nothing
/// behind, and the stream stays usable.
#[test]
fn a_dropped_read_exact_leaves_the_stream_usable() {
    ruio::Runtime::new().unwrap().block_on(async {
        let (client, server) = tcp_pair().await.unwrap();
        let read = fill(&server, Vec::with_capacity(16));
        let timed_out = ruio::time::timeout(Duration::from_millis(20), read).await;
        assert!(timed_out.is_err());
        drain(&client, b"after".to_vec()).await.0.unwrap();
        let (read, buf) = within(fill(&server, Vec::with_capacity(5))).await;
        read.unwrap();
        assert_eq!(buf, b"after");
    });
}
