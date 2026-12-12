//! CPU cost of buffering, independent of the scheduler and OS.
//! cargo run --release -p ruio-bench --example buffered [-- --io]

#[path = "buffered/transport.rs"]
mod transport;

use std::cell::{Cell, RefCell};
use std::future::{Ready, ready};
use std::hint::black_box;
use std::io;
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use ruio::buf::{BufResult, IoBuf, IoBufMut};
use ruio::io::{AsyncRead, AsyncWrite, BufReader, BufWriter};
use tokio::io::{self as tokio_io, AsyncBufReadExt, AsyncWriteExt};

const CAP: usize = 8192;
const SAMPLES: usize = 11;

// Counterparts of Tokio's &[u8] and Vec<u8>. Both sides copy once per
// refill or drain and use the same caller-owned storage across records.
struct Source<'a>(Cell<&'a [u8]>);

impl AsyncRead for Source<'_> {
    type Read<'a, B: IoBufMut>
        = Ready<BufResult<usize, B>>
    where
        Self: 'a;

    fn read<B: IoBufMut>(&self, mut buf: B) -> Self::Read<'_, B> {
        let data = self.0.get();
        let n = data.len().min(buf.bytes_total());
        // SAFETY: the source has n bytes and the independent buffer has room.
        unsafe {
            buf.stable_mut_ptr()
                .copy_from_nonoverlapping(data.as_ptr(), n)
        };
        // SAFETY: those bytes were just initialized.
        unsafe { buf.set_init(n) };
        self.0.set(&data[n..]);
        ready((Ok(n), buf))
    }
}

struct Sink(RefCell<Vec<u8>>);

impl AsyncWrite for Sink {
    type Write<'a, B: IoBuf> = Ready<BufResult<usize, B>>;

    async fn write_borrowed(&self, bytes: &[u8]) -> Option<io::Result<usize>> {
        self.0.borrow_mut().extend_from_slice(bytes);
        Some(Ok(bytes.len()))
    }

    fn write<B: IoBuf>(&self, buf: B) -> Self::Write<'_, B> {
        let n = buf.bytes_init();
        // SAFETY: a drain holds the initialized bytes throughout the copy.
        let bytes = unsafe { std::slice::from_raw_parts(buf.stable_ptr(), n) };
        self.0.borrow_mut().extend_from_slice(bytes);
        ready((Ok(n), buf))
    }
}

// All operations here complete immediately. Keep verification outside
// the timed loop, but expose each record to the optimizer barrier.
fn run<T>(future: impl Future<Output = io::Result<T>>) -> T {
    let mut cx = Context::from_waker(Waker::noop());
    let Poll::Ready(result) = std::pin::pin!(future).poll(&mut cx) else {
        panic!("unexpected pending in-memory operation");
    };
    result.unwrap()
}

async fn read_ruio<const BORROWED: bool>(source: impl AsyncRead) -> io::Result<(usize, usize)> {
    let mut reader = BufReader::with_capacity(CAP, source);
    let mut line = String::new();
    let mut total = 0;
    let mut records = 0;
    loop {
        let s = if BORROWED {
            reader.read_line_ref().await?
        } else {
            line.clear();
            reader.read_line(&mut line).await?;
            line.as_str()
        };
        if s.is_empty() {
            return Ok((records, total));
        }
        records += 1;
        total += black_box(s).len();
    }
}

async fn read_tokio(reader: impl tokio::io::AsyncRead + Unpin) -> io::Result<(usize, usize)> {
    let mut input = tokio::io::BufReader::with_capacity(CAP, reader);
    let mut line = String::new();
    let mut records = 0;
    let mut bytes = 0;
    while input.read_line(&mut line).await? != 0 {
        bytes += black_box(line.as_str()).len();
        records += 1;
        line.clear();
    }
    Ok((records, bytes))
}

fn ruio_lines<const BORROWED: bool>(data: &[u8]) -> (usize, usize) {
    run(read_ruio::<BORROWED>(Source(Cell::new(data))))
}

fn tokio_lines(data: &[u8]) -> (usize, usize) {
    run(read_tokio(data))
}

fn ruio_write(data: &[u8], size: usize) -> Vec<u8> {
    run(async {
        let sink = Sink(RefCell::new(Vec::with_capacity(data.len())));
        let mut writer = BufWriter::with_capacity(CAP, sink);
        for record in data.chunks(size) {
            writer.write_bytes(record).await?;
        }
        writer.flush().await?;
        Ok(writer.into_inner().0.into_inner())
    })
}

fn tokio_write(data: &[u8], size: usize) -> Vec<u8> {
    run(async {
        let mut writer = tokio_io::BufWriter::with_capacity(CAP, Vec::with_capacity(data.len()));
        for record in data.chunks(size) {
            writer.write_all(record).await?;
        }
        writer.flush().await?;
        Ok(writer.into_inner())
    })
}

fn compare<T: PartialEq>(
    name: &str,
    calls: usize,
    expected: T,
    ruio: impl Fn() -> T,
    tokio: impl Fn() -> T,
) {
    let time = |f: &dyn Fn() -> T| {
        let start = Instant::now();
        let result = black_box(f());
        let elapsed = start.elapsed();
        assert!(result == expected, "wrong result for {name}");
        elapsed.as_secs_f64() * 1e9 / calls as f64
    };
    time(&ruio);
    time(&tokio);
    let mut r = [0.; SAMPLES];
    let mut t = [0.; SAMPLES];
    for i in 0..SAMPLES {
        if i % 2 == 0 {
            r[i] = time(&ruio);
            t[i] = time(&tokio);
        } else {
            t[i] = time(&tokio);
            r[i] = time(&ruio);
        }
    }
    r.sort_unstable_by(f64::total_cmp);
    t.sort_unstable_by(f64::total_cmp);
    let (r, t) = (r[SAMPLES / 2], t[SAMPLES / 2]);
    println!("{name:32} {r:10.2} {t:12.2}   {:5.2}x", t / r);
}

fn std_lines(data: &[u8]) -> (usize, usize) {
    use std::io::BufRead;
    let mut reader = io::BufReader::with_capacity(CAP, data);
    let mut line = String::new();
    let mut total = 0;
    let mut records = 0;
    loop {
        line.clear();
        if reader.read_line(&mut line).unwrap() == 0 {
            return (records, total);
        }
        records += 1;
        total += black_box(line.as_str()).len();
    }
}

fn std_write(data: &[u8], size: usize) -> Vec<u8> {
    use std::io::Write;
    let mut writer = io::BufWriter::with_capacity(CAP, Vec::with_capacity(data.len()));
    for record in data.chunks(size) {
        writer.write_all(record).unwrap();
    }
    writer.into_inner().unwrap()
}

fn ruio_binary(data: &[u8]) -> (usize, usize) {
    run(async {
        let mut reader = BufReader::with_capacity(CAP, Source(Cell::new(data)));
        let mut record = Vec::new();
        let mut records = 0;
        let mut total = 0;
        while reader.read_until(b'\n', &mut record).await? != 0 {
            total += black_box(&record).len();
            records += 1;
            record.clear();
        }
        Ok((records, total))
    })
}

fn tokio_binary(data: &[u8]) -> (usize, usize) {
    run(async {
        let mut reader = tokio_io::BufReader::with_capacity(CAP, data);
        let mut record = Vec::new();
        let mut records = 0;
        let mut total = 0;
        while reader.read_until(b'\n', &mut record).await? != 0 {
            total += black_box(&record).len();
            records += 1;
            record.clear();
        }
        Ok((records, total))
    })
}

async fn batches(source: impl AsyncRead) -> io::Result<(usize, usize)> {
    let mut reader = BufReader::with_capacity(CAP, source);
    let mut records = 0;
    let mut bytes = 0;
    while let Some(batch) = reader.read_lines().await? {
        for line in batch {
            records += 1;
            bytes += black_box(line?).len();
        }
    }
    Ok((records, bytes))
}

fn lines(name: &str, data: &[u8], records: usize) {
    let expected = (records, data.len());
    compare(
        &format!("{name} batch"),
        records,
        expected,
        || run(batches(Source(Cell::new(data)))),
        || tokio_lines(data),
    );
    compare(
        &format!("{name} read_line"),
        records,
        expected,
        || ruio_lines::<false>(data),
        || tokio_lines(data),
    );
    compare(
        &format!("{name} borrowed"),
        records,
        expected,
        || ruio_lines::<true>(data),
        || tokio_lines(data),
    );
}

// Reproducible, uneven spacing, with empty lines and UTF-8 characters
// that sometimes straddle two reads.
fn irregular(utf8: bool) -> (Vec<u8>, usize) {
    let mut data = Vec::with_capacity(8 << 20);
    let mut state = 1u32;
    let mut records: usize = 0;
    while data.len() < (8 << 20) - 256 {
        state = state.wrapping_mul(1664525).wrapping_add(1013904223);
        let len = (state >> 24) as usize;
        let end = data.len() + len;
        if utf8 && len >= 4 && records.is_multiple_of(4) {
            data.extend_from_slice("🍐".as_bytes());
        }
        data.resize(end, b'x');
        data.push(b'\n');
        records += 1;
    }
    (data, records)
}

fn main() {
    println!("median ns/record, {CAP} B buffers       ruio      reference  speedup");
    if std::env::args().any(|s| s == "--io") {
        transport::measure().unwrap();
        return;
    }
    println!("Reference: Tokio read_line for all text reads; otherwise matching operation");
    for size in [16, 81, 1024, CAP + 1, 1 << 20] {
        let calls = (8 << 20) / size;
        let mut data = vec![b'x'; calls * size];
        for (i, record) in data.chunks_mut(size).enumerate() {
            record[0] = b'A' + (i % 26) as u8;
            record[size - 1] = b'\n';
        }
        let data = black_box(data.as_slice());
        lines(&format!("{size} B"), data, calls);
        compare(
            &format!("{size} B write"),
            calls,
            data.to_vec(),
            || ruio_write(data, size),
            || tokio_write(data, size),
        );
    }

    // Encode two fields per record with no heap allocation on either side.
    let count = 1 << 19;
    let encoded = (0..count as u64)
        .flat_map(|i| [i, !i])
        .flat_map(u64::to_le_bytes)
        .collect::<Vec<_>>();
    compare(
        "16 B encode",
        count,
        encoded,
        || {
            run(async {
                let mut writer = BufWriter::with_capacity(
                    CAP,
                    Sink(RefCell::new(Vec::with_capacity(count * 16))),
                );
                for i in 0..count as u64 {
                    writer
                        .write_record(16, |dst| {
                            dst[..8].copy_from_slice(&i.to_le_bytes());
                            dst[8..].copy_from_slice(&(!i).to_le_bytes());
                            Ok(())
                        })
                        .await?;
                }
                writer.flush().await?;
                Ok(writer.into_inner().0.into_inner())
            })
        },
        || {
            run(async {
                let mut writer =
                    tokio_io::BufWriter::with_capacity(CAP, Vec::with_capacity(count * 16));
                for i in 0..count as u64 {
                    let mut record = [0; 16];
                    record[..8].copy_from_slice(&i.to_le_bytes());
                    record[8..].copy_from_slice(&(!i).to_le_bytes());
                    writer.write_all(&record).await?;
                }
                writer.flush().await?;
                Ok(writer.into_inner())
            })
        },
    );

    // A caller with an owned allocation can submit the whole payload
    // directly, as opposed to copying through an 8 KiB staging buffer.
    let payload = vec![b'x'; 1 << 20];
    let input = Cell::new(payload.clone());
    compare(
        "1 MiB owned write",
        1,
        payload.clone(),
        || {
            run(async {
                let mut writer = BufWriter::with_capacity(
                    CAP,
                    Sink(RefCell::new(Vec::with_capacity(payload.len()))),
                );
                let (result, buf) = writer.write_all(input.take()).await;
                input.set(buf);
                result?;
                writer.flush().await?;
                Ok(writer.into_inner().0.into_inner())
            })
        },
        || tokio_write(&payload, payload.len()),
    );

    let record = b"0123456789abcdef".as_slice();
    let calls = 1 << 19;
    let repeated = record.repeat(calls);
    compare(
        "16 B owned write",
        calls,
        repeated.clone(),
        || {
            run(async {
                let mut writer = BufWriter::with_capacity(
                    CAP,
                    Sink(RefCell::new(Vec::with_capacity(repeated.len()))),
                );
                for _ in 0..calls {
                    writer.write_all(black_box(record)).await.0?;
                }
                writer.flush().await?;
                Ok(writer.into_inner().0.into_inner())
            })
        },
        || tokio_write(&repeated, record.len()),
    );

    let (data, records) = irregular(false);
    lines("1-256 B", &data, records);
    lines("1-256 B mixed UTF-8", &irregular(true).0, records);
    compare(
        "1-256 B read_until",
        records,
        (records, data.len()),
        || ruio_binary(&data),
        || tokio_binary(&data),
    );

    println!("Reference: std::io");
    compare(
        "1-256 B read_line",
        records,
        (records, data.len()),
        || ruio_lines::<false>(&data),
        || std_lines(&data),
    );
    compare(
        "16 B write",
        data.len().div_ceil(16),
        data.clone(),
        || ruio_write(&data, 16),
        || std_write(&data, 16),
    );
}
