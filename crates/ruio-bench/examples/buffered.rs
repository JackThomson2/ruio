//! CPU cost of buffering, independent of the scheduler and OS.
//! cargo run --release -p ruio-bench --example buffered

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

fn ruio_lines<const BORROWED: bool>(data: &[u8]) -> (usize, usize) {
    run(async {
        let mut reader = BufReader::with_capacity(CAP, Source(Cell::new(data)));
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
    })
}

fn tokio_lines(data: &[u8]) -> (usize, usize) {
    run(async {
        let mut reader = tokio_io::BufReader::with_capacity(CAP, data);
        let mut line = String::new();
        let mut total = 0;
        let mut records = 0;
        loop {
            line.clear();
            if reader.read_line(&mut line).await? == 0 {
                return Ok((records, total));
            }
            records += 1;
            total += black_box(line.as_str()).len();
        }
    })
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
    println!("{name:32} {r:8.2} {t:8.2}   {:5.2}x", t / r);
}

fn main() {
    println!("median ns/record, {CAP} B buffers   ruio    tokio  speedup");
    for size in [16, 81, 1024] {
        let calls = (8 << 20) / size;
        let mut data = vec![b'x'; calls * size];
        for (i, record) in data.chunks_mut(size).enumerate() {
            record[0] = b'A' + (i % 26) as u8;
            record[size - 1] = b'\n';
        }
        let data = black_box(data.as_slice());
        compare(
            &format!("{size} B read_line"),
            calls,
            (calls, data.len()),
            || ruio_lines::<false>(data),
            || tokio_lines(data),
        );
        compare(
            &format!("{size} B borrowed vs read_line"),
            calls,
            (calls, data.len()),
            || ruio_lines::<true>(data),
            || tokio_lines(data),
        );
        compare(
            &format!("{size} B write + final flush"),
            calls,
            data.to_vec(),
            || ruio_write(data, size),
            || tokio_write(data, size),
        );
    }
}
