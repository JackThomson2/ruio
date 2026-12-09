//! Pooled socket reads through the local adapter, on either backend.

#![cfg(all(feature = "tokio", any(ruio_compat_ring, ruio_compat_generic)))]

mod support;

use std::future::poll_fn;
use std::io;
use std::net::Shutdown;
use std::pin::pin;
use std::task::{Context, Waker};

use ruio::buf::BufPool;
use ruio_compat::Compat;
use tokio::io::{AsyncBufReadExt, AsyncReadExt};

use support::{connected, within};

fn pending(future: impl Future) -> bool {
    pin!(future)
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
}

/// Two sockets share a single lease. Holding a partial buffer on one
/// must not let the other bypass the pool or mistake exhaustion for EOF.
#[ruio::test]
async fn a_partial_read_holds_the_lease_until_consumed() -> io::Result<()> {
    let pool = BufPool::new(1, 4)?;
    let (writer, a) = connected().await?;
    let (other, b) = connected().await?;
    let mut a = Compat::with_pool(&pool, a);
    let mut b = Compat::with_pool(&pool, b);

    assert!(pending(b.read(&mut [0])));
    assert_eq!(pool.available(), 1, "an idle socket holds no lease");
    within(writer.write_all("abcd")).await.0?;
    assert_eq!(within(a.fill_buf()).await?, b"abcd");
    a.consume(1);
    assert_eq!(a.buffer(), b"bcd");
    assert_eq!(pool.available(), 0);

    within(other.write_all("0123456789")).await.0?;
    within(other.shutdown(Shutdown::Write)).await?;
    let mut data = Vec::new();
    let mut read = pin!(b.read_to_end(&mut data));
    assert!(pending(read.as_mut()));
    a.consume(3);
    assert!(a.buffer().is_empty());
    assert_eq!(within(read).await?, 10);
    assert_eq!(data, b"0123456789");
    assert_eq!(within(b.read(&mut [0])).await?, 0);

    within(writer.write_all("x")).await.0?;
    assert_eq!(within(a.fill_buf()).await?, b"x");
    drop(a);
    within(poll_fn(|cx| pool.poll_available(cx))).await;
    assert_eq!(pool.available(), 1);
    Ok(())
}
