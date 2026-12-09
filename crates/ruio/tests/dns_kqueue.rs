//! Host names resolved by the system's resolver on the runtime's kqueue,
//! with no thread of the blocking pool. A binary of its own, so that nothing
//! else starts the pool's threads.
#![cfg(ruio_kqueue)]

mod support;

use std::io;
use std::net::{Ipv4Addr, SocketAddr};

use ruio::net::lookup_host;
use support::within;

#[ruio::test]
async fn a_host_name_resolves_with_no_pool_thread() -> io::Result<()> {
    let addrs: Vec<_> = within(lookup_host("localhost:80")).await?.collect();
    assert!(
        addrs.iter().any(|addr| addr.ip().is_loopback()),
        "{addrs:?}"
    );
    assert!(addrs.iter().all(|addr| addr.port() == 80), "{addrs:?}");
    assert_eq!(ruio::blocking::global().threads(), 0);
    Ok(())
}

/// mDNSResponder answers `127.1` as a name with no records, where
/// `getaddrinfo(3)` reads it as `127.0.0.1`.
#[ruio::test]
async fn a_host_the_system_reads_as_numeric_resolves() -> io::Result<()> {
    let addrs: Vec<_> = within(lookup_host(("127.1", 80))).await?.collect();
    assert_eq!(addrs, [SocketAddr::from((Ipv4Addr::LOCALHOST, 80))]);
    Ok(())
}
