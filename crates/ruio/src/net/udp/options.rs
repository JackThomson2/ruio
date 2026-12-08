use std::io;
use std::net::UdpSocket;
use std::os::fd::AsRawFd;

use super::super::socket::{getsockopt, setsockopt};
use ruio_udp::{UdpCapabilities, UdpRecvOptions};

fn optional<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(e) if matches!(e.raw_os_error(), Some(libc::ENOPROTOOPT | libc::EOPNOTSUPP)) => {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

pub(super) fn configure(
    socket: &UdpSocket,
    options: UdpRecvOptions,
) -> io::Result<UdpCapabilities> {
    let fd = socket.as_raw_fd();
    let get = |level, name| optional(getsockopt::<i32>(fd, level, name));
    let enable = |level, name| optional(setsockopt(fd, level, name, &1_i32)).map(drop);
    let v6 = socket.local_addr()?.is_ipv6();
    let v4 = !v6 || get(libc::IPPROTO_IPV6, libc::IPV6_V6ONLY)? != Some(1);

    for (needed, level, name) in [
        (v4 && options.dst_ip, libc::IPPROTO_IP, libc::IP_PKTINFO),
        (v4 && options.ecn, libc::IPPROTO_IP, libc::IP_RECVTOS),
        (
            v6 && options.dst_ip,
            libc::IPPROTO_IPV6,
            libc::IPV6_RECVPKTINFO,
        ),
        (v6 && options.ecn, libc::IPPROTO_IPV6, libc::IPV6_RECVTCLASS),
        (options.timestamp, libc::SOL_SOCKET, libc::SO_TIMESTAMPNS),
        (options.gro, libc::IPPROTO_UDP, libc::UDP_GRO),
    ] {
        if needed {
            enable(level, name)?;
        }
    }

    let mut caps = UdpCapabilities::default();
    // Linux UDP_SEGMENT's portable send limit is 64. Later kernels can
    // loop back a GSO skb of up to 128 segments without re-aggregating it.
    if get(libc::IPPROTO_UDP, libc::UDP_SEGMENT)?.is_some()
        && get(libc::SOL_SOCKET, libc::SO_NO_CHECK)? == Some(0)
    {
        caps.max_transmit_segments = 64;
    }
    if get(libc::IPPROTO_UDP, libc::UDP_GRO)?.is_some_and(|n| n != 0) {
        caps.max_receive_segments = 128;
    }
    // WANT depends on the route. DO and PROBE always set DF; IPv6
    // DONTFRAG also prevents local fragmentation irrespective of the route.
    let df = |mode| matches!(mode, Some(libc::IP_PMTUDISC_DO | libc::IP_PMTUDISC_PROBE));
    caps.may_fragment = (v4 && !df(get(libc::IPPROTO_IP, libc::IP_MTU_DISCOVER)?))
        || (v6
            && !df(get(libc::IPPROTO_IPV6, libc::IPV6_MTU_DISCOVER)?)
            && get(libc::IPPROTO_IPV6, libc::IPV6_DONTFRAG)? != Some(1));
    Ok(caps)
}
