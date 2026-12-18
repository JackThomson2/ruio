//! Packet metadata, independent of the socket API and the buffer's owner.

use std::net::{IpAddr, SocketAddr};
use std::num::{NonZeroU16, NonZeroUsize};
use std::ops::Deref;
use std::time::Duration;

// How Linux carries the metadata, for the engines that run on it, on
// Android too.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub mod linux;

/// The low two bits of the IP traffic class. `Some(NotEct)` on receive is
/// different from `None`: the class was observed and the bits were clear.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum EcnCodepoint {
    /// Not ECN-capable.
    NotEct = 0,
    /// ECN-capable transport, ECT(1).
    Ect1 = 1,
    /// ECN-capable transport, ECT(0).
    Ect0 = 2,
    /// Congestion experienced.
    Ce = 3,
}

impl EcnCodepoint {
    /// Extracts ECN without interpreting the six DSCP bits.
    pub const fn from_traffic_class(class: u8) -> Self {
        match class & 3 {
            0 => Self::NotEct,
            1 => Self::Ect1,
            2 => Self::Ect0,
            _ => Self::Ce,
        }
    }
}

/// Instructions for **one** send. An unsupported instruction fails that
/// send; it is never implemented by changing options on the shared socket.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct UdpSendMeta {
    /// Destination of every datagram in the send.
    pub destination: SocketAddr,
    /// Local address to send from, rather than the route's default.
    pub src_ip: Option<IpAddr>,
    /// ECN marking for these packets.
    pub ecn: Option<EcnCodepoint>,
    /// Split the payload at this many bytes, with a possibly shorter last
    /// datagram. `None` sends exactly one datagram, even for an empty buffer.
    pub segment_size: Option<NonZeroU16>,
}

impl UdpSendMeta {
    /// One ordinary datagram, with no source or traffic class override.
    pub const fn new(destination: SocketAddr) -> Self {
        Self {
            destination,
            src_ip: None,
            ecn: None,
            segment_size: None,
        }
    }
}

/// Observations about a completed receive. Optional fields describe the
/// packet, not the address or options the socket was bound with.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct UdpRecvMeta {
    /// The sender's address and port.
    pub peer: SocketAddr,
    /// Actual destination from packet info.
    pub dst_ip: Option<IpAddr>,
    /// Ingress interface, if reported.
    pub interface_index: Option<u32>,
    /// Received ECN marking.
    pub ecn: Option<EcnCodepoint>,
    /// Size of a full segment in a coalesced receive.
    pub gro_segment_size: Option<NonZeroU16>,
    /// Kernel receive time since the Unix epoch.
    pub timestamp: Option<Duration>,
    /// Part of the payload did not fit.
    pub payload_truncated: bool,
    /// Part of the ancillary data did not fit. In particular, absence of
    /// a GRO record does **not** establish that this was a single packet.
    pub control_truncated: bool,
}

impl UdpRecvMeta {
    /// Metadata for an ordinary datagram from `peer`, without ancillary data.
    pub const fn new(peer: SocketAddr) -> Self {
        Self {
            peer,
            dst_ip: None,
            interface_index: None,
            ecn: None,
            gro_segment_size: None,
            timestamp: None,
            payload_truncated: false,
            control_truncated: false,
        }
    }
}

/// One receive, occupying one slot regardless of the number of segments.
#[derive(Debug)]
pub struct UdpMessage<B> {
    /// Exactly the copied payload bytes, excluding any header and controls.
    pub data: B,
    /// What the kernel reported about this payload.
    pub meta: UdpRecvMeta,
}

impl<B: Deref<Target = [u8]>> UdpMessage<B> {
    /// Copies just the valid payload out of its lease, releasing the lease
    /// on the current thread. The complete message can now cross threads.
    pub fn into_owned(self) -> UdpMessage<Vec<u8>> {
        UdpMessage {
            data: self.data.to_vec(),
            meta: self.meta,
        }
    }

    /// The stride for a packet consumer, or `None` if the payload or its
    /// boundaries are unreliable and the message should be discarded.
    /// `Some(0)` means **one empty datagram**, not end of stream.
    pub fn stride(&self) -> Option<usize> {
        if self.meta.payload_truncated || self.meta.control_truncated {
            return None;
        }
        let len = self.data.len();
        let stride = self
            .meta
            .gro_segment_size
            .map_or(len, |n| usize::from(n.get()));
        (stride <= len).then_some(stride)
    }
}

/// Receive controls to enable at socket setup. Leaving a field clear does
/// not turn off an option the socket's previous owner enabled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct UdpRecvOptions {
    /// Request destination address and interface information.
    pub dst_ip: bool,
    /// Request the received traffic class.
    pub ecn: bool,
    /// Allow the kernel to coalesce datagrams. Only use metadata-aware
    /// receives on a socket with coalescing enabled.
    pub gro: bool,
    /// Request kernel receive timestamps.
    pub timestamp: bool,
}

impl Default for UdpRecvOptions {
    /// Request packet info and ECN, but neither coalescing nor timestamps.
    fn default() -> Self {
        Self {
            dst_ip: true,
            ecn: true,
            gro: false,
            timestamp: false,
        }
    }
}

/// Conservative batching limits for this socket after setup. A route or
/// device can still reject a particular send.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct UdpCapabilities {
    /// Maximum number of datagrams to offer in one segmented send.
    pub max_transmit_segments: usize,
    /// Maximum number of datagrams to allow room for in a receive.
    pub max_receive_segments: usize,
    /// An additional byte limit on coalesced receives, where the provider
    /// specifies one. It does not limit the size of a single datagram.
    pub max_coalesced_bytes: Option<NonZeroUsize>,
    /// Whether the IP stack may fragment outgoing datagrams.
    pub may_fragment: bool,
}

impl Default for UdpCapabilities {
    /// No offloads and no guarantee against fragmentation.
    fn default() -> Self {
        Self {
            max_transmit_segments: 1,
            max_receive_segments: 1,
            max_coalesced_bytes: None,
            may_fragment: true,
        }
    }
}

impl UdpCapabilities {
    /// Payload space for a receive given the largest individual datagram
    /// the caller will accept. Does not include the engine's control/header
    /// space. Saturates if the segment count times the size overflows.
    pub fn receive_payload_capacity(&self, datagram: usize) -> usize {
        let batch = datagram.saturating_mul(self.max_receive_segments);
        self.max_coalesced_bytes
            .map_or(batch, |n| batch.min(n.get()))
            .max(datagram)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_byte_limit_bounds_the_aggregate_but_not_a_single_datagram() {
        let mut caps = UdpCapabilities {
            max_receive_segments: 64,
            ..Default::default()
        };
        assert_eq!(caps.receive_payload_capacity(1200), 64 * 1200);
        caps.max_coalesced_bytes = NonZeroUsize::new(8192);
        assert_eq!(caps.receive_payload_capacity(1200), 8192);
        assert_eq!(caps.receive_payload_capacity(10000), 10000);
    }

    #[test]
    fn only_complete_messages_have_a_stride() {
        let mut msg = UdpMessage {
            data: vec![],
            meta: UdpRecvMeta::new(([127, 0, 0, 1], 9).into()),
        };
        assert_eq!(msg.stride(), Some(0));
        msg.data.resize(9, 0);
        assert_eq!(msg.stride(), Some(9));
        msg.meta.control_truncated = true;
        assert_eq!(msg.stride(), None);
        msg.meta.control_truncated = false;
        msg.meta.gro_segment_size = NonZeroU16::new(4);
        assert_eq!(msg.stride(), Some(4));
        msg.meta.payload_truncated = true;
        assert_eq!(msg.stride(), None);
    }
}
