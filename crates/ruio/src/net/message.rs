pub use ruio_udp::{EcnCodepoint, UdpCapabilities, UdpRecvMeta, UdpRecvOptions, UdpSendMeta};

/// One completed UDP receive and its packet metadata. Dropping its data
/// lease returns a buffer to the pool.
pub type UdpMessage = ruio_udp::UdpMessage<crate::buf::BufLease>;
