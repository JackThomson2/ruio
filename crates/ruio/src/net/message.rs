#[path = "message/queue.rs"]
mod queue;

pub use queue::{UdpSendQueue, UdpSender};
pub use ruio_udp::{EcnCodepoint, UdpCapabilities, UdpRecvMeta, UdpRecvOptions, UdpSendMeta};

/// One completed UDP receive and its packet metadata. Dropping its data
/// lease returns a buffer to the pool.
pub type UdpMessage = ruio_udp::UdpMessage<crate::buf::BufLease>;

/// A `Send + Sync` receive for consumers on another thread. The extra copy
/// is opt-in: on the I/O thread copy straight from the completed lease into
/// the caller's slot instead. A bounded channel keeps a slow foreign reader
/// from pinning the I/O owner's pool or accumulating unlimited packets.
///
/// ```no_run
/// use ruio::net::{OwnedUdpMessage, RecvMsgStream};
/// use ruio::sync::mpsc::Sender;
///
/// async fn forward(mut stream: RecvMsgStream<'_>, tx: Sender<OwnedUdpMessage>)
///     -> std::io::Result<()>
/// {
///     while let Some(first) = stream.next().await {
///         for packet in std::iter::once(first).chain(std::iter::from_fn(|| stream.next_ready())) {
///             let packet = packet?;
///             if packet.stride().is_some() && tx.send(packet.into_owned()).await.is_err() {
///                 return Ok(()); // the consumer is gone
///             }
///         }
///     }
///     Ok(())
/// }
/// ```
pub type OwnedUdpMessage = ruio_udp::UdpMessage<Vec<u8>>;
