//! A paired app's replaceable state and its discrete deliveries.

use std::num::NonZeroU16;
use std::path::PathBuf;

use ruio_sync::{mpsc, watch};

#[cfg(any(target_os = "ios", target_os = "watchos"))]
mod session;
#[cfg(any(target_os = "ios", target_os = "watchos"))]
pub use session::*;

#[cfg(any(test, target_os = "ios", target_os = "watchos"))]
mod receive;
#[cfg(any(test, target_os = "ios", target_os = "watchos"))]
pub use receive::{ReceiveError, Transport};

/// One delivery, not superseded by the next application context.
#[derive(Debug, PartialEq, Eq)]
pub enum Delivery {
    /// A user-info transfer, in the order delivered by the session.
    UserInfo(Vec<u8>),
    /// A file already moved out of WatchConnectivity's temporary directory.
    File {
        /// The location that stays valid after the delegate returns.
        path: PathBuf,
        /// Application metadata accompanying the file, if any.
        metadata: Option<Vec<u8>>,
    },
    /// An immediate message from the reachable counterpart.
    Message(Vec<u8>),
}

/// The delegate side. A full delivery queue returns the item to its caller:
/// persist it or report the failure rather than treating it as delivered.
#[derive(Clone, Debug)]
pub struct Input {
    /// Replaces the previous snapshot without queuing intermediate versions.
    pub context: watch::Sender<Option<Vec<u8>>>,
    /// Accepts individual deliveries without blocking the delegate.
    pub deliveries: mpsc::Sender<Delivery>,
}

/// The application side. A slow snapshot reader sees the newest state; a
/// slow delivery reader sees every item admitted to its FIFO.
#[derive(Debug)]
pub struct Inbox {
    /// `None` until the first application context.
    pub context: watch::Receiver<Option<Vec<u8>>>,
    /// User info, files and interactive messages as distinct deliveries.
    pub deliveries: mpsc::Receiver<Delivery>,
}

/// Connect a delegate to its consumer, bounding discrete deliveries
/// independently of the single latest snapshot.
pub fn channel(capacity: NonZeroU16) -> (Input, Inbox) {
    let (context, snapshots) = watch::channel(None);
    let (deliveries, events) = mpsc::channel(usize::from(capacity.get()));
    (
        Input {
            context,
            deliveries,
        },
        Inbox {
            context: snapshots,
            deliveries: events,
        },
    )
}
