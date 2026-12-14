//! What a listener asks its system to queue, said once for the engines
//! whose `net` module does the asking itself.

/// How many connections a listener's backlog holds, as in tokio. The
/// standard library's 128 overflows with a burst of clients. The system has
/// the last word: Linux caps the queue at `net.core.somaxconn`, and Darwin
/// at `kern.ipc.somaxconn`, which is 128 unless raised.
pub(super) const BACKLOG: i32 = 1024;
