//! The completion port engine: what the executor sets in it beyond the
//! engine contract.

use ruio_iocp::Builder;

use crate::Qos;

/// The engine's builder for a runtime of class `qos`: at EcoQoS the port's
/// timer comes at the ticks of Windows' own, as the thread's waits do, so
/// that the thread wakes only when Windows wakes for other timers too.
#[inline]
pub(crate) fn for_qos(engine: Builder, qos: Qos) -> Builder {
    engine.coalesce_timer(qos.is_eco())
}
