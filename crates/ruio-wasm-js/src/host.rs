//! Minimal global JS bindings (`performance.now`, `queueMicrotask`,
//! `setTimeout`, `clearTimeout`) shared across browsers, Web Workers, Node.js,
//! Deno, and Bun without requiring `Window`-specific `web-sys` types.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use js_sys::{Function, Reflect};
use wasm_bindgen::prelude::*;

/// Ensures monotonic readings even if browser timer coarsening or `f64`
/// rounding produces a slightly smaller millisecond value.
static LAST_NANOS: AtomicU64 = AtomicU64::new(0);

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = globalThis, js_name = queueMicrotask)]
    fn js_queue_microtask(cb: &Function);

    #[wasm_bindgen(js_namespace = globalThis, js_name = setTimeout)]
    fn js_set_timeout(cb: &Function, delay_ms: f64) -> JsValue;

    #[wasm_bindgen(js_namespace = globalThis, js_name = clearTimeout)]
    fn js_clear_timeout(id: &JsValue);
}

/// Reads the host monotonic clock (`performance.now()` with `Date.now()`
/// fallback) as a nondecreasing [`Duration`].
pub fn monotonic_now() -> Duration {
    let ms = performance_now().unwrap_or_else(js_sys::Date::now);
    let nanos = if ms.is_finite() && ms > 0.0 {
        (ms * 1_000_000.0) as u64
    } else {
        0
    };
    let clamped = LAST_NANOS
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |prev| {
            Some(prev.max(nanos))
        })
        .map_or(nanos, |prev| prev.max(nanos));
    Duration::from_nanos(clamped)
}

fn performance_now() -> Option<f64> {
    let global = js_sys::global();
    let perf = Reflect::get(&global, &JsValue::from_str("performance")).ok()?;
    if perf.is_undefined() || perf.is_null() {
        return None;
    }
    let now_fn = Reflect::get(&perf, &JsValue::from_str("now")).ok()?;
    let now_fn: Function = now_fn.dyn_into().ok()?;
    now_fn.call0(&perf).ok()?.as_f64()
}

/// Schedules `cb` on the JS host microtask queue.
pub fn queue_microtask(cb: &Function) {
    js_queue_microtask(cb);
}

/// Schedules `cb` on the JS host timer queue after `delay` (clamped to whole
/// milliseconds, rounded up so timers never fire early).
pub fn set_timeout(cb: &Function, delay: Duration) -> JsValue {
    // Round up to the next millisecond so `ruio`'s wheel deadline is reached
    // when the timeout fires.
    let ms = delay.as_nanos().div_ceil(1_000_000) as f64;
    js_set_timeout(cb, ms)
}

/// Cancels a timer handle previously returned by [`set_timeout`].
pub fn clear_timeout(id: &JsValue) {
    js_clear_timeout(id);
}
