//! Browser / JS host event-loop [`Engine`] for `wasm32-unknown-unknown`.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use ruio_engine::{Build, Engine, Unpark, WakeTimers, Window};

use crate::host;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

type WakeHook = Rc<dyn Fn()>;

thread_local! {
    /// Optional host-driver wake callback for each live `WasmJs` engine on this
    /// thread, keyed by engine ID. When a JS callback (such as `Promise.then`
    /// or `WebSocket.onmessage`) wakes a task outside `Runtime::turn`,
    /// `Unparker::unpark` invokes this hook to schedule a microtask turn.
    static WAKE_HOOKS: RefCell<Vec<(u64, WakeHook)>> = const { RefCell::new(Vec::new()) };
}

fn invoke_wake_hook(engine_id: u64) {
    let hook = WAKE_HOOKS.with(|hooks| {
        hooks
            .borrow()
            .iter()
            .find(|(id, _)| *id == engine_id)
            .map(|(_, hook)| Rc::clone(hook))
    });
    if let Some(hook) = hook {
        hook();
    }
}

/// Installs a host-driver callback invoked whenever engine `engine_id` is
/// unparked (for example when a JS callback wakes a `ruio` task).
pub fn register_wake_hook(engine_id: u64, hook: Rc<dyn Fn()>) {
    WAKE_HOOKS.with(|hooks| {
        let mut hooks = hooks.borrow_mut();
        if let Some((_, slot)) = hooks.iter_mut().find(|(id, _)| *id == engine_id) {
            *slot = hook;
        } else {
            hooks.push((engine_id, hook));
        }
    });
}

/// Removes a previously installed wake hook for `engine_id`.
pub fn unregister_wake_hook(engine_id: u64) {
    let _ = WAKE_HOOKS.try_with(|hooks| {
        hooks.borrow_mut().retain(|(id, _)| *id != engine_id);
    });
}

struct Inner {
    id: u64,
    notified: Arc<AtomicBool>,
    timers: WakeTimers,
}

/// The JS host event-loop engine for `wasm32-unknown-unknown`.
///
/// Uses `performance.now()` as its monotonic clock and forwards [`Unpark`]
/// wakeups to the host driver's microtask scheduler. Blocking [`Engine::park`]
/// returns [`io::ErrorKind::Unsupported`] when no work is already ready,
/// because a browser/JS main thread cannot block synchronously.
pub struct WasmJs {
    inner: Rc<Inner>,
}

impl WasmJs {
    fn new() -> Self {
        Self {
            inner: Rc::new(Inner {
                id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
                notified: Arc::new(AtomicBool::new(false)),
                timers: WakeTimers::default(),
            }),
        }
    }
}

impl Drop for WasmJs {
    fn drop(&mut self) {
        unregister_wake_hook(self.inner.id);
    }
}

impl fmt::Debug for WasmJs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WasmJs")
            .field("id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

impl Engine for WasmJs {
    type Builder = Builder;
    type Unparker = Unparker;
    type Entered = Entered;

    const SPINS: bool = false;

    fn id(&self) -> u64 {
        self.inner.id
    }

    fn monotonic_now() -> Duration {
        host::monotonic_now()
    }

    fn submit(&self) -> io::Result<()> {
        self.inner.timers.fire_due(Self::monotonic_now);
        Ok(())
    }

    fn has_work(&self) -> bool {
        self.inner.notified.load(Ordering::Acquire)
            || self
                .inner
                .timers
                .window()
                .is_some_and(|w| w.earliest() <= Self::monotonic_now())
    }

    fn park(&self, timeout: Option<Duration>) -> io::Result<()> {
        let now = Self::monotonic_now();
        let after = timeout.map(|t| now.saturating_add(t));
        let until = match (after, self.inner.timers.window().map(Window::roundest)) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        if self.inner.notified.swap(false, Ordering::SeqCst)
            || until.is_some_and(|deadline| deadline <= now)
        {
            self.inner.timers.fire_due(Self::monotonic_now);
            return Ok(());
        }
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "cannot synchronously block on a JS host event loop; drive tasks via ruio::wasm::spawn_local or future_to_promise",
        ))
    }

    fn wake_at(&self, deadline: Duration) -> io::Result<()> {
        self.inner.timers.request(Window::new(deadline, deadline));
        Ok(())
    }

    fn timer_fired(&self) -> bool {
        self.inner.timers.timer_fired()
    }

    fn set_wheel_wake(&self, window: Option<Window>) -> io::Result<()> {
        self.inner.timers.set_wheel(window);
        Ok(())
    }

    fn wheel_fired(&self) -> bool {
        self.inner.timers.wheel_fired()
    }

    fn unparker(&self) -> Unparker {
        Unparker {
            engine_id: self.inner.id,
            notified: Arc::clone(&self.inner.notified),
        }
    }

    fn enter(&self) -> Entered {
        CURRENT_ID.with(|id| {
            let prev = id.replace(self.inner.id);
            Entered {
                prev,
                _thread: PhantomData,
            }
        })
    }
}

thread_local! {
    static CURRENT_ID: Cell<u64> = const { Cell::new(0) };
}

/// Returns the engine ID of the currently entered [`WasmJs`] runtime, if any.
pub fn current_engine_id() -> Option<u64> {
    CURRENT_ID.with(|id| {
        let v = id.get();
        (v != 0).then_some(v)
    })
}

/// Configures and creates a [`WasmJs`] engine.
#[derive(Clone, Debug, Default)]
pub struct Builder {
    _private: (),
}

impl Builder {
    /// A builder with the default configuration.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Build for Builder {
    type Engine = WasmJs;

    fn shutdown_timeout(self, _timeout: Duration) -> Self {
        self
    }

    fn build(&self) -> io::Result<WasmJs> {
        Ok(WasmJs::new())
    }
}

/// Wakes a [`WasmJs`] engine and schedules a JS microtask turn on its host
/// driver.
#[derive(Clone, Debug)]
pub struct Unparker {
    engine_id: u64,
    notified: Arc<AtomicBool>,
}

impl Unpark for Unparker {
    fn unpark(&self) {
        self.notified.store(true, Ordering::SeqCst);
        invoke_wake_hook(self.engine_id);
    }
}

/// Keeps a [`WasmJs`] engine current on its thread until dropped.
#[derive(Debug)]
#[must_use = "the engine is current only until the guard is dropped"]
pub struct Entered {
    prev: u64,
    _thread: PhantomData<Rc<()>>,
}

impl Drop for Entered {
    fn drop(&mut self) {
        let _ = CURRENT_ID.try_with(|id| id.set(self.prev));
    }
}
