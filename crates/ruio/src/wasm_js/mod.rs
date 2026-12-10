//! Browser and JS host event-loop integration for `wasm32-unknown-unknown`
//! (`--cfg ruio_engine="js"`).
//!
//! Because a JS host main thread cannot block synchronously, [`spawn_local`]
//! and [`future_to_promise`] drive a thread-local `ruio` [`Runtime`](crate::Runtime)
//! through a single reused `queueMicrotask` callback and a single `setTimeout`
//! timer backing the entire user-space timing wheel.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker, ready};
use std::time::Duration;

use ruio_engine::Window;
use ruio_wasm_js::host;
use ruio_wasm_js::js_sys::{self, Function, Object, Promise, Reflect, Uint8Array};
use ruio_wasm_js::wasm_bindgen::JsCast;
use ruio_wasm_js::wasm_bindgen::closure::Closure;
use ruio_wasm_js::wasm_bindgen::prelude::*;

use crate::JoinHandle;
use crate::buf::{BufResult, IoBufMut};
use crate::io::AsyncRead;

/// Maximum consecutive microtask turns before yielding to a macrotask
/// (`setTimeout(..., 0)`) so rendering and host I/O callbacks are never starved.
const MAX_MICROTASK_STREAK: u32 = 8;

/// Host-driven runtime state kept alive on the JS thread.
struct HostDriver {
    runtime: crate::Runtime,
    scheduled: Cell<bool>,
    microtask_streak: Cell<u32>,
    timer_handle: RefCell<Option<JsValue>>,
    armed_deadline: Cell<Option<Duration>>,
    microtask_cb: RefCell<Option<Closure<dyn FnMut()>>>,
    timer_cb: RefCell<Option<Closure<dyn FnMut()>>>,
}

impl HostDriver {
    fn new() -> Rc<Self> {
        let runtime = crate::Runtime::new().expect("WasmJs runtime builds");
        let engine_id = runtime
            .block_on(async { ruio_wasm_js::current_engine_id().expect("WasmJs engine entered") });

        let driver = Rc::new(Self {
            runtime,
            scheduled: Cell::new(false),
            microtask_streak: Cell::new(0),
            timer_handle: RefCell::new(None),
            armed_deadline: Cell::new(None),
            microtask_cb: RefCell::new(None),
            timer_cb: RefCell::new(None),
        });

        let for_micro = Rc::clone(&driver);
        *driver.microtask_cb.borrow_mut() = Some(Closure::new(move || {
            for_micro.on_microtask();
        }));

        let for_timer = Rc::clone(&driver);
        *driver.timer_cb.borrow_mut() = Some(Closure::new(move || {
            for_timer.on_timer();
        }));

        let for_wake = Rc::clone(&driver);
        ruio_wasm_js::register_wake_hook(
            engine_id,
            Rc::new(move || {
                for_wake.schedule_microtask();
            }),
        );

        driver
    }

    fn schedule_microtask(&self) {
        if self.scheduled.replace(true) {
            return;
        }
        let streak = self.microtask_streak.get();
        let cb_ref = self.microtask_cb.borrow();
        let Some(cb) = cb_ref.as_ref() else {
            return;
        };
        let func: &Function = cb.as_ref().unchecked_ref();
        if streak >= MAX_MICROTASK_STREAK {
            self.microtask_streak.set(0);
            let _ = host::set_timeout(func, Duration::ZERO);
        } else {
            self.microtask_streak.set(streak + 1);
            host::queue_microtask(func);
        }
    }

    fn on_microtask(&self) {
        self.scheduled.set(false);
        self.drive();
    }

    fn on_timer(&self) {
        *self.timer_handle.borrow_mut() = None;
        self.armed_deadline.set(None);
        self.microtask_streak.set(0);
        self.drive();
    }

    fn drive(&self) {
        // Avoid re-entrancy if already inside `turn()`.
        if crate::try_handle().is_some() {
            self.schedule_microtask();
            return;
        }
        let (has_ready, next_wake) = self.runtime.turn().expect("WasmJs turn failed");
        self.sync_timer(next_wake);
        if has_ready {
            self.schedule_microtask();
        } else {
            self.microtask_streak.set(0);
        }
    }

    fn sync_timer(&self, window: Option<Window>) {
        let target = window.map(Window::roundest);
        if target == self.armed_deadline.get() && self.timer_handle.borrow().is_some() {
            return;
        }
        if let Some(old) = self.timer_handle.borrow_mut().take() {
            host::clear_timeout(&old);
        }
        self.armed_deadline.set(target);
        let Some(deadline) = target else {
            return;
        };
        let now = host::monotonic_now();
        let delay = deadline.saturating_sub(now);
        if delay.is_zero() {
            self.armed_deadline.set(None);
            self.schedule_microtask();
            return;
        }
        let cb_ref = self.timer_cb.borrow();
        if let Some(cb) = cb_ref.as_ref() {
            let func: &Function = cb.as_ref().unchecked_ref();
            let id = host::set_timeout(func, delay);
            *self.timer_handle.borrow_mut() = Some(id);
        }
    }
}

thread_local! {
    static HOST_DRIVER: Rc<HostDriver> = HostDriver::new();
}

/// Spawns a `!Send` future onto the thread's JS host-driven `ruio` runtime.
///
/// May be called either from top-level JS callbacks or from inside an already
/// running task. Timers ([`crate::time::sleep`], [`crate::time::interval`]),
/// channels ([`crate::sync`]), and [`JsFuture`] all run cooperatively on the
/// JS microtask and timer queues.
pub fn spawn_local<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    HOST_DRIVER.with(|driver| {
        let handle = driver.runtime.spawn(future);
        if crate::try_handle().is_none() {
            driver.schedule_microtask();
        }
        handle
    })
}

/// Runs `future` on the thread's JS host-driven `ruio` runtime and returns a
/// JavaScript [`Promise`] resolving or rejecting with its output.
pub fn future_to_promise<F>(future: F) -> Promise
where
    F: Future<Output = Result<JsValue, JsValue>> + 'static,
{
    let mut future = Some(future);
    Promise::new(&mut |resolve, reject| {
        let fut = future.take().expect("Promise executor runs once");
        drop(spawn_local(async move {
            match fut.await {
                Ok(val) => {
                    let _ = resolve.call1(&JsValue::UNDEFINED, &val);
                }
                Err(err) => {
                    let _ = reject.call1(&JsValue::UNDEFINED, &err);
                }
            }
        }));
    })
}

type JsCallback = Closure<dyn FnMut(JsValue)>;

struct JsFutureState {
    result: Option<Result<JsValue, JsValue>>,
    waker: Option<Waker>,
    // Keep closures alive until settled or dropped.
    _callbacks: Option<(JsCallback, JsCallback)>,
}

/// A Rust [`Future`] that resolves when a JavaScript [`Promise`] settles.
#[must_use = "a JsFuture does nothing until polled"]
pub struct JsFuture {
    state: Rc<RefCell<JsFutureState>>,
}

impl From<Promise> for JsFuture {
    fn from(promise: Promise) -> Self {
        let state = Rc::new(RefCell::new(JsFutureState {
            result: None,
            waker: None,
            _callbacks: None,
        }));

        let on_resolve_state = Rc::clone(&state);
        let on_resolve = Closure::once(move |val: JsValue| {
            let waker = {
                let mut s = on_resolve_state.borrow_mut();
                s.result = Some(Ok(val));
                s._callbacks = None;
                s.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        });

        let on_reject_state = Rc::clone(&state);
        let on_reject = Closure::once(move |err: JsValue| {
            let waker = {
                let mut s = on_reject_state.borrow_mut();
                s.result = Some(Err(err));
                s._callbacks = None;
                s.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        });

        let _ = promise.then2(&on_resolve, &on_reject);
        // If the promise already settled synchronously (not possible in ES
        // Promises, which always settle asynchronously), avoid overwriting.
        let mut s = state.borrow_mut();
        if s.result.is_none() {
            s._callbacks = Some((on_resolve, on_reject));
        }
        drop(s);
        Self { state }
    }
}

impl Future for JsFuture {
    type Output = Result<JsValue, JsValue>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.state.borrow_mut();
        if let Some(res) = state.result.take() {
            return Poll::Ready(res);
        }
        if !state
            .waker
            .as_ref()
            .is_some_and(|w| w.will_wake(cx.waker()))
        {
            state.waker = Some(cx.waker().clone());
        }
        Poll::Pending
    }
}

impl fmt::Debug for JsFuture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JsFuture").finish_non_exhaustive()
    }
}

fn js_err(err: JsValue) -> io::Error {
    let msg = err
        .as_string()
        .or_else(|| {
            Reflect::get(&err, &JsValue::from_str("message"))
                .ok()
                .and_then(|v| v.as_string())
        })
        .unwrap_or_else(|| format!("{err:?}"));
    io::Error::other(msg)
}

/// Wraps a WHATWG `ReadableStream` (such as a `fetch` response body) as a
/// `ruio` [`AsyncRead`] byte source.
pub struct ReadableStream {
    reader: JsValue,
    pending_buf: RefCell<Vec<u8>>,
    pending_pos: Cell<usize>,
    ended: Cell<bool>,
}

impl ReadableStream {
    /// Acquires a default reader (`stream.getReader()`) on a WHATWG
    /// `ReadableStream` object.
    ///
    /// # Errors
    ///
    /// If `stream` has no callable `getReader` method or is already locked.
    pub fn from_js(stream: &JsValue) -> io::Result<Self> {
        let get_reader = Reflect::get(stream, &JsValue::from_str("getReader"))
            .map_err(js_err)?
            .dyn_into::<Function>()
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "value is not a WHATWG ReadableStream",
                )
            })?;
        let reader = get_reader.call0(stream).map_err(js_err)?;
        Ok(Self {
            reader,
            pending_buf: RefCell::new(Vec::new()),
            pending_pos: Cell::new(0),
            ended: Cell::new(false),
        })
    }

    fn read_next_promise(&self) -> io::Result<Promise> {
        let read_fn = Reflect::get(&self.reader, &JsValue::from_str("read"))
            .map_err(js_err)?
            .dyn_into::<Function>()
            .map_err(|_| io::Error::other("ReadableStreamDefaultReader missing read()"))?;
        read_fn
            .call0(&self.reader)
            .map_err(js_err)?
            .dyn_into::<Promise>()
            .map_err(|_| {
                io::Error::other("ReadableStreamDefaultReader.read() did not return Promise")
            })
    }
}

impl Drop for ReadableStream {
    fn drop(&mut self) {
        if let Ok(release) = Reflect::get(&self.reader, &JsValue::from_str("releaseLock"))
            && let Ok(func) = release.dyn_into::<Function>()
        {
            let _ = func.call0(&self.reader);
        }
    }
}

impl fmt::Debug for ReadableStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadableStream")
            .field("ended", &self.ended.get())
            .finish_non_exhaustive()
    }
}

/// Owned-buffer read future for [`ReadableStream`].
#[must_use = "a read does nothing until polled"]
pub struct ReadableStreamRead<'a, B> {
    stream: &'a ReadableStream,
    buf: Option<B>,
    in_flight: Option<JsFuture>,
}

impl<B> Unpin for ReadableStreamRead<'_, B> {}

impl<B: IoBufMut> Future for ReadableStreamRead<'_, B> {
    type Output = BufResult<usize, B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            let avail = this.stream.pending_buf.borrow().len() - this.stream.pending_pos.get();
            if avail > 0 {
                let mut buf = this
                    .buf
                    .take()
                    .expect("ReadableStreamRead polled after completion");
                let total = buf.bytes_total();
                let n = avail.min(total);
                let pos = this.stream.pending_pos.get();
                {
                    let src = this.stream.pending_buf.borrow();
                    // SAFETY: `IoBufMut::stable_mut_ptr` provides `total >= n` writable bytes.
                    unsafe {
                        std::ptr::copy_nonoverlapping(src[pos..].as_ptr(), buf.stable_mut_ptr(), n);
                    }
                }
                // SAFETY: the first `n` bytes were just initialized above.
                unsafe { buf.set_init(n) };
                let next_pos = pos + n;
                if next_pos >= this.stream.pending_buf.borrow().len() {
                    this.stream.pending_buf.borrow_mut().clear();
                    this.stream.pending_pos.set(0);
                } else {
                    this.stream.pending_pos.set(next_pos);
                }
                return Poll::Ready((Ok(n), buf));
            }
            if this.stream.ended.get() {
                let buf = this.buf.take().expect("buf present");
                return Poll::Ready((Ok(0), buf));
            }
            if this.in_flight.is_none() {
                match this.stream.read_next_promise() {
                    Ok(promise) => this.in_flight = Some(JsFuture::from(promise)),
                    Err(err) => {
                        let buf = this.buf.take().expect("buf present");
                        return Poll::Ready((Err(err), buf));
                    }
                }
            }
            let fut = this.in_flight.as_mut().expect("in_flight set");
            let settled = ready!(Pin::new(fut).poll(cx));
            this.in_flight = None;
            let chunk_obj = match settled {
                Ok(v) => v,
                Err(err) => {
                    this.stream.ended.set(true);
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Err(js_err(err)), buf));
                }
            };
            let done = Reflect::get(&chunk_obj, &JsValue::from_str("done"))
                .ok()
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if done {
                this.stream.ended.set(true);
                let buf = this.buf.take().expect("buf present");
                return Poll::Ready((Ok(0), buf));
            }
            let value = match Reflect::get(&chunk_obj, &JsValue::from_str("value")) {
                Ok(v) => v,
                Err(err) => {
                    let buf = this.buf.take().expect("buf present");
                    return Poll::Ready((Err(js_err(err)), buf));
                }
            };
            let array = Uint8Array::new(&value);
            let bytes = array.to_vec();
            if bytes.is_empty() {
                continue;
            }
            *this.stream.pending_buf.borrow_mut() = bytes;
            this.stream.pending_pos.set(0);
        }
    }
}

impl<B> fmt::Debug for ReadableStreamRead<'_, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadableStreamRead").finish_non_exhaustive()
    }
}

impl AsyncRead for ReadableStream {
    type Read<'a, B: IoBufMut>
        = ReadableStreamRead<'a, B>
    where
        Self: 'a;

    fn read<B: IoBufMut>(&self, buf: B) -> Self::Read<'_, B> {
        ReadableStreamRead {
            stream: self,
            buf: Some(buf),
            in_flight: None,
        }
    }
}

/// A message received over a [`WebSocket`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WebSocketMessage {
    /// A UTF-8 text frame.
    Text(String),
    /// A binary frame.
    Binary(Vec<u8>),
}

struct WsState {
    inbox: VecDeque<io::Result<WebSocketMessage>>,
    closed: bool,
    waker: Option<Waker>,
}

/// Async WebSocket client built over the host's global `WebSocket` API
/// (available in browsers, Web Workers, Node.js 22+, Deno, and Bun).
pub struct WebSocket {
    raw: JsValue,
    state: Rc<RefCell<WsState>>,
    _on_message: Closure<dyn FnMut(JsValue)>,
    _on_error: Closure<dyn FnMut(JsValue)>,
    _on_close: Closure<dyn FnMut(JsValue)>,
}

impl WebSocket {
    /// Opens a WebSocket connection to `url` and awaits the `open` event.
    ///
    /// # Errors
    ///
    /// If the host has no `WebSocket` constructor or the connection fails
    /// before opening.
    pub async fn connect(url: &str) -> io::Result<Self> {
        let ctor = Reflect::get(&js_sys::global(), &JsValue::from_str("WebSocket"))
            .map_err(js_err)?
            .dyn_into::<Function>()
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::Unsupported,
                    "global WebSocket constructor is unavailable in this JS host",
                )
            })?;
        let args = js_sys::Array::of1(&JsValue::from_str(url));
        let raw = Reflect::construct(&ctor, &args).map_err(js_err)?;
        let _ = Reflect::set(
            &raw,
            &JsValue::from_str("binaryType"),
            &JsValue::from_str("arraybuffer"),
        );

        let open_promise = Promise::new(&mut |resolve, reject| {
            let on_open = Closure::once(move |_: JsValue| {
                let _ = resolve.call0(&JsValue::UNDEFINED);
            });
            let on_err = Closure::once(move |e: JsValue| {
                let _ = reject.call1(&JsValue::UNDEFINED, &e);
            });
            let _ = Reflect::set(&raw, &JsValue::from_str("onopen"), on_open.as_ref());
            let _ = Reflect::set(&raw, &JsValue::from_str("onerror"), on_err.as_ref());
            on_open.forget();
            on_err.forget();
        });
        JsFuture::from(open_promise).await.map_err(js_err)?;

        let state = Rc::new(RefCell::new(WsState {
            inbox: VecDeque::new(),
            closed: false,
            waker: None,
        }));

        let msg_state = Rc::clone(&state);
        let on_message = Closure::new(move |ev: JsValue| {
            let data = Reflect::get(&ev, &JsValue::from_str("data")).unwrap_or(JsValue::UNDEFINED);
            let msg = if let Some(text) = data.as_string() {
                Ok(WebSocketMessage::Text(text))
            } else {
                let arr = Uint8Array::new(&data);
                Ok(WebSocketMessage::Binary(arr.to_vec()))
            };
            let waker = {
                let mut s = msg_state.borrow_mut();
                s.inbox.push_back(msg);
                s.waker.take()
            };
            if let Some(w) = waker {
                w.wake();
            }
        });

        let err_state = Rc::clone(&state);
        let on_error = Closure::new(move |ev: JsValue| {
            let waker = {
                let mut s = err_state.borrow_mut();
                s.inbox.push_back(Err(js_err(ev)));
                s.waker.take()
            };
            if let Some(w) = waker {
                w.wake();
            }
        });

        let close_state = Rc::clone(&state);
        let on_close = Closure::new(move |_: JsValue| {
            let waker = {
                let mut s = close_state.borrow_mut();
                s.closed = true;
                s.waker.take()
            };
            if let Some(w) = waker {
                w.wake();
            }
        });

        let _ = Reflect::set(&raw, &JsValue::from_str("onmessage"), on_message.as_ref());
        let _ = Reflect::set(&raw, &JsValue::from_str("onerror"), on_error.as_ref());
        let _ = Reflect::set(&raw, &JsValue::from_str("onclose"), on_close.as_ref());

        Ok(Self {
            raw,
            state,
            _on_message: on_message,
            _on_error: on_error,
            _on_close: on_close,
        })
    }

    /// Sends a UTF-8 text frame.
    pub fn send_text(&self, text: &str) -> io::Result<()> {
        let send = Reflect::get(&self.raw, &JsValue::from_str("send"))
            .map_err(js_err)?
            .dyn_into::<Function>()
            .map_err(|_| io::Error::other("WebSocket missing send()"))?;
        send.call1(&self.raw, &JsValue::from_str(text))
            .map_err(js_err)?;
        Ok(())
    }

    /// Sends a binary frame.
    pub fn send_bytes(&self, bytes: &[u8]) -> io::Result<()> {
        let send = Reflect::get(&self.raw, &JsValue::from_str("send"))
            .map_err(js_err)?
            .dyn_into::<Function>()
            .map_err(|_| io::Error::other("WebSocket missing send()"))?;
        let arr = Uint8Array::from(bytes);
        send.call1(&self.raw, &arr).map_err(js_err)?;
        Ok(())
    }

    /// Receives the next message, or `Ok(None)` once the socket closes.
    pub async fn recv(&self) -> io::Result<Option<WebSocketMessage>> {
        std::future::poll_fn(|cx| {
            let mut s = self.state.borrow_mut();
            if let Some(item) = s.inbox.pop_front() {
                return Poll::Ready(item.map(Some));
            }
            if s.closed {
                return Poll::Ready(Ok(None));
            }
            if !s.waker.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                s.waker = Some(cx.waker().clone());
            }
            Poll::Pending
        })
        .await
    }

    /// Initiates a clean WebSocket close.
    pub fn close(&self) -> io::Result<()> {
        let close = Reflect::get(&self.raw, &JsValue::from_str("close"))
            .map_err(js_err)?
            .dyn_into::<Function>()
            .map_err(|_| io::Error::other("WebSocket missing close()"))?;
        close.call0(&self.raw).map_err(js_err)?;
        Ok(())
    }
}

impl Drop for WebSocket {
    fn drop(&mut self) {
        let _ = Reflect::set(&self.raw, &JsValue::from_str("onmessage"), &JsValue::NULL);
        let _ = Reflect::set(&self.raw, &JsValue::from_str("onerror"), &JsValue::NULL);
        let _ = Reflect::set(&self.raw, &JsValue::from_str("onclose"), &JsValue::NULL);
        let _ = self.close();
    }
}

impl fmt::Debug for WebSocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocket").finish_non_exhaustive()
    }
}

/// Helper to construct a plain JS object (re-exported for callers building
/// browser option bags).
pub fn js_object() -> Object {
    Object::new()
}
