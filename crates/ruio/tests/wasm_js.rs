//! Integration tests for the browser / JS host event-loop runtime
//! (`wasm32-unknown-unknown` with `--cfg ruio_engine="js"`).
#![cfg(ruio_wasm_js)]

use std::time::Duration;

use ruio::io::AsyncRead;
use ruio::wasm::{JsFuture, ReadableStream, future_to_promise, spawn_local};
use ruio_wasm_js::js_sys::{self, Function, Promise};
use ruio_wasm_js::wasm_bindgen::JsValue;
use wasm_bindgen_test::wasm_bindgen_test;

#[wasm_bindgen_test]
async fn spawn_local_timers_and_channels_run_on_js_loop() {
    let (tx, mut rx) = ruio::sync::mpsc::channel(4);
    let started = ruio::time::Instant::now();
    let task = spawn_local(async move {
        ruio::time::sleep(Duration::from_millis(20)).await;
        tx.send(42u32).await.unwrap();
        "done"
    });
    assert_eq!(rx.recv().await, Some(42));
    assert!(started.elapsed() >= Duration::from_millis(15));
    assert_eq!(task.await.unwrap(), "done");
}

#[wasm_bindgen_test]
async fn future_to_promise_and_js_future_round_trip() {
    let promise = future_to_promise(async {
        ruio::time::sleep(Duration::from_millis(10)).await;
        let resolved = JsFuture::from(Promise::resolve(&JsValue::from_f64(7.0)))
            .await
            .unwrap();
        Ok(JsValue::from_f64(resolved.as_f64().unwrap() * 6.0))
    });
    let value = JsFuture::from(promise).await.unwrap();
    assert_eq!(value.as_f64(), Some(42.0));
}

#[wasm_bindgen_test]
async fn interval_ticks_on_single_js_timeout() {
    let promise = future_to_promise(async {
        let mut ticks = ruio::time::interval(Duration::from_millis(10));
        let first = ticks.tick().await;
        let second = ticks.tick().await;
        let third = ticks.tick().await;
        assert_eq!(second - first, Duration::from_millis(10));
        assert_eq!(third - second, Duration::from_millis(10));
        Ok(JsValue::TRUE)
    });
    assert_eq!(JsFuture::from(promise).await.unwrap(), JsValue::TRUE);
}

#[wasm_bindgen_test]
async fn readable_stream_implements_ruio_async_read() {
    let make_stream = Function::new_no_args(
        "return new ReadableStream({
            start(controller) {
                controller.enqueue(new Uint8Array([104, 101, 108, 108, 111]));
                controller.enqueue(new Uint8Array([32, 119, 97, 115, 109]));
                controller.close();
            }
        });",
    );
    let js_stream = make_stream.call0(&js_sys::global()).unwrap();
    let promise = future_to_promise(async move {
        let stream = ReadableStream::from_js(&js_stream).unwrap();
        let (res, bytes) = stream.read_to_end(Vec::new()).await;
        assert_eq!(res.unwrap(), 10);
        assert_eq!(&bytes, b"hello wasm");
        Ok(JsValue::TRUE)
    });
    assert_eq!(JsFuture::from(promise).await.unwrap(), JsValue::TRUE);
}
