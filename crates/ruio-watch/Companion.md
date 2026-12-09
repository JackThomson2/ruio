# WatchConnectivity on iPhone and Apple Watch

Enable the `companion` feature of `ruio-watch` in both halves of a paired
iOS/watchOS app. `ruio_watch::companion::Session` uses the platform's default
`WCSession`; no network service is needed.
Build each half for its Apple target with the corresponding Xcode SDK and
embed the Rust code in the appropriately signed app. The bridge is opt-in:
linking the crate does not install a delegate. For a native app that already
owns the delegate, use `companion::channel` and feed the `Input` yourself
instead of opening a second session.

Create a private receive directory in the app sandbox (for example, under
Application Support), on the same filesystem as the framework's temporary
receive directory. In the launch path on the main thread:

```rust,ignore
use std::num::NonZeroU16;
use ruio_watch::companion::Session;

// receive_dir already exists and is writable.
let (session, inbox, reports) =
    Session::open(&receive_dir, NonZeroU16::new(64).unwrap())?;
```

Keep `session` in main-thread app state. Open early so the app can receive
background deliveries after launch. Do not assign `WCSession.delegate` elsewhere
while the bridge is installed. `open` refuses an existing delegate. It starts
activation asynchronously: use `session.status()` at the point of use, handle
`NotActivated`, and drain `reports.receiver` for activation errors. Do not spin
or block the app's run loop waiting for activation. On the iPhone, the bridge
requests reactivation after the old watch's session deactivates.

Move `inbox` and `reports` to app tasks as appropriate. Await
`inbox.context.changed()` and read the latest value with
`inbox.context.borrow_and_update()`; copy what you need and drop the guard before
awaiting anything. Await `inbox.deliveries.recv()` and `reports.receiver.recv()`
in separate tasks or select between them. Keep the app alive and honor the
platform's background execution rules; this crate does not schedule background
launches or complete WatchKit background tasks for you.

| Main-thread call | Meaning of `Ok(())` |
| --- | --- |
| `update_context(bytes)` | A replacement application context was accepted locally. Intermediate updates may be skipped. |
| `transfer_user_info(bytes)` | An ordered background user-info transfer was queued locally, independent of reachability. |
| `transfer_file(path, metadata)` | A background file transfer was queued locally. Pass an absolute path to a readable file and keep it unchanged until its framework completion. |
| `send_message(bytes)` | A one-way immediate message was submitted while the counterpart appeared reachable. Reachability can change immediately, and the asynchronous error handler can still report failure. |

None of these return values acknowledges peer receipt or processing.
`Report::FileFinished` carries the framework's result and reported file path;
use distinct spool paths for simultaneously outstanding files. Message and
user-info failures are asynchronous reports by transport, not per-request
results. Reports can also relate to background transfers submitted during an
earlier app launch. If processing must be confirmed or retried, include
application-level IDs and acknowledgements in your protocol; both halves must
agree on their meaning. The bridge uses `NSData` under the dictionary key
`ruio.watch.data` for context, user info and optional file metadata, and raw
`NSData` with no reply handler for immediate messages. Empty bytes are valid.
Empty application-context dictionaries are ignored. Apps using the bridge
should use `update_context(&[])` if their protocol needs an explicit empty
snapshot.

## Queues, files and shutdown

- Context is a single latest value. A coalesced wake reads the framework's
  latest snapshot away from the delegate queue, so holding a watch read guard
  does not hold up framework callbacks. Snapshots have no ordering guarantee
  relative to the delivery FIFO; after a watch switch the previous value may
  be visible until a new snapshot arrives.
- The FIFO is bounded in items, not bytes. Full or closed receivers reject new
  deliveries; the bridge reports the rejection locally, not to the sender.
  WatchConnectivity imposes its own payload and transfer limits. The bridge
  does not bound or persist the platform's outbound queue.
- A file is renamed to `<receive-dir>/<uuid>/file` before the delegate returns.
  No content is read or copied in the callback. A full/closed inbox, invalid
  payload or failed move rejects the file; the framework removes the temporary
  source. Once moved, the file is yours even if the inbox is dropped before
  you read the notification. Remove the file and its enclosing UUID directory
  after use and sweep unconsumed files on restart. There is no disk quota or
  replay of moves or metadata.
- Reports have a separate bounded queue so a full delivery queue doesn't
  suppress its own diagnostic. Monitor `reports.unreported()` for reports
  that could not be enqueued or for caught Rust callback panics. Use normal,
  nonblocking executor wakers for the receivers.
- Dropping `Session` detaches its delegate; it neither cancels the framework's
  queued transfers nor waits for in-flight callbacks. In-flight callbacks and
  immediate-message error handlers can retain the old callback state and
  publish into its original channels. Do not rely on the drop as a delivery
  barrier or the channels closing immediately.

## Paired-device checks

Use a paired physical iPhone and Apple Watch with both app halves installed.
The Simulator does not support user-info or file transfer.

1. Launch each half; check that activation becomes visible asynchronously.
   Try opening a second bridge and verify `DelegateInUse`. If switching paired
   watches is available, check that the phone stops sending while inactive
   and reactivates for the newly selected watch.
2. Send several context updates while the peer is unreachable. When it
   reconnects, verify that the latest bytes replace the old snapshot. Queue
   numbered user-info transfers and verify their order after reconnection.
3. While reachable, exchange one-way messages in both directions. Make the
   peer unreachable and check local rejection or an asynchronous send error
   if reachability changed after submission.
4. Transfer a file with metadata. Read the received path after the delegate
   returns and compare the bytes and metadata; check the sender's separate
   framework completion report. Repeat with a capacity-one delivery queue
   already full, then with a dropped inbox, and verify a receive failure
   rather than a new FIFO item.
5. Drop the bridge while a send is pending and resume the app. Verify there is
   no stale delegate or crash; a framework completion is not a Rust delivery.

Apple references: [`WCSession`][session], [`WCSessionDelegate`][delegate],
[`transferFile`][file], and [`transferUserInfo`][info].

[session]: https://developer.apple.com/documentation/watchconnectivity/wcsession
[delegate]: https://developer.apple.com/documentation/watchconnectivity/wcsessiondelegate
[file]: https://developer.apple.com/documentation/watchconnectivity/wcsession/transferfile(_:metadata:)
[info]: https://developer.apple.com/documentation/watchconnectivity/wcsession/transferuserinfo(_:)
