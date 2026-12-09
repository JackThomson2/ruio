# ruio-watch

Use this optional crate from the watch app's Rust library (and the phone's,
for companion transfers). No other ruio crate depends on it. Enable just
the features you need; none are enabled by default:

| Feature | Application integration |
|---|---|
| [`companion`](Companion.md) | Exchange replaceable state, queued transfers and immediate messages with the paired app. |
| [`motion`](Motion.md) | Receive bounded accelerometer batches from a supported watch during an authorized workout. |
| `refresh` | Run one cancellable job during a watchOS grant and publish a complication snapshot. |

The host app, not the executor, owns the system's sessions, entitlements
and background execution time.

## Complications: one job per refresh, no ticking runtime

The `departures` example reads a small timetable supplied by the app. On a
SwiftUI background refresh it hands one job to a ruio worker. Swift validates
the returned bytes, atomically replaces the widget's snapshot, then requests
a timeline reload. The extension reads that snapshot and emits a dated entry
for each departure, plus a final empty entry. It can display a countdown
without running either the app or the extension once a second.

To embed the example in a watchOS 9+ SwiftUI app and WidgetKit extension:

1. Build the Rust library on a Mac with Xcode, for example
   `cargo build --release --locked -p ruio-watch --features refresh --example departures --target aarch64-apple-watchos`.
   Pick the device or simulator target [appropriate to your Watch](../../README.md#status).
   Link `libdepartures.a` from the target's `release/examples` directory into
   the **app** target. Import `apple/Departures/Departures.h` in its bridging
   header. If embedding Rust already, use `refresh::start` with the handle of
   the runtime your app already drives instead of starting the sample worker.
2. Add `apple/ComplicationRefresh.swift` and `apple/Departures/WatchApp.swift`
   to the app. Add `apple/Departures/Timetable.swift` to both targets. Do not
   include `Smoke.swift` in either. Grant both targets the same App Group.
3. Get the group's container with
   `FileManager.default.containerURL(forSecurityApplicationGroupIdentifier:)`.
   Use two **different** files: the incoming timetable, written atomically by
   your data source, and the published snapshot, written only by refresh.
   The input is UTF-8 JSON with Unix seconds in strictly increasing order,
   e.g. `{"departures":[2000000000,2000000600]}`. The example limits it to
   64 KiB. In the widget's `WidgetBundle`, include
   `DeparturesWidget(snapshot: snapshotURL)`. The widget does not link Rust.
4. Create one `DeparturesWorker()` off the main thread during app startup.
   Handle a nil result and retain the worker. Apply
   `.departuresRefresh(worker: worker, input: inputURL, snapshot: snapshotURL)`
   to the watch app's scene. To request a grant from the active watch app:

   ```swift
   WKApplication.shared().scheduleBackgroundRefresh(
       withPreferredDate: preferredDate, userInfo: "departures" as NSString
   ) { error in
       if let error { Logger().error("Refresh request: \(error.localizedDescription)") }
   }
   ```

   Import WatchKit and OSLog in the scheduling file. The identifier matches
   `.appRefresh("departures")`. watchOS budgets grants and keeps one pending
   request; a new request replaces the previous one. Schedule again when
   needed, not from a repeating Rust timer. The host can also publish on a
   foreground update. Serialize publications to the same snapshot.

SwiftUI considers the grant complete when the async handler returns. Swift
cancellation releases the waiter and asks ruio to abort the task; it does not
wait for an already-running blocking read. Only the publisher mutates the
snapshot. Cancellation before publication or a failed read/validation leaves
the previous timeline intact. Once the atomic write has started it may finish.
Persist progress incrementally if substituting work with side effects.

`ci/simulator.sh watchos` compiles and links the Swift host against the Rust
example and checks a successful read, a corrupt update and cancellation. On a
physical Watch, add the complication to the active face, publish a timetable
with two near-future departures, lower the wrist and check both transitions.
Then supply an invalid update and confirm the previous snapshot remains.
Neither background scheduling nor `reloadTimelines` promises a redraw at a
particular instant.
