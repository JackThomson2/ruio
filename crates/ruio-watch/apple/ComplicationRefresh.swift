import Foundation
import WidgetKit

public enum ComplicationRefreshError: Error {
    case notStarted
    case failed(String)
}

// Registration, the Rust callback and Swift cancellation can arrive in any
// order. No continuation or FFI code runs with the lock held.
private final class PendingRefresh: @unchecked Sendable {
    private let lock = NSLock()
    private var ended = false
    private var waiting: CheckedContinuation<Data, Error>?
    private var job: OpaquePointer?

    func begin(_ continuation: CheckedContinuation<Data, Error>) -> Bool {
        lock.lock()
        if ended {
            lock.unlock()
            continuation.resume(throwing: CancellationError())
            return false
        }
        waiting = continuation
        lock.unlock()
        return true
    }

    func attach(_ token: OpaquePointer) {
        lock.lock()
        if ended {
            lock.unlock()
            ruio_watch_refresh_dispose(token)
        } else {
            job = token
            lock.unlock()
        }
    }

    func finish(_ result: Result<Data, Error>) {
        lock.lock()
        guard !ended else { lock.unlock(); return }
        ended = true
        let token = job
        let continuation = waiting
        job = nil
        waiting = nil
        lock.unlock()
        if let token { ruio_watch_refresh_dispose(token) }
        continuation?.resume(with: result)
    }
}

/// Run one job during a SwiftUI background task. `start` must return promptly.
/// A non-nil token transfers the reply to Rust; nil refuses it without ever
/// invoking its callback. Expiration releases the Swift waiter immediately,
/// without depending on a suspended runtime to acknowledge cancellation.
public func watchRefreshBytes(
    start: (RuioWatchRefreshReply) -> OpaquePointer?
) async throws -> Data {
    let pending = PendingRefresh()
    return try await withTaskCancellationHandler {
        try await withCheckedThrowingContinuation { continuation in
            guard pending.begin(continuation) else { return }
            let retained = Unmanaged.passRetained(pending)
            let reply = RuioWatchRefreshReply(context: retained.toOpaque()) {
                context, status, bytes, count in
                let pending = Unmanaged<PendingRefresh>.fromOpaque(context).takeRetainedValue()
                switch status {
                case 0: pending.finish(.success(Data(bytes: bytes, count: count)))
                case 1: pending.finish(.failure(CancellationError()))
                default:
                    let message = String(decoding: UnsafeBufferPointer(start: bytes, count: count),
                                         as: UTF8.self)
                    pending.finish(.failure(ComplicationRefreshError.failed(message)))
                }
            }
            if let job = start(reply) {
                pending.attach(job)
            } else {
                retained.release()
                pending.finish(.failure(ComplicationRefreshError.notStarted))
            }
        }
    } onCancel: {
        pending.finish(.failure(CancellationError()))
    }
}

/// Validate and atomically replace the last good snapshot in an App Group
/// container, then ask WidgetKit to read it. A reload request is not a
/// scheduled wakeup, nor does it guarantee an immediate redraw.
public func refreshComplication(
    at url: URL, kind: String,
    validate: (Data) throws -> Void,
    start: (RuioWatchRefreshReply) -> OpaquePointer?
) async throws {
    let bytes = try await watchRefreshBytes(start: start)
    try Task.checkCancellation()
    try validate(bytes)
    try Task.checkCancellation()
    try bytes.write(to: url, options: .atomic)
    WidgetCenter.shared.reloadTimelines(ofKind: kind)
}
