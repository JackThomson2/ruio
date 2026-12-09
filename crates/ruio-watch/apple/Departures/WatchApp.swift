import Foundation
import OSLog
import SwiftUI

// Rust's handle accepts submissions from any thread. ARC keeps it open while
// the SwiftUI scene can start work and releases it once the scene is gone.
final class DeparturesWorker: @unchecked Sendable {
    private let app: OpaquePointer

    init?() {
        guard let app = departures_open() else { return nil }
        self.app = app
    }

    deinit { departures_close(app) }

    func start(input: URL, reply: RuioWatchRefreshReply) -> OpaquePointer? {
        input.path.withCString { departures_start(app, $0, reply) }
    }
}

extension Scene {
    func departuresRefresh(worker: DeparturesWorker, input: URL, snapshot: URL) -> some Scene {
        backgroundTask(.appRefresh("departures")) { _ in
            do {
                try await refreshComplication(at: snapshot, kind: Timetable.kind) { data in
                    _ = try Timetable.decode(data)
                } start: { reply in
                    worker.start(input: input, reply: reply)
                }
            } catch is CancellationError {
                // The last published timeline remains valid.
            } catch {
                Logger().error("Departures refresh failed: \(error.localizedDescription)")
            }
        }
    }
}
