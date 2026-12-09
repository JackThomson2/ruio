import Foundation

// Simulator executable, not a source of either app target.
@main
struct Smoke {
    static func main() async throws {
        guard let worker = DeparturesWorker() else { throw ComplicationRefreshError.notStarted }
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: dir) }
        let input = dir.appendingPathComponent("incoming")
        let snapshot = dir.appendingPathComponent("published")
        let first = Data(#"{"departures":[2000000000,2000000600]}"#.utf8)
        try first.write(to: input)
        let bytes = try await watchRefreshBytes { worker.start(input: input, reply: $0) }
        precondition(bytes == first)

        try bytes.write(to: snapshot)
        try Data("incomplete".utf8).write(to: input)
        do {
            try await refreshComplication(at: snapshot, kind: Timetable.kind) {
                _ = try Timetable.decode($0)
            } start: {
                worker.start(input: input, reply: $0)
            }
            fatalError("published a corrupt timetable")
        } catch is DecodingError {}
        let saved = try Data(contentsOf: snapshot)
        precondition(saved == first)

        let cancelled = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await watchRefreshBytes { _ in fatalError("started after cancellation") }
        }
        do {
            _ = try await cancelled.value
            fatalError("ignored cancellation")
        } catch is CancellationError {}
    }
}
