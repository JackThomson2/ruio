import Foundation
import SwiftUI
import WidgetKit

// Shared by the watch app and widget extension; it contains no Rust calls.
struct Timetable: Decodable {
    static let kind = "departures"
    let departures: [Date]

    static func decode(_ data: Data) throws -> Self {
        let decoder = JSONDecoder()
        decoder.dateDecodingStrategy = .secondsSince1970
        let table = try decoder.decode(Self.self, from: data)
        guard zip(table.departures, table.departures.dropFirst()).allSatisfy({ $0.0 < $0.1 })
        else { throw CocoaError(.fileReadCorruptFile) }
        return table
    }
}

struct DepartureEntry: TimelineEntry {
    let date: Date
    let next: Date?
}

struct DeparturesProvider: TimelineProvider {
    let snapshot: URL

    func placeholder(in context: Context) -> DepartureEntry {
        DepartureEntry(date: .now, next: .now.addingTimeInterval(600))
    }

    private func entries() -> [DepartureEntry] {
        let now = Date.now
        let table = try? Timetable.decode(Data(contentsOf: snapshot))
        let future = (table?.departures ?? []).drop(while: { $0 <= now })
        var entries = [DepartureEntry(date: now, next: future.first)]
        for i in future.indices {
            let after = future.index(after: i)
            entries.append(DepartureEntry(date: future[i],
                                          next: after == future.endIndex ? nil : future[after]))
        }
        return entries
    }

    func getSnapshot(in context: Context, completion: @escaping (DepartureEntry) -> Void) {
        completion(entries()[0])
    }

    func getTimeline(in context: Context, completion: @escaping (Timeline<DepartureEntry>) -> Void) {
        completion(Timeline(entries: entries(), policy: .never))
    }
}

struct DeparturesWidget: Widget {
    let snapshot: URL

    var body: some WidgetConfiguration {
        StaticConfiguration(kind: Timetable.kind, provider: DeparturesProvider(snapshot: snapshot)) {
            entry in
            if let next = entry.next {
                Text(next, style: .timer)
            } else {
                Text("No departures")
            }
        }
        .configurationDisplayName("Departures")
        .description("Time until the next scheduled departure.")
        .supportedFamilies([.accessoryRectangular])
    }
}
