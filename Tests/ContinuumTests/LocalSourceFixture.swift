@testable import Continuum

extension LocalSource {
    /// Reads the fixture until its first persisted write. A subsequent read
    /// returns that write, including a persisted nil.
    static func testStore(
        _ initial: @escaping @Sendable () async throws -> Snapshot?
    ) -> Self {
        availabilityFixture { try await Availability(fixture: initial()) }
    }

    static func availabilityFixture(
        _ initial: @escaping @Sendable () async throws -> Availability<Snapshot>
    ) -> Self {
        let store = FixtureStore<Snapshot>()
        return .read {
            if let stored = await store.written { return stored }
            return try await initial()
        } write: { request in
            let snapshot = request.cacheValue
            await store.write(snapshot)
            return snapshot
        }
    }

    /// A custom store that merges incoming pages against its current contents.
    static func paginatedFixture<ID: SendableMetatype, Item>(
        _ read: @escaping @Sendable () async throws -> Snapshot?,
        write: @escaping @Sendable (Snapshot?) async throws -> Void
    ) -> PaginatedLocalSource<Snapshot> where Snapshot == IdentifiedArray<ID, Item> {
        .read { try await Availability(fixture: read()) } write: { change in
            let snapshot: Snapshot?
            switch change {
            case .initialPage(let value), .replace(.available(let value)):
                snapshot = value
            case .nextPage(let page):
                var items = try await read() ?? page
                for item in page { items.updateOrAppend(item) }
                snapshot = items
            case .reset, .replace(.unavailable):
                snapshot = nil
            }
            try await write(snapshot)
            return Availability(fixture: snapshot)
        }
    }

    /// Adapts optional storage used by existing nonoptional test fixtures.
    static func optionalFixture(
        _ read: @escaping @Sendable () async throws -> Snapshot?,
        write: @escaping @Sendable (Snapshot?) async throws -> Void
    ) -> Self {
        .read { try await Availability(fixture: read()) } write: { request in
            let snapshot = request.cacheValue
            switch snapshot {
            case .available(let value): try await write(.some(value))
            case .unavailable: try await write(nil)
            }
            return snapshot
        }
    }
}

private actor FixtureStore<Snapshot: Sendable> {
    private(set) var written: Availability<Snapshot>?

    func write(_ snapshot: Availability<Snapshot>) {
        written = snapshot
    }
}

extension Availability {
    nonisolated init(fixture: Value?) {
        if let fixture { self = .available(fixture) } else { self = .unavailable }
    }
}

nonisolated func indexedInts(_ values: [Int]) -> IdentifiedArray<Int, Int> {
    IdentifiedArray(values, id: \.self, uniquingIDsWith: { _, latest in latest })
}

extension LocalWrite {
    /// Test caches evict the stored snapshot on reset.
    nonisolated var cacheValue: Availability<Snapshot> {
        switch self {
        case .replace(let snapshot): snapshot
        case .reset: .unavailable
        }
    }
}
