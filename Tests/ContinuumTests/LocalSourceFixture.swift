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
        return Self {
            if let stored = await store.written { return stored }
            return try await initial()
        } persist: { snapshot in
            await store.write(snapshot)
            return snapshot
        }
    }

    /// Adapts optional storage used by existing nonoptional test fixtures.
    static func optionalFixture(
        _ read: @escaping @Sendable () async throws -> Snapshot?,
        persist: @escaping @Sendable (Snapshot?) async throws -> Void
    ) -> Self {
        Self { try await Availability(fixture: read()) } persist: { snapshot in
            switch snapshot {
            case .available(let value): try await persist(.some(value))
            case .unavailable: try await persist(nil)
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
    init(fixture: Value?) {
        if let fixture { self = .available(fixture) } else { self = .unavailable }
    }
}

nonisolated func indexedInts(_ values: [Int]) -> IdentifiedArray<Int, Int> {
    IdentifiedArray(values, id: \.self, uniquingIDsWith: { _, latest in latest })
}
