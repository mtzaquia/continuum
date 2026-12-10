@testable import Continuum

extension LocalSource {
    /// Reads the fixture until its first persisted write. A subsequent read
    /// returns that write, including a persisted nil.
    static func testStore(
        _ initial: @escaping @Sendable () async throws -> Space.Snapshot?
    ) -> Self {
        let store = FixtureStore<Space.Snapshot>()
        return Self {
            if let stored = await store.written { return stored }
            return try await initial()
        } persist: { snapshot in
            await store.write(snapshot)
        }
    }
}

private actor FixtureStore<Snapshot: Sendable> {
    private(set) var written: Snapshot??

    func write(_ snapshot: Snapshot?) {
        written = .some(snapshot)
    }
}
