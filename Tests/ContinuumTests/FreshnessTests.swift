@testable import Continuum
import Testing

@Suite("Snapshot freshness", .timeLimit(.minutes(1)))
struct FreshnessTests {
    @Test("Configured bucket initializers default to unlimited cache reuse")
    func defaultFreshness() async throws {
        let service = Service()
        let remote = RemoteSource<Key<Int>, RemoteKind.Snapshot> { try await service.load() }

        let bucket = Bucket(Key<Int>("freshness.original"), remote: remote)
        try await bucket.load()
        #expect(bucket.latest.value == .available(1))
        try await bucket.load()
        #expect(bucket.latest.value == .available(1))

        let partitions = PartitionedBucket(
            Key<Int>("freshness.original.partitions"),
            partitionedBy: String.self,
            remote: { _ in remote }
        )
        try await partitions["first"].load()
        #expect(partitions["first"].latest.value == .available(2))
        try await partitions["first"].load()
        #expect(partitions["first"].latest.value == .available(2))
    }

    @Test("Cached loads reuse fresh memory and refresh at the exact boundary")
    func freshnessBoundary() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = makePartition(time: time, remote: RemoteSource { try await service.load() })

        try await bucket.load()
        #expect(bucket.latest.value == .available(1))
        time.advance(by: .seconds(9))
        try await bucket.load()
        #expect(bucket.latest.value == .available(1))
        #expect(service.calls == 1)
        time.advance(by: .seconds(1))
        #expect(bucket.value == .available(1))
        #expect(bucket.isLoaded)
        #expect(!bucket.isLoading)
        #expect(service.calls == 1)
        try await bucket.load()
        #expect(bucket.latest.value == .available(2))
        time.advance(by: .seconds(9))
        try await bucket.load()
        #expect(bucket.latest.value == .available(2))
        #expect(service.calls == 2)
    }

    @Test("Composition freshness validates only stale remote-backed inputs")
    func mixedCompositionFreshness() async {
        let time = TestTime()
        let shorter = Service()
        let longer = Service()
        let short = makePartition(time: time, staleAfter: .seconds(5), remote: RemoteSource { try await shorter.load() })
        let long = makePartition(time: time, staleAfter: .seconds(10), remote: RemoteSource { try await longer.load() })
        let local = Bucket(Key<Int>("freshness.composition.local"), local: .inMemory(initialValue: .available(7)))
        let composition = Composition {
            Input(short)
            Input(long)
            Input(local)
        } transform: { (short: Int, long: Int, local: Int) in [short, long, local] }

        await composition.load(using: .local)
        #expect(composition.latest.value == .unavailable)
        #expect(shorter.calls == 0)
        #expect(longer.calls == 0)

        await composition.load()
        #expect(composition.latest.value == .available([1, 1, 7]))
        time.advance(by: .seconds(5))

        await composition.load(using: .local)
        #expect(composition.latest.value == .available([1, 1, 7]))
        await composition.load()
        #expect(composition.latest.value == .available([2, 1, 7]))

        await composition.load(using: .remoteWhenAvailable)
        #expect(composition.latest.value == .available([3, 2, 7]))
        #expect(composition.error == nil)
        #expect(local.loadError == nil)
    }

    @Test("A relationship input forwards cached loads so its root applies freshness")
    func relationshipRootFreshness() async throws {
        let time = TestTime()
        let service = Service()
        let root: ValueBucket<[Int], RemoteKind.Snapshot> = Bucket(
            Key<[Int]>("freshness.relationship.root"),
            staleAfter: .seconds(10),
            now: { time.instant },
            remote: RemoteSource { [try await service.load()] }
        )
        let related = Bucket(
            IndexedKey<Int, Int>("freshness.relationship.related", indexedBy: { $0 }),
            local: LocalSource.testStore { [1, 2] }
        )
        try await root.load()
        try await related.load()
        let composition = Composition {
            Input(root).resolving(\.self, from: related)
        } transform: { $0.root }

        await composition.load()
        #expect(composition.latest.value == .available([1]))
        #expect(service.calls == 1)

        time.advance(by: .seconds(10))
        await composition.load()
        #expect(composition.latest.value == .available([2]))
        #expect(service.calls == 2)
    }

    @Test("Omitting freshness preserves unlimited memory and local cache reuse")
    func unlimited() async throws {
        let time = TestTime()
        let service = Service()
        let remote = makePartition(time: time, staleAfter: nil, remote: RemoteSource { try await service.load() })
        try await remote.load()
        #expect(remote.latest.value == .available(1))
        time.advance(by: .seconds(1_000_000))
        try await remote.load()
        #expect(remote.latest.value == .available(1))
        #expect(service.calls == 1)

        let local = Bucket(
            Key<Int>("freshness.unlimited"),
            local: LocalSource.testStore { 7 },
            remote: RemoteSource { try await service.load() }
        )
        try await local.load()
        #expect(local.latest.value == .available(7))
        #expect(service.calls == 1)
    }

    @Test("Zero freshness validates every cached load through the public API")
    func zeroDuration() async throws {
        let service = Service()
        let bucket = Bucket(
            Key<Int>("freshness.zero"),
            staleAfter: .zero,
            remote: RemoteSource { try await service.load() }
        )
        try await bucket.load()
        #expect(bucket.latest.value == .available(1))
        try await bucket.load()
        #expect(bucket.latest.value == .available(2))
    }

    @Test("Local-only buckets retain loaded and mutated snapshots")
    func localOnly() async throws {
        let local = Bucket(Key<Int>("freshness.local"), local: LocalSource.testStore { 7 })
        try await local.load()
        #expect(local.latest.value == .available(7))
        try await local.load()
        #expect(local.latest.value == .available(7))
        let memory = Bucket(Key<Int>("freshness.memory"), local: LocalSource.testStore { 0 })
        try await memory.load()
        try await memory.put(9)
        try await memory.load()
        #expect(memory.latest.value == .available(9))
    }

    @Test("Unvalidated local data stays readable while the first cached load validates remotely")
    func localValidation() async throws {
        let gate = RemoteGate()
        let service = Service(snapshot: 7)
        let bucket = Bucket(
            Key<Int>("freshness.disk"),
            staleAfter: .seconds(10),
            local: LocalSource.optionalFixture { await service.snapshot } persist: { try await service.persist($0) },
            remote: RemoteSource { try await gate.load() }
        )
        let loading = Task { try await bucket.load() }
        await until { gate.pending != nil }
        #expect(bucket.value == .available(7))
        #expect(bucket.isLoaded)
        #expect(bucket.isLoading)
        gate.finish(with: .success(8))
        try await loading.value
        #expect(bucket.value == .available(8))
        #expect(service.writes == [8])
        try await bucket.load()
        #expect(bucket.latest.value == .available(8))
        #expect(gate.calls == 1)
    }

    @Test("Stale callers share a refresh while keeping old values loaded")
    func sharedRefresh() async throws {
        let time = TestTime()
        let gate = RemoteGate()
        let bucket = makePartition(time: time, remote: RemoteSource { try await gate.load() })
        let initial = Task { try await bucket.load() }
        await until { gate.pending != nil }
        gate.finish(with: .success(1))
        _ = try await initial.value
        time.advance(by: .seconds(10))

        let first = Task { try await bucket.load() }
        await until { gate.pending != nil }
        let second = Task { try await bucket.load() }
        #expect(bucket.value == .available(1))
        #expect(bucket.isLoaded)
        #expect(bucket.isLoading)
        gate.finish(with: .success(2))
        try await first.value
        try await second.value
        #expect(bucket.value == .available(2))
        #expect(gate.calls == 2)
    }

    @Test("Failed stale refreshes preserve data and retry on the next cached load")
    func failedRefresh() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = makePartition(time: time, remote: RemoteSource { try await service.load() })
        try await bucket.load()
        time.advance(by: .seconds(10))
        service.failLoad = true
        await #expect(throws: Failure.self) { try await bucket.load() }
        #expect(bucket.value == .available(1))
        #expect(bucket.isLoaded)
        #expect(!bucket.isLoading)
        #expect(bucket.loadError is Failure)
        if case .available(1) = bucket.latest.value {} else {
            Issue.record("Expected the retained snapshot as the latest outcome")
        }
        service.failLoad = false
        try await bucket.load()
        #expect(bucket.latest.value == .available(3))
        #expect(bucket.loadError == nil)
    }

    @Test("Persistence must succeed before freshness restarts")
    func persistenceFailure() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = makePartition(
            time: time,
            local: LocalSource.optionalFixture { await service.snapshot } persist: { try await service.persist($0) },
            remote: RemoteSource { try await service.load() }
        )
        try await bucket.load()
        time.advance(by: .seconds(10))
        service.failWrites = true
        await #expect(throws: Failure.self) { try await bucket.load() }
        #expect(bucket.value == .available(1))
        service.failWrites = false
        try await bucket.load()
        #expect(bucket.latest.value == .available(3))
        #expect(service.writes == [1, 3])
    }

    @Test("Freshness begins after full snapshot persistence completes")
    func freshnessAfterPersistence() async throws {
        let time = TestTime()
        let gate = RemoteGate()
        let service = Service()
        let bucket = makePartition(
            time: time,
            local: LocalSource.optionalFixture { await service.snapshot } persist: { snapshot in
                _ = try await gate.load()
                try await service.persist(snapshot)
            },
            remote: RemoteSource { try await service.load() }
        )
        let initial = Task { try await bucket.load() }
        await until { gate.pending != nil }
        time.advance(by: .seconds(20))
        gate.finish(with: .success(0))
        _ = try await initial.value
        time.advance(by: .seconds(9))
        try await bucket.load()
        #expect(bucket.latest.value == .available(1))
        #expect(service.calls == 1)
    }

    @Test("Explicit remote refreshes renew freshness")
    func explicitRemoteRefresh() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = makePartition(time: time, remote: RemoteSource { try await service.load() })
        try await bucket.load()
        time.advance(by: .seconds(5))
        try await bucket.load(using: .remote)
        #expect(bucket.latest.value == .available(2))
        time.advance(by: .seconds(5))
        try await bucket.load()
        #expect(bucket.latest.value == .available(2))
        try await bucket.load(using: .remote)
        #expect(bucket.latest.value == .available(3))
        time.advance(by: .seconds(9))
        try await bucket.load()
        #expect(bucket.latest.value == .available(3))
    }

    @Test("A failed explicit refresh does not extend the prior freshness interval")
    func failedExplicitRefresh() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = makePartition(time: time, remote: RemoteSource { try await service.load() })
        try await bucket.load()
        time.advance(by: .seconds(5))
        service.failLoad = true
        await #expect(throws: Failure.self) { try await bucket.load(using: .remote) }
        try await bucket.load()
        #expect(bucket.latest.value == .available(1))
        #expect(bucket.loadError is Failure)
        service.failLoad = false
        time.advance(by: .seconds(5))
        try await bucket.load()
        #expect(bucket.latest.value == .available(3))
    }

    @Test("Reset clears freshness and failed reset restores the original interval")
    func resetFreshness() async throws {
        let time = TestTime()
        let service = Service(snapshot: 7)
        let bucket = makePartition(
            time: time,
            local: LocalSource.optionalFixture { await service.snapshot } persist: { try await service.persist($0) },
            remote: RemoteSource { try await service.load() }
        )
        try await bucket.load()
        time.advance(by: .seconds(5))
        service.failWrites = true
        await #expect(throws: Failure.self) { try await bucket.reset() }
        service.failWrites = false
        try await bucket.load()
        #expect(bucket.latest.value == .available(1))
        time.advance(by: .seconds(5))
        try await bucket.load()
        #expect(bucket.latest.value == .available(2))
        try await bucket.reset()
        #expect(!bucket.isLoaded)
        try await bucket.load()
        #expect(bucket.latest.value == .available(3))
        #expect(service.writes == [1, 2, nil, 3])
    }

    @Test("Each partition owns its own freshness interval")
    func independentIntervals() async throws {
        let time = TestTime()
        let service = Service()
        let first = makePartition(time: time, remote: RemoteSource { try await service.load() })
        let second = makePartition(time: time, remote: RemoteSource { try await service.load() })
        try await first.load()
        time.advance(by: .seconds(5))
        try await second.load()
        time.advance(by: .seconds(5))
        try await first.load()
        #expect(first.latest.value == .available(3))
        try await second.load()
        #expect(second.latest.value == .available(2))
        time.advance(by: .seconds(5))
        try await first.load()
        #expect(first.latest.value == .available(3))
        try await second.load()
        #expect(second.latest.value == .available(4))
    }

    @Test("The public partition initializer forwards freshness to each selected partition")
    func partitionedAPI() async throws {
        let service = Service()
        let bucket = PartitionedBucket(
            Key<Int>("freshness.partitions"),
            partitionedBy: String.self,
            staleAfter: .zero,
            remote: { _ in RemoteSource { try await service.load() } }
        )
        try await bucket["first"].load()
        #expect(bucket["first"].latest.value == .available(1))
        try await bucket["second"].load()
        #expect(bucket["second"].latest.value == .available(2))
        try await bucket["first"].load()
        #expect(bucket["first"].latest.value == .available(3))
        #expect(bucket["second"].value == .available(2))
        #expect(bucket["first"] === bucket["first"])
    }

    @Test("Mutations, entry loads, and subsequent pages do not renew collection freshness")
    func partialUpdates() async throws {
        let time = TestTime()
        let service = Service()
        let key = IndexedKey<Int, Int>("freshness.pages", indexedBy: { $0 })
        let bucket: IndexedBucket<Int, Int, RemoteKind.WithEntries<RemoteKind.Forward>> = Bucket(
            key,
            staleAfter: .seconds(10),
            now: { time.instant },
            remote: RemoteSource {
                Page(values: [try await service.load()], next: 1)
            } loadEntry: { (id: Int) in id } nextPage: { (_: Int) in Page(values: [2], next: Optional<Int>.none) }
        )
        try await bucket.load()
        time.advance(by: .seconds(2))
        try await bucket.put(3)
        time.advance(by: .seconds(2))
        try await bucket.delete(3)
        time.advance(by: .seconds(2))
        #expect(try await bucket.load(id: 1, using: .remote) == 1)
        time.advance(by: .seconds(2))
        try await bucket.loadNext()
        #expect(bucket.latest.value == .available([1, 2]))
        time.advance(by: .seconds(2))
        try await bucket.load()
        #expect(bucket.latest.value == .available([2]))
        #expect(service.calls == 2)
    }

    @Test("Stale cached loading waits for an optimistic mutation to finish")
    func waitsForMutation() async throws {
        let time = TestTime()
        let gate = RemoteGate()
        let service = Service()
        let bucket = makePartition(time: time, remote: RemoteSource { try await service.load() })
        try await bucket.load()
        time.advance(by: .seconds(10))
        let mutation = Task {
            try await bucket.mutate { mutation in
                try await mutation.update { _ in .available(7) } remote: {
                    .updated(.available(try await gate.load()))
                }
            }
        }
        await until { gate.pending != nil }
        let cached = Task { try await bucket.load() }
        #expect(bucket.value == .available(7))
        gate.finish(with: .success(8))
        _ = try await mutation.value
        try await cached.value
        #expect(bucket.value == .available(2))
    }

    private func makePartition(
        time: TestTime,
        staleAfter: Duration? = .seconds(10),
        local: LocalSource<Key<Int>> = .inMemory(),
        remote: RemoteSource<Key<Int>, RemoteKind.Snapshot>
    ) -> ValueBucket<Int, RemoteKind.Snapshot> {
        Bucket(
            Key<Int>("freshness.test"),
            staleAfter: staleAfter,
            now: { time.instant },
            local: local,
            remote: remote
        )
    }

    private func until(_ predicate: () -> Bool) async {
        while !predicate() { await Task.yield() }
    }
}

private final class TestTime {
    var instant = ContinuousClock.now

    func advance(by duration: Duration) {
        instant = instant.advanced(by: duration)
    }
}

private enum Failure: Error { case failed }

private final class Service {
    var calls = 0
    var failLoad = false
    var failWrites = false
    var writes: [Int?] = []
    private(set) var snapshot: Int?

    init(snapshot: Int? = nil) {
        self.snapshot = snapshot
    }

    func load() throws -> Int {
        calls += 1
        if failLoad { throw Failure.failed }
        return calls
    }

    func persist(_ snapshot: Int?) throws {
        if failWrites { throw Failure.failed }
        self.snapshot = snapshot
        writes.append(snapshot)
    }
}

private final class RemoteGate {
    var calls = 0
    var pending: CheckedContinuation<Int, any Error>?

    func load() async throws -> Int {
        calls += 1
        return try await withCheckedThrowingContinuation { pending = $0 }
    }

    func finish(with result: Result<Int, any Error>) {
        let continuation = pending
        pending = nil
        continuation?.resume(with: result)
    }
}
