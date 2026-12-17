@testable import Continuum
import Observation
import Testing

@Suite("Snapshot freshness", .timeLimit(.minutes(1)))
struct FreshnessTests {
    @Test("Remote sources default to unlimited cache reuse")
    func defaultFreshness() async throws {
        let service = Service()
        let remote = RemoteSource<Int, LoadingKind.Remote>.snapshot { try await service.load() }

        let bucket = Bucket(Int.self, remote: remote)
        await bucket.load()
        #expect(bucket.value == .available(1))
        await bucket.load()
        #expect(bucket.value == .available(1))

        let partitions = Partitioned { (_: String) in
            Bucket(
                Int.self,
                remote: remote
            )
        }
        await partitions["first"].load()
        #expect(partitions["first"].value == .available(2))
        await partitions["first"].load()
        #expect(partitions["first"].value == .available(2))
    }

    @Test("Cached loads reuse fresh memory and refresh at the exact boundary")
    func freshnessBoundary() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = makePartition(time: time, remote: .snapshot(staleAfter: .seconds(10)) { try await service.load() })

        await bucket.load()
        #expect(bucket.value == .available(1))
        time.advance(by: .seconds(9))
        await bucket.load()
        #expect(bucket.value == .available(1))
        #expect(service.calls == 1)
        time.advance(by: .seconds(1))
        #expect(bucket.value == .available(1))
        #expect(bucket.isLoaded)
        #expect(!bucket.isLoading)
        #expect(service.calls == 1)
        await bucket.load()
        #expect(bucket.value == .available(2))
        time.advance(by: .seconds(9))
        await bucket.load()
        #expect(bucket.value == .available(2))
        #expect(service.calls == 2)
    }

    @Test("Composition freshness validates only stale remote-backed inputs")
    func mixedCompositionFreshness() async {
        let time = TestTime()
        let shorter = Service()
        let longer = Service()
        let short = makePartition(time: time, remote: .snapshot(staleAfter: .seconds(5)) { try await shorter.load() })
        let long = makePartition(time: time, remote: .snapshot(staleAfter: .seconds(10)) { try await longer.load() })
        let local = Bucket(Int.self, local: .inMemory(initialValue: .available(7)))
        let composition = Composition {
            Input(short)
            Input(long)
            Input(local)
        } transform: { (short: Int, long: Int, local: Int) in [short, long, local] }

        await composition.load(using: .local)
        #expect(composition.value == .unavailable)
        #expect(shorter.calls == 0)
        #expect(longer.calls == 0)

        await composition.load()
        #expect(composition.value == .available([1, 1, 7]))
        time.advance(by: .seconds(5))

        await composition.load(using: .local)
        #expect(composition.value == .available([1, 1, 7]))
        await composition.load()
        #expect(composition.value == .available([2, 1, 7]))

        await composition.load(using: .remoteWhenAvailable)
        #expect(composition.value == .available([3, 2, 7]))
        #expect(composition.error == nil)
        #expect(local.error == nil)
    }

    @Test("A relationship input forwards cached loads so its root applies freshness")
    func relationshipRootFreshness() async throws {
        let time = TestTime()
        let service = Service()
        let root: Bucket<[Int], Never, LoadingKind.Remote> = Bucket(
            [Int].self,
            remote: .snapshot(staleAfter: .seconds(10)) { [try await service.load()] }
        )
        root.now = { time.instant }
        let related = Bucket(
            IdentifiedArray<Int, Int>.self,
            local: LocalSource.testStore { indexedInts([1, 2]) }
        )
        await root.load()
        await related.load()
        let composition = Composition {
            Input(root).resolving(\.self) { id in try related[id].get() }
        } transform: { $0.root }

        await composition.load()
        #expect(composition.value == .available([1]))
        #expect(service.calls == 1)

        time.advance(by: .seconds(10))
        await composition.load()
        #expect(composition.value == .available([2]))
        #expect(service.calls == 2)
    }

    @Test("Omitting freshness preserves unlimited memory and local cache reuse")
    func unlimited() async throws {
        let time = TestTime()
        let service = Service()
        let remote = makePartition(time: time, remote: .snapshot { try await service.load() })
        await remote.load()
        #expect(remote.value == .available(1))
        time.advance(by: .seconds(1_000_000))
        await remote.load()
        #expect(remote.value == .available(1))
        #expect(service.calls == 1)

        let local = Bucket(
            Int.self,
            local: LocalSource.testStore { 7 },
            remote: .snapshot { try await service.load() }
        )
        await local.load()
        #expect(local.value == .available(7))
        #expect(service.calls == 1)
    }

    @Test("Zero freshness validates every cached load through the public API")
    func zeroDuration() async throws {
        let service = Service()
        let bucket = Bucket(
            Int.self,
            remote: .snapshot(staleAfter: .zero) { try await service.load() }
        )
        await bucket.load()
        #expect(bucket.value == .available(1))
        await bucket.load()
        #expect(bucket.value == .available(2))
    }

    @Test("Local-only buckets retain loaded and mutated snapshots")
    func localOnly() async throws {
        let local = Bucket(Int.self, local: LocalSource.testStore { 7 })
        await local.load()
        #expect(local.value == .available(7))
        await local.load()
        #expect(local.value == .available(7))
        let memory = Bucket(Int.self, local: LocalSource.testStore { 0 }, mutations: ValueEdits())
        await memory.load()
        try await memory.mutations.write(.available(9))
        await memory.load()
        #expect(memory.value == .available(9))
    }

    @Test("Unvalidated local data stays readable while the first cached load validates remotely")
    func localValidation() async throws {
        let gate = RemoteGate()
        let service = Service(snapshot: 7)
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await service.snapshot } write: { try await service.persist($0) },
            remote: .snapshot(staleAfter: .seconds(10)) { try await gate.load() }
        )
        let loading = Task { await bucket.load() }
        await until { gate.pending != nil }
        #expect(bucket.value == .available(7))
        #expect(bucket.isLoaded)
        #expect(bucket.isLoading)
        gate.finish(with: .success(8))
        await loading.value
        #expect(bucket.value == .available(8))
        #expect(service.writes == [8])
        await bucket.load()
        #expect(bucket.value == .available(8))
        #expect(gate.calls == 1)
    }

    @Test("Stale callers share a refresh while keeping old values loaded")
    func sharedRefresh() async throws {
        let time = TestTime()
        let gate = RemoteGate()
        let bucket = makePartition(time: time, remote: .snapshot(staleAfter: .seconds(10)) { try await gate.load() })
        let initial = Task { await bucket.load() }
        await until { gate.pending != nil }
        gate.finish(with: .success(1))
        await initial.value
        time.advance(by: .seconds(10))

        let first = Task { await bucket.load() }
        await until { gate.pending != nil }
        let second = Task { await bucket.load() }
        #expect(bucket.value == .available(1))
        #expect(bucket.isLoaded)
        #expect(bucket.isLoading)
        gate.finish(with: .success(2))
        await first.value
        await second.value
        #expect(bucket.value == .available(2))
        #expect(gate.calls == 2)
    }

    @Test("Failed stale refreshes preserve data and retry on the next cached load")
    func failedRefresh() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = makePartition(time: time, remote: .snapshot(staleAfter: .seconds(10)) { try await service.load() })
        await bucket.load()
        time.advance(by: .seconds(10))
        service.failLoad = true
        await bucket.load()
        #expect(bucket.value == .available(1))
        #expect(bucket.isLoaded)
        #expect(!bucket.isLoading)
        #expect(bucket.error is Failure)
        service.failLoad = false
        await bucket.load()
        #expect(bucket.value == .available(3))
        #expect(bucket.error == nil)
    }

    @Test("Persistence must succeed before freshness restarts")
    func persistenceFailure() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = makePartition(
            time: time,
            local: LocalSource.optionalFixture { await service.snapshot } write: { try await service.persist($0) },
            remote: .snapshot(staleAfter: .seconds(10)) { try await service.load() }
        )
        await bucket.load()
        time.advance(by: .seconds(10))
        service.failWrites = true
        await bucket.load()
        #expect(bucket.error is Failure)
        #expect(bucket.value == .available(1))
        service.failWrites = false
        await bucket.load()
        #expect(bucket.value == .available(3))
        #expect(service.writes == [1, 3])
    }

    @Test("Freshness begins after full snapshot persistence completes")
    func freshnessAfterPersistence() async throws {
        let time = TestTime()
        let gate = RemoteGate()
        let service = Service()
        let bucket = makePartition(
            time: time,
            local: LocalSource.optionalFixture { await service.snapshot } write: { snapshot in
                _ = try await gate.load()
                try await service.persist(snapshot)
            },
            remote: .snapshot(staleAfter: .seconds(10)) { try await service.load() }
        )
        let initial = Task { await bucket.load() }
        await until { gate.pending != nil }
        time.advance(by: .seconds(20))
        gate.finish(with: .success(0))
        await initial.value
        time.advance(by: .seconds(9))
        await bucket.load()
        #expect(bucket.value == .available(1))
        #expect(service.calls == 1)
    }

    @Test("Explicit remote refreshes renew freshness")
    func explicitRemoteRefresh() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = makePartition(time: time, remote: .snapshot(staleAfter: .seconds(10)) { try await service.load() })
        await bucket.load()
        time.advance(by: .seconds(5))
        await bucket.load(using: .remote)
        #expect(bucket.value == .available(2))
        time.advance(by: .seconds(5))
        await bucket.load()
        #expect(bucket.value == .available(2))
        await bucket.load(using: .remote)
        #expect(bucket.value == .available(3))
        time.advance(by: .seconds(9))
        await bucket.load()
        #expect(bucket.value == .available(3))
    }

    @Test("A failed explicit refresh does not extend the prior freshness interval")
    func failedExplicitRefresh() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = makePartition(time: time, remote: .snapshot(staleAfter: .seconds(10)) { try await service.load() })
        await bucket.load()
        time.advance(by: .seconds(5))
        service.failLoad = true
        await bucket.load(using: .remote)
        #expect(bucket.error is Failure)
        await bucket.load()
        #expect(bucket.value == .available(1))
        #expect(bucket.error is Failure)
        service.failLoad = false
        time.advance(by: .seconds(5))
        await bucket.load()
        #expect(bucket.value == .available(3))
    }

    @Test("Reset clears freshness and failed reset restores the original interval")
    func resetFreshness() async throws {
        let time = TestTime()
        let service = Service(snapshot: 7)
        let bucket = makePartition(
            time: time,
            local: LocalSource.optionalFixture { await service.snapshot } write: { try await service.persist($0) },
            remote: .snapshot(staleAfter: .seconds(10)) { try await service.load() }
        )
        await bucket.load()
        time.advance(by: .seconds(5))
        service.failWrites = true
        await #expect(throws: Failure.self) { try await bucket.reset() }
        service.failWrites = false
        await bucket.load()
        #expect(bucket.value == .available(1))
        time.advance(by: .seconds(5))
        await bucket.load()
        #expect(bucket.value == .available(2))
        try await bucket.reset()
        #expect(!bucket.isLoaded)
        await bucket.load()
        #expect(bucket.value == .available(3))
        #expect(service.writes == [1, 2, nil, 3])
    }

    @Test("Buckets sharing a remote source track freshness independently")
    func independentIntervals() async throws {
        let time = TestTime()
        let service = Service()
        let source = RemoteSource.snapshot(staleAfter: .seconds(10)) { try await service.load() }
        let first = makePartition(time: time, remote: source)
        let second = makePartition(time: time, remote: source)
        await first.load()
        time.advance(by: .seconds(5))
        await second.load()
        time.advance(by: .seconds(5))
        await first.load()
        #expect(first.value == .available(3))
        await second.load()
        #expect(second.value == .available(2))
        time.advance(by: .seconds(5))
        await first.load()
        #expect(first.value == .available(3))
        await second.load()
        #expect(second.value == .available(4))
    }

    @Test("Each selected bucket tracks its own freshness")
    func partitionedAPI() async throws {
        let service = Service()
        let bucket = Partitioned { (_: String) in
            Bucket(
                Int.self,
                remote: .snapshot(staleAfter: .zero) { try await service.load() }
            )
        }
        await bucket["first"].load()
        #expect(bucket["first"].value == .available(1))
        await bucket["second"].load()
        #expect(bucket["second"].value == .available(2))
        await bucket["first"].load()
        #expect(bucket["first"].value == .available(3))
        #expect(bucket["second"].value == .available(2))
        #expect(bucket["first"] === bucket["first"])
    }

    @Test("Mutations and subsequent pages do not renew collection freshness")
    func partialUpdates() async throws {
        let time = TestTime()
        let service = Service()
        let bucket: Bucket<IdentifiedArray<Int, Int>, ItemEdits<Int, Int>, LoadingKind.RemotePaginated> = Bucket(
            IdentifiedArray<Int, Int>.self,
            remote: .initial(staleAfter: .seconds(10)) {
                Page(value: indexedInts([try await service.load()]), next: 1)
            } next: { (_: Int) in Page(value: indexedInts([2]), next: Optional<Int>.none) },
            mutations: ItemEdits()
        )
        bucket.now = { time.instant }
        await bucket.load()
        time.advance(by: .seconds(2))
        try await bucket.mutations.put(3)
        time.advance(by: .seconds(2))
        try await bucket.mutations.delete(3)
        time.advance(by: .seconds(4))
        try await bucket.loadNext()
        #expect(bucket.value == .available(indexedInts([1, 2])))
        time.advance(by: .seconds(2))
        await bucket.load()
        #expect(bucket.value == .available(indexedInts([2])))
        #expect(service.calls == 2)
    }

    @Test("At expiry loadNext follows the cursor and load restarts from page one")
    func expiredPagination() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = Bucket(
            remote: .initial(staleAfter: .seconds(10)) {
                Page(value: [try await service.load()], next: 7)
            } next: { Page(value: [$0], next: nil) }
        )
        bucket.now = { time.instant }
        await bucket.load()
        time.advance(by: .seconds(10))

        try await bucket.loadNext()
        #expect(bucket.value == .available([1, 7]))
        #expect(!bucket.pagination.hasNextPage)
        await bucket.load()
        #expect(bucket.value == .available([2]))
        #expect(bucket.pagination.hasNextPage)
    }

    @Test("A replacement after an optimistic clear keeps the original validation time and cursor")
    func confirmedReplacement() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = Bucket(
            [Int].self,
            remote: .initial(staleAfter: .seconds(10)) {
                Page(value: [try await service.load()], next: 7)
            } next: { Page(value: [$0], next: nil) },
            mutations: RemoteEdits<_, [Int], Void>(
                edit: .update { _, replacement in .unavailable } remote: { replacement in .updated(.available(replacement)) }
            )
        )
        bucket.now = { time.instant }
        await bucket.load()
        time.advance(by: .seconds(6))
        try await bucket.mutations.edit([42])

        await bucket.load()
        #expect(service.calls == 1)
        try await bucket.loadNext()
        #expect(bucket.value == .available([42, 7]))

        time.advance(by: .seconds(4))
        await bucket.load()
        #expect(bucket.value == .available([2]))
        #expect(bucket.pagination.hasNextPage)
    }

    @Test("A local hit preserves validation and navigation, while a published miss clears both")
    func localReadBetweenPages() async throws {
        let time = TestTime()
        let service = Service()
        let bucket = Bucket(
            Int.self,
            local: .read {
                await Availability(fixture: service.snapshot)
            } write: { change in
                try await service.persist(try? change.payload.get())
                return change.payload
            },
            remote: .initial(staleAfter: .seconds(10)) {
                Page(value: try await service.load(), next: 7)
            } next: { Page(value: $0, next: nil) }
        )
        bucket.now = { time.instant }
        await bucket.load(using: .remote)
        time.advance(by: .seconds(6))
        try service.persist(42)
        await bucket.load(using: .local)
        await bucket.load()
        #expect(bucket.value == .available(42))
        #expect(bucket.pagination.hasNextPage)

        time.advance(by: .seconds(4))
        await bucket.load()
        #expect(bucket.value == .available(2))
        try service.persist(nil)
        await bucket.load(using: .local)
        #expect(bucket.value == .unavailable)
        #expect(!bucket.pagination.hasNextPage)

        try service.persist(43)
        await bucket.load(using: .local)
        #expect(bucket.value == .available(43))
        await #expect(throws: ContinuumError.self) { try await bucket.loadNext() }
        await bucket.load()
        #expect(bucket.value == .available(3))
        #expect(bucket.pagination.hasNextPage)
    }

    @Test("Stale cached loading waits for an optimistic mutation to finish")
    func waitsForMutation() async throws {
        let time = TestTime()
        let gate = RemoteGate()
        let service = Service()
        let bucket = Bucket(
            Int.self, remote: .snapshot(staleAfter: .seconds(10)) { try await service.load() },
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { _, value in .available(value) } remote: { _ in
                    .updated(.available(try await gate.load()))
                }
            )
        )
        bucket.now = { time.instant }
        await bucket.load()
        time.advance(by: .seconds(10))
        let mutation = Task {
            try await bucket.mutations.edit(7)
        }
        await until { gate.pending != nil }
        let cached = Task { await bucket.load() }
        #expect(bucket.value == .available(7))
        gate.finish(with: .success(8))
        _ = try await mutation.value
        await cached.value
        #expect(bucket.value == .available(2))
    }

    @Test("Marking stale is silent and only refreshes the selected input on demand")
    func explicitStaleness() async {
        let service = Service()
        let source = RemoteSource.snapshot { try await service.load() }
        let feeds = Partitioned { (_: Int) in Bucket(remote: source) }
        let first = feeds[1]
        let second = feeds[2]
        let both = Composition {
            Input(first)
            Input(second)
        } transform: { (a: Int, b: Int) in [a, b] }
        await first.load()
        await second.load()
        service.failLoad = true
        await first.load(using: .remote)
        #expect(first.error is Failure)

        let (changes, observer) = AsyncStream<Void>.makeStream()
        withObservationTracking {
            _ = (first.value, first.error, first.isLoading, both.value, both.error)
        } onChange: {
            observer.yield(())
        }
        first.markStale()
        first.markStale()
        observer.finish()
        var events = changes.makeAsyncIterator()
        #expect(await events.next() == nil)
        #expect(first.value == .available(1))
        #expect(first.error is Failure)
        #expect(!first.isLoading)
        #expect(service.calls == 3)

        service.failLoad = false
        await both.load()
        #expect(both.value == .available([4, 2]))
        #expect(first.error == nil)
        await both.load()
        #expect(service.calls == 4)
    }

    @Test("A mark before the first load survives a cache hit and local reads")
    func staleCache() async throws {
        let service = Service(snapshot: 9)
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await service.snapshot } write: { try await service.persist($0) },
            remote: .snapshot { try await service.load() }
        )
        bucket.markStale()
        await bucket.load()
        #expect(bucket.value == .available(1))
        bucket.markStale()
        try service.persist(7)
        await bucket.load(using: .local)
        #expect(bucket.value == .available(7))
        await bucket.load(using: .automatic)
        #expect(bucket.value == .available(2))
        await bucket.load()
        #expect(service.calls == 2)
    }

    @Test("A page keeps the mark and a new first page clears it")
    func stalePage() async throws {
        let service = Service()
        let bucket = Bucket(
            remote: .initial(staleAfter: .seconds(600)) {
                Page(value: [try await service.load()], next: 7)
            } next: { Page(value: [$0], next: nil) }
        )
        await bucket.load()
        bucket.markStale()
        #expect(bucket.pagination.hasNextPage)
        try await bucket.loadNext()
        #expect(bucket.value == .available([1, 7]))
        await bucket.load()
        #expect(bucket.value == .available([2]))
        #expect(bucket.pagination.hasNextPage)
        await bucket.load()
        #expect(service.calls == 2)
    }

    @Test("Only a successful reset drops an outstanding mark", arguments: [false, true])
    func resetMarkedBucket(fails: Bool) async throws {
        let service = Service()
        let bucket = Bucket(
            Int.self,
            local: .read { .available(9) } write: { request in
                if case .reset = request, fails { throw Failure.failed }
                return request.cacheValue
            },
            remote: .snapshot { try await service.load() }
        )
        await bucket.load()
        bucket.markStale()
        if fails {
            await #expect(throws: Failure.failed) { try await bucket.reset() }
        } else {
            try await bucket.reset()
        }
        await bucket.load()
        #expect(bucket.value == .available(fails ? 1 : 9))
        #expect(service.calls == (fails ? 1 : 0))
    }

    @Test("Post-mark callers wait for the older fetch and share a new one", arguments: [LoadPolicy.automatic, .remote])
    func overlappingMarks(policy: LoadPolicy) async {
        let gate = RemoteGate()
        let bucket = Bucket(remote: .snapshot { try await gate.load() })
        bucket.markStale()
        let old = Task { await bucket.load() }
        await until { gate.pending != nil }
        bucket.markStale()
        let (arrivals, started) = AsyncStream<Void>.makeStream()
        let callers = (0..<3).map { _ in
            Task {
                started.yield(())
                await bucket.load(using: policy)
            }
        }
        for await _ in arrivals.prefix(3) {}
        #expect(gate.calls == 1)
        gate.finish(with: .success(1))
        await old.value
        await until { gate.pending != nil }
        #expect(bucket.value == .available(1))
        #expect(gate.calls == 2)
        gate.finish(with: .success(2))
        for caller in callers { await caller.value }
        #expect(bucket.value == .available(2))
        await bucket.load()
        #expect(gate.calls == 2)
    }

    @Test("Marking during a commit keeps its value but requires another validation")
    func markDuringCommit() async {
        let service = Service()
        let commit = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await service.snapshot } write: { value in
                if value == 1 { await commit.wait() }
                try await service.persist(value)
            },
            remote: .snapshot { try await service.load() }
        )
        let old = Task { await bucket.load() }
        await commit.started()
        bucket.markStale()
        await commit.finish(())
        await old.value
        #expect(bucket.value == .available(1))
        #expect(service.calls == 1)
        await bucket.load()
        #expect(bucket.value == .available(2))
        #expect(service.writes == [1, 2])
    }

    @Test("Cancelling the only caller waiting behind an older fetch leaves the mark for later")
    func cancelPostMarkCaller() async {
        let gate = RemoteGate()
        let bucket = Bucket(remote: .snapshot { try await gate.load() })
        let old = Task { await bucket.load() }
        await until { gate.pending != nil }
        bucket.markStale()
        let (arrivals, started) = AsyncStream<Void>.makeStream()
        let waiting = Task {
            started.finish()
            await bucket.load()
        }
        for await _ in arrivals {}
        waiting.cancel()
        await waiting.value
        gate.finish(with: .success(1))
        await old.value
        #expect(gate.calls == 1)
        #expect(!bucket.isLoading)
        let retry = Task { await bucket.load() }
        await until { gate.pending != nil }
        gate.finish(with: .success(2))
        await retry.value
        #expect(bucket.value == .available(2))
    }

    @Test("A mark survives both optimistic confirmation and rollback", arguments: [false, true])
    func markDuringEdit(reject: Bool) async throws {
        let service = Service()
        let endpoint = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(9)),
            remote: .snapshot { try await service.load() },
            mutations: RemoteEdits<_, Void, Void>(
                edit: .update { _, _ in .available(8) } remote: { _ in
                    await endpoint.wait()
                    if reject { throw Failure.failed }
                    return .updated(.available(7))
                }
            )
        )
        let edit = Task { try await bucket.mutations.edit() }
        await endpoint.started()
        bucket.markStale()
        await endpoint.finish(())
        if reject {
            await #expect(throws: Failure.failed) { try await edit.value }
        } else {
            _ = try await edit.value
        }
        #expect(bucket.value == .available(reject ? 9 : 7))
        #expect(service.calls == 0)
        await bucket.load()
        #expect(bucket.value == .available(1))
    }

    @Test("A failed confirmation write preserves the output and retries only the load", arguments: [false, true])
    func failedConfirmationValidation(clear: Bool) async throws {
        let service = Service(snapshot: 9)
        var endpoints = 0
        let confirmation: Availability<Int> = clear ? .unavailable : .available(7)
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await service.snapshot } write: { try await service.persist($0) },
            remote: .snapshot { try await service.load() },
            mutations: RemoteEdits<_, Void, String>(
                edit: .update { _, _ in .available(8) } remote: { _ in
                    endpoints += 1
                    service.failWrites = true
                    return .updated(confirmation, returning: "receipt")
                }
            )
        )
        await bucket.load()
        let receipt: String = try await bucket.mutations.edit()
        #expect(receipt == "receipt")
        #expect(bucket.value == confirmation)
        #expect(bucket.error == nil)
        #expect(service.snapshot == 8)
        #expect(service.calls == 0)

        await bucket.load(using: .local)
        #expect(bucket.value == confirmation)
        #expect(service.calls == 0)
        await bucket.load()
        #expect(service.calls == 1)
        #expect(bucket.error is Failure)
        #expect(bucket.value == confirmation)

        service.failWrites = false
        await bucket.load()
        #expect(bucket.error == nil)
        #expect(bucket.value == .available(2))
        #expect(service.snapshot == 2)
        await bucket.load()
        #expect(service.calls == 2)
        #expect(endpoints == 1)
    }

    @Test("A failed mutation refresh retries just the load", arguments: [false, true])
    func mutationRefreshRetry(writeFails: Bool) async throws {
        let service = Service(snapshot: 9)
        var endpoints = 0
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await service.snapshot } write: { try await service.persist($0) },
            remote: .snapshot { try await service.load() },
            mutations: RemoteEdits<_, Bool, Int>(
                edit: .remote { reject in
                    endpoints += 1
                    if reject { throw Failure.failed }
                    return 42
                }
            )
        )
        await bucket.load()
        await #expect(throws: Failure.failed) { try await bucket.mutations.edit(true) }
        await bucket.load()
        #expect(service.calls == 0)
        service.failLoad = !writeFails
        service.failWrites = writeFails
        let result = try await bucket.mutations.edit(false)
        #expect(result == 42)
        #expect(bucket.error is Failure)
        #expect(bucket.value == .available(9))
        service.failLoad = false
        service.failWrites = false
        await bucket.load()
        #expect(bucket.value == .available(2))
        #expect(bucket.error == nil)
        await bucket.load()
        #expect(service.calls == 2)
        #expect(endpoints == 2)
    }

    private func makePartition(
        time: TestTime,
        local: LocalSource<Int> = .inMemory(),
        remote: RemoteSource<Int, LoadingKind.Remote>
    ) -> Bucket<Int, Never, LoadingKind.Remote> {
        let bucket = Bucket(
            Int.self,
            local: local,
            remote: remote
        )
        bucket.now = { time.instant }
        return bucket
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
