import Testing
@testable import Continuum

@Suite("Local source", .timeLimit(.minutes(1)))
struct LocalSourceTests {
    @Test("An omitted local source stores writes and clears on reset")
    func defaultInMemory() async throws {
        let bucket = Bucket(Key<Int>("local.default"), remote: RemoteSource { 3 })
        try await bucket.load(using: .local)
        #expect(bucket.latest.value == .unavailable)
        #expect(bucket.loadError == nil)
        try await bucket.load()
        #expect(bucket.latest.value == .available(3))
        try await bucket.put(4)
        try await bucket.load(using: .local)
        #expect(bucket.latest.value == .available(4))
        try await bucket.reset()
        try await bucket.load(using: .local)
        #expect(bucket.latest.value == .unavailable)
        #expect(bucket.loadError == nil)
        try await bucket.load()
        #expect(bucket.latest.value == .available(3))
    }

    @Test("An in-memory load candidate reaches storage only at publication")
    func inMemoryPublicationWrite() async throws {
        let key = Key<Int>("local.commit")
        let binding = LocalSource<Key<Int>>.inMemory(initialValue: .available(1)).bind(key)
        let persistence = LocalPersistenceCoordinator(
            access: binding.access,
            keySpace: key,
            logIdentity: BucketLogIdentity(namespace: key.namespace, version: key.version)
        )

        try await persistence.persistBeforePublication(2)
        #expect(try await persistence.read() == .available(1))
        try await persistence.persistBeforePublication(3)
        persistence.persistWithPublication(3)
        #expect(try await persistence.read() == .available(3))
    }

    @Test("A load leaves a missing snapshot unavailable")
    func noSnapshot() async throws {
        let bucket = Bucket(Key<Int>("local.no-snapshot"))
        try await bucket.load()
        #expect(bucket.latest.value == .unavailable)
        #expect(!bucket.isLoaded)
        #expect(bucket.loadError == nil)
        if case .unavailable = bucket.latest.value, bucket.latest.error == nil {} else { Issue.record("Expected an unloaded bucket") }
    }

    @Test("An optional nil value is a present snapshot")
    func presentOptionalSnapshot() async throws {
        let bucket = Bucket(Key<Int?>("local.optional-payload"), remote: RemoteSource { nil as Int? })
        try await bucket.load()
        guard case .available(nil) = bucket.latest.value else {
            Issue.record("Expected an available nil payload")
            return
        }
        let fetched = bucket.latest.value
        try await bucket.load(using: .local)
        let stored = bucket.latest.value
        #expect(fetched == .available(nil))
        #expect(stored == .available(nil))
        #expect(bucket.isLoaded)
        #expect(bucket.loadError == nil)
    }

    @Test("A custom source persists available nil and reset clears it")
    func storedOptionalSnapshot() async throws {
        let bucket = Bucket(
            Key<Int?>("local.optional-edit"),
            local: LocalSource.availabilityFixture { .available(1) }
        )
        try await bucket.load()
        try await bucket.mutate { mutation in
            #expect(mutation.snapshot == .available(1))
            try await mutation.update { _ in .available(nil) }
            #expect(mutation.snapshot == .available(nil))
        }

        try await bucket.load()
        #expect(bucket.value == .available(nil))
        #expect(bucket.latest.value == .available(nil))
        #expect(bucket.isLoaded)
        try await bucket.mutate { mutation in
            try await mutation.update { value in
                #expect(value == nil)
                return .available(2)
            }
        }
        #expect(bucket.value == .available(2))

        try await bucket.reset()
        try await bucket.load()
        #expect(bucket.value == .unavailable)
        #expect(bucket.latest.value == .unavailable)
        #expect(!bucket.isLoaded)
    }

    @Test("Indexed reads distinguish a nil payload from a missing index")
    func optionalIndexedValue() async throws {
        let key = IndexedKey<Int, Int?>("local.optional-entry", indexedBy: { $0 ?? -1 })
        let bucket = Bucket(key, local: .inMemory(initialValue: .available([nil, 2])))
        #expect(bucket[-1] == .available(nil))
        #expect(bucket.value(for: 3) == .unavailable)
        #expect(try await bucket.load(id: -1) == nil)
    }

    @Test("A normalized in-memory seed is published immediately and discarded on reset")
    func inMemorySeed() async throws {
        let bucket = Bucket(
            IndexedKey<Int, Int>("local.seed", indexedBy: { $0 }),
            local: .inMemory(initialValue: .available([1, 2, 1]))
        )

        #expect(bucket.isLoaded)
        #expect(bucket.values == [1, 2])
        try await bucket.load()
        #expect(bucket.latest.value == .available([1, 2]))
        try await bucket.reset()
        #expect(!bucket.isLoaded)
        try await bucket.load()
        #expect(bucket.latest.value == .unavailable)
    }

    @Test("Reusing an in-memory definition gives each partition its own store")
    func partitionStorage() async throws {
        let source = LocalSource<Key<Int>>.inMemory(initialValue: .available(1))
        let buckets = PartitionedBucket(
            Key<Int>("local.partitions"),
            partitionedBy: String.self,
            local: { _ in source }
        )
        #expect(buckets["first"].value == .available(1))
        try await buckets["first"].put(9)
        try await buckets["first"].load()
        #expect(buckets["first"].latest.value == .available(9))
        #expect(buckets["second"].value == .available(1))
    }

    @Test("An in-memory signal clears the snapshot and fences an active remote fetch")
    func invalidateInMemory() async throws {
        let (events, signal) = AsyncStream<Void>.makeStream()
        let (started, request) = AsyncStream<Void>.makeStream()
        let (response, deliver) = AsyncStream<Int>.makeStream()
        let bucket = Bucket(
            Key<Int>("local.invalidation"),
            local: .inMemory(initialValue: .available(1), invalidationSignal: { events }),
            remote: RemoteSource {
                request.yield(())
                request.finish()
                for await value in response { return value }
                return 2
            }
        )
        var updates = bucket.makeAsyncIterator()
        #expect(bucket.value == .available(1))
        if case .available(1)? = (await updates.next())?.value {} else {
            Issue.record("Expected the initial seed from observation")
        }
        let refresh = Task { try await bucket.load(using: .remote) }
        for await _ in started {}
        signal.yield(())
        if let update = await updates.next(), case .unavailable = update.value, update.error == nil {} else { Issue.record("Expected an observable reset") }
        deliver.yield(2)
        deliver.finish()
        await #expect(throws: CancellationError.self) { try await refresh.value }
        try await bucket.load(using: .local)
        #expect(bucket.latest.value == .unavailable)
        #expect(bucket.loadError == nil)
        signal.finish()
    }

    @Test("A typed update waits for a published snapshot")
    func typedUpdateRequiresLoadedSnapshot() async throws {
        let store = Store(7)
        var edits = 0
        let bucket = Bucket(
            Key<Int>("local.typed-update"),
            local: LocalSource.optionalFixture { await store.value } persist: { await store.write($0) },
            mutate: Mutate { (delta: Int) in
                .update { current in
                    edits += 1
                    return .available(current + delta)
                }
            }
        )

        try await bucket.mutate(2)
        #expect(edits == 0)
        #expect(!bucket.isLoaded)
        #expect(await store.value == 7)

        try await bucket.load()
        #expect(bucket.latest.value == .available(7))
        try await bucket.mutate(2)
        #expect(edits == 1)
        #expect(bucket.value == .available(9))
        #expect(await store.value == 9)

        try await bucket.reset()
        try await bucket.mutate(2)
        #expect(edits == 1)
        #expect(!bucket.isLoaded)
        #expect(await store.value == nil)
    }

    @Test("Local-only buckets use their configured store for snapshot loads", arguments: [false, true])
    func localOnlyLoad(inMemory: Bool) async throws {
        let store = Store(1)
        let local: LocalSource<Key<Int>> = if inMemory {
            .inMemory(initialValue: .available(1))
        } else {
            LocalSource.optionalFixture { await store.value } persist: { await store.write($0) }
        }
        let bucket = Bucket(Key<Int>("local.load"), local: local)

        try await bucket.load()
        #expect(bucket.latest.value == .available(1))
        await store.write(2)
        try await bucket.load()
        #expect(bucket.latest.value == .available((inMemory ? 1 : 2)))
        #expect(bucket.value == .available((inMemory ? 1 : 2)))
        #expect(bucket.loadError == nil)
    }

    @Test("A local hit preserves a remote load error until a remote refresh succeeds",
          arguments: [LoadPolicy.automatic, .local], [false, true])
    func localHitPreservesRemoteError(policy: LoadPolicy, alreadyLoaded: Bool) async throws {
        let local = Store(1)
        let remote = Store<Int>(nil)
        let bucket = Bucket(
            Key<Int>("local.preserves-remote-error"),
            local: LocalSource.optionalFixture { await local.value } persist: { await local.write($0) },
            remote: RemoteSource {
                guard let value = await remote.value else { throw Failure.rejected }
                return value
            }
        )

        if alreadyLoaded { try await bucket.load() }
        await #expect(throws: Failure.rejected) { try await bucket.load(using: .remote) }
        await local.write(2)
        try await bucket.load(using: policy)
        #expect(bucket.latest.value == .available(2))
        #expect(bucket.value == .available(2))
        #expect(bucket.loadError as? Failure == .rejected)

        await remote.write(3)
        try await bucket.load(using: .remote)
        #expect(bucket.latest.value == .available(3))
        #expect(bucket.loadError == nil)
    }

    @Test("A successful local read clears a previous local read error",
          arguments: [LoadPolicy.automatic, .local], [LoadPolicy.automatic, .local])
    func localReadClearsLocalError(failedPolicy: LoadPolicy, recoveryPolicy: LoadPolicy) async throws {
        let store = Store(1)
        let bucket = Bucket(
            Key<Int>("local.clears-local-error"),
            local: LocalSource.optionalFixture {
                guard let value = await store.value else { throw Failure.rejected }
                return value
            } persist: { await store.write($0) },
            remote: RemoteSource {
                Issue.record("Expected the snapshot load to stay local")
                throw Failure.rejected
            }
        )

        try await bucket.load()
        await store.write(nil)
        await #expect(throws: Failure.rejected) { try await bucket.load(using: failedPolicy) }
        #expect(bucket.value == .available(1))
        #expect(bucket.loadError as? Failure == .rejected)

        await store.write(2)
        try await bucket.load(using: recoveryPolicy)
        #expect(bucket.latest.value == .available(2))
        #expect(bucket.value == .available(2))
        #expect(bucket.loadError == nil)
    }

    @Test("Local loading reads custom storage and skips remote validation")
    func readsCustomSource() async throws {
        let store = Store(1)
        let bucket = Bucket(
            Key<Int>("local.custom"),
            staleAfter: .zero,
            local: LocalSource.optionalFixture { await store.value } persist: { await store.write($0) },
            remote: RemoteSource { 9 }
        )
        try await bucket.load(using: .local)
        #expect(bucket.latest.value == .available(1))
        await store.write(2)
        #expect(bucket.value == .available(1))
        try await bucket.load(using: .local)
        #expect(bucket.latest.value == .available(2))
        await store.write(nil)
        try await bucket.load(using: .local)
        #expect(bucket.latest.value == .unavailable)
        #expect(!bucket.isLoaded)
        #expect(bucket.loadError == nil)
        try await bucket.load()
        #expect(bucket.latest.value == .available(9))
        #expect(await store.value == 9)
    }

    @Test("Local entry loads expose stored values without adding collection members")
    func readsStoredEntry() async throws {
        let store = Store([Entry(id: 1, name: "Published")])
        let bucket = Bucket(
            IndexedKey<Int, Entry>("local.entry"),
            local: LocalSource.optionalFixture { await store.value } persist: { await store.write($0) },
            remote: RemoteSource { throw Failure.rejected } loadEntry: { _ in throw Failure.rejected }
        )

        try await bucket.load()
        let stored = [Entry(id: 1, name: "Stored"), Entry(id: 2, name: "Separate")]
        await store.write(stored)
        #expect(try await bucket.load(id: 1, using: .local).name == "Stored")
        #expect(try await bucket.load(id: 2, using: .local).name == "Separate")
        #expect(try await bucket.load(id: 2).name == "Separate")
        #expect(!bucket[2].isAvailable)
        #expect(bucket.values.map(\.name) == ["Published"])
        #expect(await store.value?.map(\.name) == ["Stored", "Separate"])
        await #expect(throws: ContinuumError.self) {
            try await bucket.load(id: 3, using: .local)
        }
        #expect(bucket.loadError == nil)
    }

    @Test("An automatic local hit leaves an active entry fetch running", arguments: [false, true])
    func automaticHitPreservesEntryFetch(inMemory: Bool) async throws {
        let initial = Entry(id: 1, name: "Initial")
        let updated = Entry(id: 1, name: "Fetched")
        let store = Store([initial])
        let (started, request) = AsyncStream<Void>.makeStream()
        let (response, deliver) = AsyncStream<Entry>.makeStream()
        defer { deliver.finish() }
        let local: LocalSource<IndexedKey<Int, Entry>> = if inMemory {
            .inMemory(initialValue: .available([initial]))
        } else {
            LocalSource.optionalFixture { await store.value } persist: { await store.write($0) }
        }
        let bucket = Bucket(
            IndexedKey<Int, Entry>("local.active-entry"),
            local: local,
            remote: RemoteSource { [initial] } loadEntry: { _ in
                request.yield(())
                request.finish()
                for await entry in response { return entry }
                throw Failure.rejected
            }
        )

        try await bucket.load()
        let fetch = Task { try await bucket.load(id: 1, using: .remote) }
        for await _ in started {}
        try await bucket.load()
        #expect(bucket.latest.value.testPayload?.first?.name == "Initial")
        deliver.yield(updated)
        deliver.finish()
        #expect(try await fetch.value.name == "Fetched")
        #expect(bucket[1].map(\.name) == .available("Fetched"))
    }

    @Test("An automatic local hit leaves an earlier explicit local read running")
    func automaticHitPreservesLocalRead() async throws {
        let (reads, didRead) = AsyncStream<Void>.makeStream()
        let (values, provideValue) = AsyncStream<Int>.makeStream()
        let (loading, didRequestLoad) = AsyncStream<Void>.makeStream()
        defer { provideValue.finish() }

        let bucket = Bucket(
            Key<Int>("local.overlapping-reads"),
            local: LocalSource.optionalFixture {
                didRead.yield(())
                for await value in values { return value }
                throw Failure.rejected
            } persist: { _ in },
            remote: RemoteSource {
                Issue.record("Expected the snapshot load to stay local")
                throw Failure.rejected
            }
        )
        var read = reads.makeAsyncIterator()
        let local = Task { try await bucket.load(using: .local) }
        _ = await read.next()
        let automatic = Task {
            didRequestLoad.finish()
            return try await bucket.load()
        }
        for await _ in loading {}

        provideValue.yield(1)
        _ = await read.next()
        provideValue.yield(2)
        try await local.value
        try await automatic.value
        #expect(bucket.value == .available(2))
    }

    @Test("Remote fallback cancels an older fetch and lets an entry waiting for the snapshot proceed")
    func remoteFallbackPreservesWaitingEntry() async throws {
        let initial = Entry(id: 1, name: "Initial")
        let replacement = Entry(id: 2, name: "Replacement")
        let store = Store([initial])
        let (readingLocal, didStartLocal) = AsyncStream<Void>.makeStream()
        let (localGate, releaseLocal) = AsyncStream<Void>.makeStream()
        let (readingRemote, didStartRemote) = AsyncStream<Void>.makeStream()
        let (remoteGate, releaseRemote) = AsyncStream<Void>.makeStream()
        let (fetchingOld, didStartOld) = AsyncStream<Void>.makeStream()
        let (entryGate, releaseEntry) = AsyncStream<Void>.makeStream()
        let (waiting, didRequestEntry) = AsyncStream<Void>.makeStream()
        defer {
            releaseLocal.finish()
            releaseRemote.finish()
            releaseEntry.finish()
        }

        let bucket = Bucket(
            IndexedKey<Int, Entry>("local.entry-replacement"),
            local: LocalSource.optionalFixture {
                if let stored = await store.value { return stored }
                didStartLocal.finish()
                for await _ in localGate {}
                return nil
            } persist: { await store.write($0) },
            remote: RemoteSource {
                didStartRemote.finish()
                for await _ in remoteGate {}
                return [replacement]
            } loadEntry: { id in
                if id == initial.id {
                    didStartOld.finish()
                    for await _ in entryGate {}
                    try Task.checkCancellation()
                }
                return Entry(id: id, name: "Fetched")
            }
        )
        try await bucket.load()
        let old = Task { try await bucket.load(id: 1, using: .remote) }
        for await _ in fetchingOld {}
        await store.write(nil)
        let load = Task { try await bucket.load() }
        for await _ in readingLocal {}
        let next = Task {
            didRequestEntry.finish()
            return try await bucket.load(id: 2)
        }
        for await _ in waiting {}

        releaseLocal.finish()
        for await _ in readingRemote {}
        releaseEntry.finish()
        await #expect(throws: CancellationError.self) { try await old.value }
        releaseRemote.finish()
        try await load.value
        #expect(bucket.values.first?.name == "Replacement")
        #expect(try await next.value.name == "Replacement")
        #expect(bucket[2].map(\.name) == .available("Replacement"))
    }

    @Test("An automatic load re-reads the custom source before refreshing when validation is due")
    func readsBeforeRefreshing() async throws {
        let store = Store(1)
        let (started, request) = AsyncStream<Void>.makeStream()
        let (response, deliver) = AsyncStream<Int>.makeStream()
        let bucket = Bucket(
            Key<Int>("local.refresh"),
            staleAfter: .zero,
            local: LocalSource.optionalFixture { await store.value } persist: { await store.write($0) },
            remote: RemoteSource {
                request.yield(())
                request.finish()
                for await value in response { return value }
                throw Failure.rejected
            }
        )

        try await bucket.load(using: .local)
        #expect(bucket.latest.value == .available(1))
        await store.write(3)
        let refresh = Task { try await bucket.load() }
        for await _ in started {}
        #expect(bucket.value == .available(3))
        try await bucket.load(using: .local)
        #expect(bucket.latest.value == .available(3))
        deliver.yield(4)
        deliver.finish()
        try await refresh.value
        #expect(bucket.value == .available(4))
        #expect(await store.value == 4)
    }

    @Test("A local miss that reloads remotely supersedes an older page")
    func remoteFallbackSupersedesPage() async throws {
        let store = Store<[Int]>(nil)
        let (started, request) = AsyncStream<Void>.makeStream()
        let (blocked, release) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            IndexedKey<Int, Int>("local.page-replacement", indexedBy: { $0 }),
            local: LocalSource.optionalFixture { await store.value } persist: { await store.write($0) },
            remote: RemoteSource {
                Page(values: [1], next: 1)
            } nextPage: { (_: Int) in
                request.yield(())
                request.finish()
                for await _ in blocked {}
                return Page(values: [2], next: Optional<Int>.none)
            }
        )

        try await bucket.load()
        #expect(bucket.latest.value == .available([1]))
        let oldPage = Task { try await bucket.loadNext() }
        for await _ in started {}
        await store.write(nil)
        try await bucket.load()
        #expect(bucket.latest.value == .available([1]))
        release.finish()
        await #expect(throws: CancellationError.self) { try await oldPage.value }
        #expect(await store.value == [1])
        #expect(bucket.values == [1])
    }

    @Test("Rollback restores the source value captured before an optimistic edit")
    func rollbackToStoredValue() async throws {
        let store = Store(1)
        let bucket = Bucket(
            Key<Int>("local.rollback"),
            local: LocalSource.optionalFixture { await store.value } persist: { await store.write($0) }
        )
        try await bucket.load()
        #expect(bucket.latest.value == .available(1))
        await store.write(2)
        await #expect(throws: Failure.rejected) {
            try await bucket.mutate { mutation in
                try await mutation.update { _ in .available(3) } remote: {
                    throw Failure.rejected
                }
            }
        }
        #expect(bucket.value == .available(1))
        #expect(await store.value == 2)
        try await bucket.load()
        #expect(bucket.latest.value == .available(2))
    }

    private nonisolated struct Entry: Identifiable, Sendable {
        let id: Int
        let name: String
    }

    private enum Failure: Error { case rejected }

    private actor Store<Value: Sendable> {
        private(set) var value: Value?

        init(_ value: Value?) { self.value = value }

        func write(_ value: Value?) {
            self.value = value
        }
    }
}
