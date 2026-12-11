import Continuum
import Observation
import Testing

@Suite("Entry loading", .timeLimit(.minutes(1)))
struct LoadEntryTests {
    @Test("Policies replace existing entries in place and persist only collection members")
    func membershipAndPolicies() async throws {
        let service = Service()
        let bucket = makeBucket(service)
        try await bucket.load()
        #expect(try await bucket.load(id: 1) == Entry(1, "old"))
        #expect(await service.calls.isEmpty)
        #expect(try await bucket.load(id: 1, using: .remote) == Entry(1, "new"))
        #expect(bucket.values == [Entry(2, "old"), Entry(1, "new")])
        #expect(await service.writes.last! == bucket.values)
        let writes = await service.writes.count
        #expect(try await bucket.load(id: 3) == Entry(3, "new"))
        #expect(try await bucket.load(id: 3) == Entry(3, "new"))
        #expect(bucket[3] == .unavailable)
        #expect(bucket.keys == [2, 1])
        #expect(await service.writes.count == writes)
        #expect(await service.calls == [1, 3, 3])
        #expect(bucket.isLoaded)
    }

    @Test("Fetching an absent entry does not establish a list or persist anything")
    func absentList() async throws {
        let service = Service()
        let bucket = makeBucket(service)
        #expect(try await bucket.load(id: 1) == Entry(1, "new"))
        #expect(bucket[1] == .unavailable)
        #expect(!bucket.isLoaded)
        #expect(bucket.values.isEmpty)
        #expect(isReset(bucket.latest))
        #expect(await service.writes.isEmpty)

        try await bucket.reset()
        #expect(bucket[1] == .unavailable)
    }

    @Test("Remote lookup updates stored members before the bucket has loaded")
    func storedMemberWithoutPublication() async throws {
        let service = Service(stored: [Entry(2, "Stored"), Entry(1, "Old")])
        let bucket = makeBucket(service)

        #expect(try await bucket.load(id: 1) == Entry(1, "Old"))
        #expect(await service.calls.isEmpty)
        #expect(try await bucket.load(id: 1, using: .remote) == Entry(1, "new"))
        #expect(await service.stored == [Entry(2, "Stored"), Entry(1, "new")])
        #expect(bucket[1] == .unavailable)
        #expect(isReset(bucket.latest))
    }

    @Test("Remote lookup updates storage and publication without mixing their other members")
    func distinctStoredAndPublishedMembers() async throws {
        let service = Service()
        let bucket = makeBucket(service)
        try await bucket.load()
        try await service.persist([Entry(3, "Stored"), Entry(1, "Stored")])

        #expect(try await bucket.load(id: 1, using: .remote) == Entry(1, "new"))
        #expect(await service.stored == [Entry(3, "Stored"), Entry(1, "new")])
        #expect(bucket.values == [Entry(2, "old"), Entry(1, "new")])

        let writes = await service.writes.count
        #expect(try await bucket.load(id: 2, using: .remote) == Entry(2, "new"))
        #expect(await service.writes.count == writes)
        #expect(bucket.values == [Entry(2, "old"), Entry(1, "new")])
    }

    @Test("Automatic lookup skips storage after a confirmed removal fails to persist")
    func confirmedRemovalSkipsStaleStorage() async throws {
        let removed = Entry(1, "Removed")
        let retained = Entry(2, "Retained")
        let service = Service(stored: [removed, retained])
        let bucket = Bucket(
            IndexedKey<Int, Entry>("confirmed-removal"),
            local: LocalSource.optionalFixture { await service.stored } persist: { try await service.persist($0) },
            remote: RemoteSource { [retained] } loadEntry: { try await service.fetch($0) },
            mutate: Mutate { (id: Int) in
                .remote { id } apply: { entries, removedID in
                    .update(.available(entries.filter { $0.id != removedID }))
                }
            }
        )
        try await bucket.load()
        await service.failWrite(true)
        guard case .completedWithPersistenceFailure(let error) = try await bucket.mutate(1) else {
            Issue.record("Expected a confirmed write failure")
            return
        }
        #expect(error as? Failure == .failed)
        #expect(bucket.values == [retained])
        #expect(await service.stored == [removed, retained])
        await service.failFetch(true)

        #expect(try await bucket.load(id: 2) == retained)
        await #expect(throws: Failure.failed) { try await bucket.load(id: 1) }
        #expect(await service.calls == [1])
        #expect(try await bucket.load(id: 1, using: .local) == removed)
        #expect(bucket.values == [retained])
        #expect(bucket.loadError == nil)
    }

    @Test("A failed entry lookup leaves the list unavailable and throws to the caller")
    func failedLookupWithoutList() async throws {
        let service = Service()
        let bucket = makeBucket(service)
        await service.failFetch(true)
        await #expect(throws: Failure.self) { try await bucket.load(id: 1) }
        #expect(bucket.loadError == nil)
        #expect(isReset(bucket.latest))
        await service.failFetch(false)
        #expect(try await bucket.load(id: 1) == Entry(1, "new"))
        #expect(bucket[1] == .unavailable)
        #expect(bucket.loadError == nil)
        #expect(isReset(bucket.latest))
    }

    @Test("Missing loaders and incorrect identities throw without changing the collection")
    func invalidConfigurationAndIdentity() async throws {
        let bucket = Bucket(IndexedKey<Int, Entry>("entries"), remote: RemoteSource { [Entry(1, "old")] })
        try await bucket.load()
        #expect(try await bucket.load(id: 1) == Entry(1, "old"))
        await #expect(throws: ContinuumError.self) { try await bucket.load(id: 2) }
        let invalid = Bucket(
            IndexedKey<Int, Entry>("invalid"),
            remote: RemoteSource {
                [Entry(1, "old")]
            } loadEntry: { (_: Int) in Entry(2, "wrong") }
        )
        try await invalid.load()
        await #expect(throws: ContinuumError.self) { try await invalid.load(id: 1, using: .remote) }
        #expect(invalid.values == [Entry(1, "old")])
        #expect(invalid.loadError == nil)
        #expect(value(invalid.latest) == invalid.values)
    }

    @Test("Entry fetches preserve the collection load error through failure and success")
    func failures() async throws {
        let service = Service()
        let bucket = Bucket(
            IndexedKey<Int, Entry>("entries"),
            local: LocalSource.optionalFixture { [Entry(1, "old")] } persist: { try await service.persist($0) },
            remote: RemoteSource { throw Failure.refresh } loadEntry: { try await service.fetch($0) }
        )
        try await bucket.load()
        await #expect(throws: Failure.refresh) { try await bucket.load(using: .remote) }
        let old = bucket.values
        await service.failFetch(true)
        await #expect(throws: Failure.failed) { try await bucket.load(id: 1, using: .remote) }
        #expect(bucket.loadError as? Failure == .refresh)
        #expect(value(bucket.latest) == old)
        await service.failFetch(false)
        await service.failWrite(true)
        await #expect(throws: Failure.failed) { try await bucket.load(id: 1, using: .remote) }
        #expect(bucket.values == old)
        #expect(bucket.latest.error as? Failure == .refresh)
        #expect(value(bucket.latest) == old)
        #expect(await service.writes.last! == old)
        #expect(try await bucket.load(id: 1) == Entry(1, "old"))
        #expect(bucket.loadError as? Failure == .refresh)
        await service.failWrite(false)
        #expect(try await bucket.load(id: 1, using: .remote) == Entry(1, "new"))
        #expect(bucket.loadError as? Failure == .refresh)
        #expect(value(bucket.latest) == [Entry(1, "new")])
    }

    @Test("An entry lookup can return stored data when a concurrent snapshot refresh fails")
    func concurrentSnapshotFailure() async throws {
        let service = Service(stored: [Entry(1, "Stored")])
        let gate = Gate()
        let bucket = Bucket(
            IndexedKey<Int, Entry>("refresh-failure"),
            local: LocalSource.optionalFixture { await service.stored } persist: { try await service.persist($0) },
            remote: RemoteSource {
                [try await gate.fetch(0)]
            } loadEntry: { try await service.fetch($0) }
        )
        let refresh = Task { try await bucket.load(using: .remote) }
        await until { gate.calls == [0] }
        let (lookupStarted, signalLookup) = AsyncStream<Void>.makeStream()
        let lookup = Task {
            signalLookup.finish()
            return try await bucket.load(id: 1)
        }
        for await _ in lookupStarted {}
        gate.pending.removeValue(forKey: 0)?.resume(throwing: Failure.refresh)

        await #expect(throws: Failure.refresh) { try await refresh.value }
        #expect(try await lookup.value == Entry(1, "Stored"))
        #expect(bucket.loadError as? Failure == .refresh)
        #expect(await service.calls.isEmpty)
    }

    @Test("Duplicate ID requests share work; different IDs have independent fetches")
    func coalescing() async throws {
        let gate = Gate()
        let bucket = gatedBucket(gate)
        try await bucket.load()
        let first = Task { try await bucket.load(id: 3) }
        await until { gate.calls.count == 1 }
        let duplicate = Task { try await bucket.load(id: 3) }
        let second = Task { try await bucket.load(id: 4) }
        await until { gate.calls.count == 2 }
        #expect(bucket.values == [Entry(1, "old"), Entry(2, "old")])
        gate.finish(4)
        gate.finish(3)
        #expect(try await first.value == Entry(3, "new"))
        #expect(try await duplicate.value == Entry(3, "new"))
        #expect(try await second.value == Entry(4, "new"))
        #expect(bucket[3] == .unavailable)
        #expect(bucket[4] == .unavailable)
        #expect(gate.calls.sorted() == [3, 4])
        #expect(bucket.values == [Entry(1, "old"), Entry(2, "old")])
    }

    @Test("Remote entry loads supersede same-ID work without cancelling other IDs")
    func remoteReplacement() async throws {
        let gate = Gate()
        let bucket = gatedBucket(gate)
        try await bucket.load()
        let old = Task { try await bucket.load(id: 1, using: .remote) }
        await until { gate.calls.count == 1 }
        let oldContinuation = gate.pending.removeValue(forKey: 1)!
        let other = Task { try await bucket.load(id: 2, using: .remote) }
        await until { gate.calls.count == 2 }
        let replacement = Task { try await bucket.load(id: 1, using: .remote) }
        await until { gate.calls.count == 3 }
        gate.finish(1)
        #expect(try await replacement.value == Entry(1, "new"))
        #expect(bucket[1] == .available(Entry(1, "new")))
        oldContinuation.resume(returning: Entry(1, "obsolete"))
        await #expect(throws: CancellationError.self) { try await old.value }
        gate.finish(2)
        #expect(try await other.value == Entry(2, "new"))
        #expect(bucket.values == [Entry(1, "new"), Entry(2, "new")])
    }

    @Test("Remote replacement waits for cancelled entry persistence before committing")
    func replacementDuringPersistence() async throws {
        let writes = WriteGate()
        let gate = Gate()
        let bucket = Bucket(
            IndexedKey<Int, Entry>("replacing-write"),
            local: LocalSource.optionalFixture { await writes.snapshot } persist: { try await writes.persist($0) },
            remote: RemoteSource {
                [Entry(1, "old")]
            } loadEntry: { try await gate.fetch($0) }
        )
        try await bucket.load()
        writes.block = true
        let old = Task { try await bucket.load(id: 1, using: .remote) }
        await until { gate.calls.count == 1 }
        gate.finish(1)
        await until { writes.pending != nil }
        let replacement = Task { try await bucket.load(id: 1, using: .remote) }
        await until { writes.cancelled }
        writes.finish()
        await until { gate.calls.count == 2 }
        gate.pending.removeValue(forKey: 1)?.resume(returning: Entry(1, "fresh"))
        #expect(try await replacement.value == Entry(1, "fresh"))
        await #expect(throws: CancellationError.self) { try await old.value }
        #expect(bucket[1] == .available(Entry(1, "fresh")))
        #expect(writes.snapshots.last! == [Entry(1, "fresh")])
    }

    @Test("Reset, removal, and a replacement load reject cancellation-uncooperative entry fetches", arguments: [0, 1, 2])
    func supersession(_ operation: Int) async throws {
        let gate = Gate()
        let bucket = gatedBucket(gate)
        try await bucket.load()
        let pending = Task { try await bucket.load(id: 1, using: .remote) }
        await until { gate.calls.count == 1 }
        switch operation {
        case 0: try await bucket.reset()
        case 1: try await bucket.delete(1)
        default: try await bucket.load(using: .remote)
        }
        let expected = bucket.values
        gate.finish(1)
        await #expect(throws: CancellationError.self) { try await pending.value }
        #expect(bucket.values == expected)
    }

    @Test("Entry refresh preserves pagination")
    func pagination() async throws {
        let bucket = Bucket(
            IndexedKey<Int, Entry>("paged"),
            remote: RemoteSource {
                Page(value: [Entry(1, "old")], next: 2)
            } loadEntry: { id in
                Entry(id, "new")
            } nextPage: { cursor in
                Page(value: [Entry(cursor, "page")], next: nil)
            }
        )
        try await bucket.load()
        #expect(try await bucket.load(id: 1, using: .remote) == Entry(1, "new"))
        #expect(bucket.hasNextPage)
        try await bucket.loadNext()
        #expect(bucket.values == [Entry(1, "new"), Entry(2, "page")])
        #expect(!bucket.hasNextPage)
    }

    @Test("An entry loader preserves both directions of replacing pagination")
    func bidirectionalPagination() async throws {
        let bucket = Bucket(
            IndexedKey<Int, Entry>("entry-pages"),
            remote: RemoteSource(pagination: .replacing) {
                Page(value: [Entry(2, "initial")], next: 3, previous: 1)
            } loadEntry: { id in
                Entry(id, "updated")
            } page: { cursor in
                Page(value: [Entry(cursor, "page")], next: cursor + 1, previous: nil)
            }
        )
        try await bucket.load()
        #expect(try await bucket.load(id: 2, using: .remote) == Entry(2, "updated"))
        #expect(bucket.pagination.hasPreviousPage)
        try await bucket.loadPrevious()
        #expect(bucket.values == [Entry(1, "page")])
        try await bucket.loadNext()
        #expect(bucket.values == [Entry(2, "page")])
    }

    @Test("Selected indexed partitions support entry loading")
    func partition() async throws {
        let bucket = PartitionedBucket(
            IndexedKey<Int, Entry>("partitioned"),
            partitionedBy: String.self,
            remote: { query in
                RemoteSource {
                    [Entry(1, query)]
                } loadEntry: { id in Entry(id, query) }
            }
        )
        let selected = bucket["query"]
        #expect(try await selected.load(id: 1) == Entry(1, "query"))
        #expect(selected[1] == .unavailable)
        #expect(!selected.isLoaded)
    }

    @Test("Reset waits for an entry write and prevents late publication or persistence resurrection")
    func resetDuringPersistence() async throws {
        let writes = WriteGate()
        let bucket = Bucket(
            IndexedKey<Int, Entry>("persisting"),
            local: LocalSource.optionalFixture { await writes.snapshot } persist: { try await writes.persist($0) },
            remote: RemoteSource {
                [Entry(1, "old")]
            } loadEntry: { id in Entry(id, "new") }
        )
        try await bucket.load()
        writes.block = true
        let load = Task { try await bucket.load(id: 1, using: .remote) }
        await until { writes.pending != nil }
        #expect(bucket[1] == .available(Entry(1, "old")))
        let reset = Task { try await bucket.reset() }
        await until { !bucket.isLoaded }
        writes.finish()
        try await reset.value
        await #expect(throws: CancellationError.self) { try await load.value }
        #expect(bucket.values.isEmpty)
        #expect(writes.snapshots.last! == nil)
    }

    @Test("Entry reconciliation cancels an older page and preserves its cursor for retry")
    func pendingPage() async throws {
        let gate = Gate()
        let bucket = Bucket(
            IndexedKey<Int, Entry>("pending-page"),
            remote: RemoteSource {
                Page(value: [Entry(1, "old")], next: 2)
            } loadEntry: { id in Entry(id, "new") } nextPage: { cursor in
                Page(value: [try await gate.fetch(cursor)], next: Optional<Int>.none)
            }
        )
        try await bucket.load()
        let page = Task { try await bucket.loadNext() }
        await until { gate.calls.count == 1 }
        #expect(try await bucket.load(id: 1, using: .remote) == Entry(1, "new"))
        #expect(bucket.hasNextPage)
        gate.finish(2)
        await #expect(throws: CancellationError.self) { try await page.value }
        #expect(bucket.values == [Entry(1, "new")])
        let retry = Task { try await bucket.loadNext() }
        await until { gate.calls.count == 2 }
        gate.finish(2)
        try await retry.value
        #expect(bucket.values == [Entry(1, "new"), Entry(2, "new")])
    }

    @Test("Entry reconciliation keeps a page that begins persisting during the local read")
    func pagePersistsDuringEntryRead() async throws {
        let store = WriteGate()
        let gate = Gate()
        let (pageReady, signalPageReady) = AsyncStream<Void>.makeStream()
        let key = IndexedKey<Int, Entry>("persisting-page", indexedBy: { entry in
            if entry.id == 2 { signalPageReady.finish() }
            return entry.id
        })
        let bucket = Bucket(
            key,
            local: LocalSource.optionalFixture { await store.read() } persist: { try await store.persist($0) },
            remote: RemoteSource {
                Page(value: [Entry(1, "old")], next: 2)
            } loadEntry: { id in Entry(id, "updated") } page: { cursor in
                Page(value: [try await gate.fetch(cursor)], next: 3)
            }
        )
        try await bucket.load()
        let page = Task { try await bucket.loadNext() }
        await until { gate.calls == [2] }

        store.blockRead = true
        let lookup = Task { try await bucket.load(id: 1, using: .remote) }
        await until { store.pendingRead != nil }
        gate.finish(2)
        for await _ in pageReady {}
        store.finishRead()

        try await page.value
        #expect(try await lookup.value == Entry(1, "updated"))
        #expect(bucket.values == [Entry(1, "updated"), Entry(2, "new")])
        #expect(store.snapshot == bucket.values)
        #expect(bucket.hasNextPage)
    }

    @Test("Cancelling one entry waiter does not cancel shared work")
    func cancelledWaiter() async throws {
        let gate = Gate()
        let bucket = gatedBucket(gate)
        try await bucket.load()
        let cancelled = Task { try await bucket.load(id: 1, using: .remote) }
        await until { gate.calls.count == 1 }
        cancelled.cancel()
        #expect(try await bucket.load(id: 1) == Entry(1, "old"))
        gate.finish(1)
        await #expect(throws: CancellationError.self) { try await cancelled.value }
        #expect(bucket[1] == .available(Entry(1, "new")))
        #expect(gate.calls == [1])
    }
}

private nonisolated struct Entry: Identifiable, Sendable, Equatable {
    let id: Int
    let name: String
    init(_ id: Int, _ name: String) { self.id = id; self.name = name }
}
private enum Failure: Error { case failed, refresh }
private actor Service {
    var calls: [Int] = []
    var writes: [[Entry]?] = []
    var fetchFails = false
    var writeFails = false
    var stored: [Entry]?
    init(stored: [Entry]? = nil) { self.stored = stored }
    func fetch(_ id: Int) throws -> Entry {
        calls.append(id)
        if fetchFails { throw Failure.failed }
        return Entry(id, "new")
    }
    func persist(_ entries: [Entry]?) throws {
        writes.append(entries)
        if writeFails { writeFails = false; throw Failure.failed }
        stored = entries
    }
    func failFetch(_ enabled: Bool) { fetchFails = enabled }
    func failWrite(_ enabled: Bool) { writeFails = enabled }
}
private func makeBucket(_ service: Service) -> IndexedBucket<Int, Entry, RemoteKind.WithEntries<RemoteKind.Snapshot>> {
    Bucket(
        IndexedKey<Int, Entry>("entries"),
        local: LocalSource.optionalFixture { await service.stored } persist: { try await service.persist($0) },
        remote: RemoteSource {
            [Entry(2, "old"), Entry(1, "old")]
        } loadEntry: { try await service.fetch($0) }
    )
}
@Observable private final class Gate {
    var calls: [Int] = []
    @ObservationIgnored var pending: [Int: CheckedContinuation<Entry, any Error>] = [:]
    func fetch(_ id: Int) async throws -> Entry {
        try await withCheckedThrowingContinuation { continuation in
            pending[id] = continuation
            calls.append(id)
        }
    }
    func finish(_ id: Int) { pending.removeValue(forKey: id)?.resume(returning: Entry(id, "new")) }
}
private func gatedBucket(_ gate: Gate) -> IndexedBucket<Int, Entry, RemoteKind.WithEntries<RemoteKind.Snapshot>> {
    Bucket(
        IndexedKey<Int, Entry>("gated"),
        remote: RemoteSource {
            [Entry(1, "old"), Entry(2, "old")]
        } loadEntry: { try await gate.fetch($0) }
    )
}
private func until(_ condition: @escaping @MainActor () -> Bool) async {
    while !Task.isCancelled {
        let (stream, continuation) = AsyncStream<Void>.makeStream()
        let done = withObservationTracking { condition() } onChange: {
            continuation.yield(())
            continuation.finish()
        }
        if done { continuation.finish(); return }
        var iterator = stream.makeAsyncIterator()
        _ = await iterator.next()
    }
}
private func value<T>(_ update: Update<T>) -> T? {
    if case .available(let value) = update.value { return value }
    return nil
}
private func isReset<T>(_ update: Update<T>) -> Bool {
    if case .unavailable = update.value, update.error == nil { return true }
    return false
}

@Observable private final class WriteGate {
    var block = false
    var blockRead = false
    var cancelled = false
    var snapshots: [[Entry]?] = []
    var snapshot: [Entry]? { snapshots.last ?? nil }
    var pending: CheckedContinuation<Void, Never>?
    var pendingRead: CheckedContinuation<Void, Never>?
    func read() async -> [Entry]? {
        if blockRead {
            blockRead = false
            await withCheckedContinuation { pendingRead = $0 }
        }
        return snapshot
    }
    func finishRead() { pendingRead?.resume(); pendingRead = nil }

    func persist(_ snapshot: [Entry]?) async throws {
        snapshots.append(snapshot)
        if block {
            block = false
            await withTaskCancellationHandler {
                await withCheckedContinuation { pending = $0 }
            } onCancel: {
                Task { @MainActor in self.cancelled = true }
            }
        }
    }
    func finish() { pending?.resume(); pending = nil }
}
