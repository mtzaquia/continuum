import Continuum
import Observation
import Testing

@Suite("Relationship inputs", .timeLimit(.minutes(1)))
struct RelationshipInputTests {
    @Test("Local policy loads only the root from storage and still waits for the resolver")
    func localRoot() async throws {
        let lookups = EntryLookups()
        let posts = ValueBucket(
            [Post].self,
            local: LocalSource.testStore { [Post(authorID: 2), Post(authorID: 2)] },
            remote: RemoteSource { throw LookupFailure.offline }
        )
        let screen = Composition {
            Input(posts).resolving(\.authorID) { try await lookups.load($0) }
        } transform: { pair in pair.related[2]?.name ?? "" }

        let load = Task { await screen.load(using: .local) }
        await lookups.waitForCalls(1)
        #expect(screen.isLoading)
        await lookups.finish(2, with: .success("Two"))
        await load.value
        #expect(screen.latest.value == .available("Two"))
        #expect(screen.error == nil)
        #expect(await lookups.calls == [2])
    }

    @Test("Pages and cache hits reuse IDs while full remote refreshes resolve them again")
    func refresh() async throws {
        let posts = ValueBucket(
            [Int].self,
            remote: RemoteSource { Page(values: [1], next: 1) }
                nextPage: { (_: Int) in Page(values: [1, 2], next: nil) }
        )
        var calls: [Int] = []
        let screen = Composition {
            Input(posts).resolving(\.self) { id in
                calls.append(id)
                return calls.count
            }
        } transform: { pair in pair.root.compactMap { pair.related[$0] } }

        await screen.load()
        #expect(screen.latest.value == .available([1]))
        try await posts.loadNext()
        await screen.load()
        #expect(screen.latest.value == .available([1, 1, 2]))
        #expect(calls == [1, 2])

        await screen.load(using: .remoteWhenAvailable)
        #expect(screen.latest.value == .available([3]))
        try await posts.load(using: .remote)
        await waitUntil { screen.latest.value == .available([4]) }
        #expect(calls == [1, 2, 1, 1])
    }

    @Test("A failed refresh lookup retains the previous pair and an explicit retry can recover")
    func refreshFailure() async throws {
        let posts = ValueBucket([Int].self, remote: RemoteSource { [1] })
        let derived = Composition { Input(posts) } transform: { $0 }
        var attempts = 0
        let screen = Composition {
            Input(derived).resolving(\.self) { _ in
                attempts += 1
                if attempts == 2 { throw LookupFailure.offline }
                return attempts
            }
        } transform: { $0.related[1] }

        await screen.load()
        #expect(screen.latest.value == .available(1))
        await screen.load(using: .remoteWhenAvailable)
        #expect(screen.latest.value == .available(1))
        #expect((screen.error as? CompositionError)?.errors.first as? LookupFailure == .offline)
        #expect(posts.error == nil)
        await screen.load()
        #expect(screen.latest.value == .available(3))
        #expect(screen.error == nil)
    }

    @Test("An observed root evicts removed IDs and resolves them again when reintroduced")
    func evictsRemovedIDs() async throws {
        let posts = ValueBucket([Int].self, local: .inMemory(initialValue: .available([1, 2])), mutate: { (ids: [Int]) in .update { _ in .available(ids) } })
        var calls: [Int] = []
        let screen = Composition {
            Input(posts, loads: false).resolving(\.self) { id in
                calls.append(id)
                return id
            }
        } transform: { $0.related.keys.sorted() }

        await screen.load()
        #expect(screen.latest.value == .available([1, 2]))
        try await posts.mutate([2])
        await waitUntil { screen.latest.value == .available([2]) }
        try await posts.mutate([1, 2])
        await screen.load()
        #expect(screen.latest.value == .available([1, 2]))
        #expect(calls.sorted() == [1, 1, 2])
        try await posts.reset()
        await waitUntil { !screen.latest.value.isAvailable }
        #expect(screen.error == nil)
    }

    @Test("Cancelling one waiter leaves shared lookups active")
    func cancellation() async throws {
        let posts = ValueBucket([Int].self, local: .inMemory(initialValue: .available([1])))
        let lookups = EntryLookups()
        let screen = Composition {
            Input(posts).resolving(\.self) { try await lookups.load($0) }
        } transform: { pair in pair.related[1]?.name ?? "" }
        let first = Task { await screen.load() }
        await lookups.waitForCalls(1)
        await waitUntil { screen.isLoading }
        first.cancel()
        await first.value
        #expect(!screen.isLoading)
        await lookups.finish(1, with: .success("One"))
        await screen.load()
        #expect(screen.latest.value == .available("One"))
        #expect(await lookups.calls == [1])
    }

    @Test("An optional relationship observes the root without loading it and retries a failed resolver")
    func observationOnly() async throws {
        let roots = RootLoads()
        let posts = ValueBucket([Int].self, remote: RemoteSource {
            await roots.record()
            return [1]
        })
        var attempts = 0
        let screen = Composition {
            Input(posts, loads: false).resolving(\.self) { id in
                attempts += 1
                if attempts == 1 { throw LookupFailure.offline }
                return id
            }.optional()
        } transform: { pair in pair?.related[1] ?? 0 }

        await screen.load(using: .remoteWhenAvailable)
        #expect(await roots.count == 0)
        #expect(screen.latest.value == .available(0))
        try await posts.load()
        await waitUntil { screen.error != nil }
        #expect(screen.latest.value == .available(0))
        await screen.load(using: .remoteWhenAvailable)
        #expect(await roots.count == 1)
        #expect(screen.latest.value == .available(1))
        #expect(screen.error == nil)
    }

    @Test("Releasing a relationship input cancels its pending work")
    func releaseCancelsLookups() async {
        let posts = ValueBucket([Int].self, local: .inMemory(initialValue: .available([1])))
        let (started, didStart) = AsyncStream<Void>.makeStream()
        let (cancelled, didCancel) = AsyncStream<Void>.makeStream()
        let (gate, release) = AsyncStream<Void>.makeStream()
        defer { release.finish() }
        var screen: Composition<Int>? = Composition {
            Input(posts).resolving(\.self) { id in
                didStart.finish()
                for await _ in gate {}
                if Task.isCancelled { didCancel.finish() }
                return id
            }
        } transform: { $0.root.count }
        for await _ in started {}
        #expect(screen != nil)
        screen = nil
        for await _ in cancelled {}
    }

    @Test("Remote root loads reuse local entries and fetch distinct missing IDs in parallel")
    func resolvesMissingEntries() async throws {
        let lookups = EntryLookups()
        let authors = IndexedBucket(
            id: \Author.id,
            local: .inMemory(initialValue: .available([Author(id: 1, name: "Local")])),
            mutate: { (author: Author) in
                .update { _ in .available([author]) }
            }
        )
        let roots = RootLoads()
        let posts = ValueBucket(
            [Post].self,
            remote: RemoteSource {
                await roots.record()
                return [Post(authorID: 1), Post(authorID: 2), Post(authorID: 3), Post(authorID: 2)]
            }
        )
        let child = Composition {
            Input(posts).resolving(\.authorID) { id in
                if let author = authors.items[id: id] { return author }
                return try await lookups.load(id)
            }
        } transform: { $0 }
        let screen = Composition {
            Input(child)
            Input(posts)
        } transform: { $0.related.count + $1.count }

        let load = Task { await screen.load(using: .remoteWhenAvailable) }
        await lookups.waitForCalls(2)
        let calls = await lookups.calls
        let rootCalls = await roots.count
        #expect(calls.sorted() == [2, 3])
        #expect(rootCalls == 1)
        #expect(child.isLoading)
        #expect(snapshot(child.latest) == nil)
        await lookups.finish(2, with: .success("Two"))
        await lookups.finish(3, with: .success("Three"))
        await load.value

        let result = try #require(snapshot(child.latest))
        #expect(result.root.map(\.authorID) == [1, 2, 3, 2])
        #expect(result.related[1]?.name == "Local")
        #expect(result.related[2]?.name == "Two")
        #expect(result.related[3]?.name == "Three")
        #expect(authors.values.map(\.id) == [1])
        #expect(snapshot(screen.latest) == 7)

        try await authors.mutate(Author(id: 1, name: "Edited"))
        await child.load()
        #expect(snapshot(child.latest)?.related[1]?.name == "Local")
        try await authors.reset()
        await child.load()
        #expect(snapshot(child.latest)?.related[1]?.name == "Local")
        let callsAfterEdit = await lookups.calls
        #expect(callsAfterEdit.sorted() == [2, 3])
    }

    @Test("A complete cached relationship publishes during refresh and stays visible through final lookups")
    func publishesCachedPairDuringRefresh() async throws {
        let lookups = EntryLookups()
        let authors = IndexedBucket(
            id: \Author.id,
            local: .inMemory(initialValue: .available([Author(id: 1, name: "Local")]))
        )
        let (refreshing, didStartRefresh) = AsyncStream<Void>.makeStream()
        let (resume, allowRefreshToFinish) = AsyncStream<Void>.makeStream()
        defer { allowRefreshToFinish.finish() }

        let posts = ValueBucket(
            [Post].self,
            staleAfter: .zero,
            local: LocalSource.optionalFixture { [Post(authorID: 1)] } persist: { _ in },
            remote: RemoteSource {
                didStartRefresh.finish()
                for await _ in resume {}
                return [Post(authorID: 2)]
            }
        )
        let screen = Composition {
            Input(posts).resolving(\.authorID) { id in
                if let author = authors.items[id: id] { return author }
                return try await lookups.load(id)
            }
        } transform: { $0 }

        let loading = Task { await screen.load() }
        for await _ in refreshing {}
        await withTaskGroup(of: Void.self) { group in
            group.addTask { await waitUntil { snapshot(screen.latest) != nil } }
            group.addTask { try? await Task.sleep(for: .seconds(2)) }
            _ = await group.next()
            group.cancelAll()
        }
        #expect(snapshot(screen.latest)?.root.map(\.authorID) == [1])
        #expect(snapshot(screen.latest)?.related[1]?.name == "Local")
        #expect(screen.isLoading)

        allowRefreshToFinish.finish()
        await lookups.waitForCalls(1)
        #expect(await lookups.calls == [2])
        #expect(snapshot(screen.latest)?.root.map(\.authorID) == [1])
        #expect(screen.isLoading)
        await lookups.finish(2, with: .success("Remote"))
        await loading.value

        #expect(snapshot(screen.latest)?.root.map(\.authorID) == [2])
        #expect(snapshot(screen.latest)?.related[2]?.name == "Remote")
        #expect(!screen.isLoading)
    }

    @Test("A failed page lookup retains the complete feed and retries without moving the cursor")
    func retriesCurrentPage() async throws {
        let lookups = EntryLookups()
        let pages = RootLoads()
        let authors = IndexedBucket(
            id: \Author.id,
            local: .inMemory(initialValue: .available([Author(id: 1, name: "Local")])),
            mutate: { (author: Author) in
                .update { _ in .available([author]) }
            }
        )
        let posts = ValueBucket(
            [Post].self,
            remote: RemoteSource {
                Page(values: [Post(authorID: 1)], next: 1)
            } nextPage: { (_: Int) in
                await pages.record()
                return Page(values: [Post(authorID: 2), Post(authorID: 3)], next: nil)
            }
        )
        let screen = Composition {
            Input(posts).resolving(\.authorID) { id in
                if let author = authors.items[id: id] { return author }
                return try await lookups.load(id)
            }
        } transform: { $0.root.count }
        await screen.load()
        #expect(snapshot(screen.latest) == 1)

        try await posts.loadNext()
        #expect(posts.value.map(\.count) == .available(3))
        await lookups.waitForCalls(2)
        await lookups.finish(2, with: .success("Two"))
        await lookups.finish(3, with: .failure(.offline))
        await waitUntil { screen.error != nil }
        #expect(snapshot(screen.latest) == 1)
        #expect((screen.error as? CompositionError)?.errors.first as? LookupFailure == .offline)
        #expect(authors.error == nil)
        #expect(!posts.pagination.hasNextPage)

        try await authors.mutate(Author(id: 1, name: "Edited"))
        let retry = Task { await screen.load() }
        await lookups.waitForCalls(3)
        #expect(screen.error != nil)
        #expect(screen.isLoading)
        let calls = await lookups.calls
        #expect(calls.sorted() == [2, 3, 3])
        await lookups.finish(3, with: .success("Three"))
        await retry.value
        #expect(snapshot(screen.latest) == 3)
        let pageCalls = await pages.count
        #expect(pageCalls == 1)
        #expect(screen.error == nil)
    }

    @Test("A composition load waits for the current page and keeps lookups for IDs already in flight")
    func pageArrivesDuringLoad() async throws {
        let lookups = EntryLookups()
        let posts = ValueBucket(
            [Post].self,
            remote: RemoteSource {
                Page(values: [Post(authorID: 2)], next: 1)
            } nextPage: { (_: Int) in Page(values: [Post(authorID: 3)], next: nil) }
        )
        let screen = Composition {
            Input(posts).resolving(\.authorID) { try await lookups.load($0) }
        } transform: { $0.root.count }
        let loading = Task { await screen.load() }

        await lookups.waitForCalls(1)
        try await posts.loadNext()
        await lookups.waitForCalls(2)
        await lookups.finish(2, with: .success("Two"))
        #expect(screen.isLoading)
        #expect(snapshot(screen.latest) == nil)
        await lookups.finish(3, with: .success("Three"))
        await loading.value

        #expect(snapshot(screen.latest) == 2)
        #expect(await lookups.calls == [2, 3])
        #expect(!screen.isLoading)
    }

    @Test("Resetting the root fences late relationship results")
    func resetDuringLookup() async throws {
        let lookups = EntryLookups()
        let posts = ValueBucket([Post].self, local: LocalSource.testStore { [Post(authorID: 2)] })
        let screen = Composition {
            Input(posts).resolving(\.authorID) { try await lookups.load($0) }
        } transform: { $0 }
        let loading = Task { await screen.load() }
        await lookups.waitForCalls(1)
        try await posts.reset()
        await lookups.finish(2, with: .success("Obsolete"))
        await loading.value
        if case .unavailable = screen.latest.value, screen.latest.error == nil {} else { Issue.record("Expected reset after the obsolete lookup returned") }
        #expect(screen.error == nil)
        #expect(!screen.isLoading)
    }

}

private nonisolated struct Post: Sendable { let authorID: Int }
private nonisolated struct Author: Identifiable, Sendable { let id: Int; let name: String }
private enum LookupFailure: Error { case offline }

private actor RootLoads {
    private(set) var count = 0
    func record() { count += 1 }
}

private actor EntryLookups {
    private(set) var calls: [Int] = []
    private var pending: [Int: CheckedContinuation<Author, any Error>] = [:]
    private var waiting: [(Int, CheckedContinuation<Void, Never>)] = []

    func load(_ id: Int) async throws -> Author {
        try await withCheckedThrowingContinuation { continuation in
            pending[id] = continuation
            calls.append(id)
            waiting.removeAll { count, waiter in
                guard calls.count >= count else { return false }
                waiter.resume()
                return true
            }
        }
    }

    func waitForCalls(_ count: Int) async {
        guard calls.count < count else { return }
        await withCheckedContinuation { waiting.append((count, $0)) }
    }

    func finish(_ id: Int, with result: Result<String, LookupFailure>) {
        pending.removeValue(forKey: id)?.resume(with: result.map { Author(id: id, name: $0) })
    }
}

private func snapshot<Value>(_ update: Update<Value>) -> Value? {
    guard case .available(let value) = update.value else { return nil }
    return value
}

private func waitUntil(_ predicate: @escaping @MainActor () -> Bool) async {
    while !Task.isCancelled {
        let (changes, signal) = AsyncStream<Void>.makeStream()
        if withObservationTracking(predicate, onChange: { signal.yield(()) }) { return }
        for await _ in changes { break }
    }
}
