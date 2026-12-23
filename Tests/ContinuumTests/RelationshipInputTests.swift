import Continuum
import Observation
import Testing

@Suite("Relationship inputs", .timeLimit(.minutes(1)))
struct RelationshipInputTests {
    @Test("Finishing lookups uses the observed root and keeps optional nil entries")
    func observedRoot() async throws {
        var reads = 0
        let calls = LookupLog()
        let rows = Composition {
            Input {
                reads += 1
                return [1, 1]
            }.resolving(\.self) { id -> String? in
                await calls.record(id)
                return nil
            }
        } transform: { $0 }

        await rows.load()
        let pair = try rows.value.get()
        #expect(reads == 1)
        #expect(await calls.ids.count == 1)
        #expect(pair.root == [1, 1])
        #expect(pair.related.keys.contains(1))
        #expect(rows.error == nil)
    }

    @Test("An overlapping load cannot retry the failure of a newer attempt")
    func overlappingRetries() async {
        let gate = OperationGate<Void>()
        let posts = DelayedRoot(gate: gate)
        let calls = LookupLog()
        let rows = Composition {
            Input(update: { Update(value: posts.value) }, load: posts.load).resolving(\.self) { id -> Int in
                if await calls.record(id) < 3 { throw LookupFailure.offline }
                return id
            }
        } transform: { $0.root }

        await waitUntil { rows.error != nil }
        let slow = Task { await rows.load(using: .local) }
        await gate.started()
        await rows.load()
        #expect(await calls.ids.count == 2)
        await gate.finish(())
        await slow.value
        #expect(await calls.ids.count == 2)
        #expect(rows.error != nil)
        await rows.load()
        #expect(await calls.ids.count == 3)
        #expect(rows.value == .available([1]))
        #expect(rows.error == nil)
    }

    @Test("A full refresh replaces an in-flight lookup for the same ID", arguments: BucketForm.allCases)
    func replacedLookup(form: BucketForm) async {
        let first = OperationGate<String>()
        let replacement = OperationGate<String>()
        let (returned, didReturn) = AsyncStream<Void>.makeStream()
        let calls = LookupLog()
        let posts = Bucket(
            [Int].self, local: .inMemory(initialValue: .available([1])), remote: .snapshot { [1] }
        ).tested(as: form)
        let rows = Composition {
            Input(posts).resolving(\.self) { id in
                if await calls.record(id) == 1 {
                    let name = await first.wait()
                    #expect(Task.isCancelled)
                    didReturn.finish()
                    return name
                }
                return await replacement.wait()
            }
        } transform: { $0.related[1] }

        await first.started()
        let refresh = Task { await rows.load(using: .remoteWhenAvailable) }
        await replacement.started()
        await first.finish("obsolete")
        for await _ in returned {}
        #expect(rows.isLoading)
        #expect(!rows.value.isAvailable)
        await replacement.finish("current")
        await refresh.value
        #expect(rows.value == .available("current"))
        #expect(await calls.ids.count == 2)
    }

    @Test("The first failure follows root order, including after reordering", arguments: BucketForm.allCases)
    func orderedFailures(form: BucketForm) async throws {
        struct Missing: Error, Equatable { let id: Int }
        let posts = Bucket(
            [Int].self, local: .inMemory(initialValue: .available([2, 1, 2])),
            mutations: Replacement<[Int]>()
        ).tested(as: form)
        let calls = LookupLog()
        let (secondFailed, didFail) = AsyncStream<Void>.makeStream()
        let rows = Composition {
            Input(posts).resolving(\.self) { id -> Int in
                await calls.record(id)
                // Make the second ID in root order fail before the first.
                if id == 1 {
                    defer { didFail.finish() }
                    throw Missing(id: id)
                }
                for await _ in secondFailed {}
                throw Missing(id: id)
            }
        } transform: { $0.root }
        await waitUntil { rows.error != nil }
        #expect((rows.error as? CompositionError)?.errors.first as? Missing == Missing(id: 2))
        try await posts.replace([1, 2])
        await waitUntil { ((rows.error as? CompositionError)?.errors.first as? Missing)?.id == 1 }
        #expect(await calls.ids.count == 2)
        try await posts.replace([])
        await waitUntil { rows.value == .available([]) }
        #expect(rows.error == nil)
    }

    @Test("Local policy loads only the root from storage and still waits for the resolver",
          arguments: BucketForm.allCases)
    func localRoot(form: BucketForm) async throws {
        let lookups = EntryLookups()
        let posts = Bucket(
            [Post].self,
            local: LocalSource.testStore { [Post(authorID: 2), Post(authorID: 2)] },
            remote: .snapshot { throw LookupFailure.offline }
        ).tested(as: form)
        let screen = Composition {
            Input(posts).resolving(\.authorID) { try await lookups.load($0) }
        } transform: { pair in pair.related[2]?.name ?? "" }

        let load = Task { await screen.load(using: .local) }
        await lookups.waitForCalls(1)
        #expect(screen.isLoading)
        await lookups.finish(2, with: .success("Two"))
        await load.value
        #expect(screen.value == .available("Two"))
        #expect(screen.error == nil)
        #expect(await lookups.calls == [2])
    }

    @Test("Pages and cache hits reuse IDs while full remote refreshes resolve them again",
          arguments: BucketForm.allCases)
    func refresh(form: BucketForm) async throws {
        let posts = Bucket(
            [Int].self,
            remote: .initial { Page(value: [1], next: 1) }
                next: { (_: Int) in Page(value: [1, 2], next: nil) }
        ).tested(as: form)
        let calls = LookupLog()
        let screen = Composition {
            Input(posts).resolving(\.self) { id in
                await calls.record(id)
            }
        } transform: { pair in pair.root.compactMap { pair.related[$0] } }

        await screen.load()
        #expect(screen.value == .available([1]))
        try await posts.loadNext()
        await screen.load()
        #expect(screen.value == .available([1, 1, 2]))
        #expect(await calls.ids == [1, 2])

        await screen.load(using: .remoteWhenAvailable)
        #expect(screen.value == .available([3]))
        await posts.load(using: .remote)
        await waitUntil { screen.value == .available([4]) }
        #expect(await calls.ids == [1, 2, 1, 1])
    }

    @Test("A failed refresh lookup retains the previous pair and an explicit retry can recover",
          arguments: BucketForm.allCases)
    func refreshFailure(form: BucketForm) async throws {
        let posts = Bucket([Int].self, remote: .snapshot { [1] }).tested(as: form)
        let derived = Composition { Input(posts) } transform: { $0 }
        let calls = LookupLog()
        let screen = Composition {
            Input(derived).resolving(\.self) { id in
                let attempt = await calls.record(id)
                if attempt == 2 { throw LookupFailure.offline }
                return attempt
            }
        } transform: { $0.related[1] }

        await screen.load()
        #expect(screen.value == .available(1))
        await screen.load(using: .remoteWhenAvailable)
        #expect(screen.value == .available(1))
        #expect((screen.error as? CompositionError)?.errors.first as? LookupFailure == .offline)
        #expect(posts.error == nil)
        await screen.load()
        #expect(screen.value == .available(3))
        #expect(screen.error == nil)
    }

    @Test("An observed root evicts removed IDs and resolves them again when reintroduced",
          arguments: BucketForm.allCases)
    func evictsRemovedIDs(form: BucketForm) async throws {
        let posts = Bucket([Int].self, local: .inMemory(initialValue: .available([1, 2])), mutations: Replacement<[Int]>())
            .tested(as: form)
        let calls = LookupLog()
        let screen = Composition {
            Input(posts, loadForwarding: .skip).resolving(\.self) { id in
                await calls.record(id)
                return id
            }
        } transform: { $0.related.keys.sorted() }

        await screen.load()
        #expect(screen.value == .available([1, 2]))
        try await posts.replace([2])
        await waitUntil { screen.value == .available([2]) }
        try await posts.replace([1, 2])
        await screen.load()
        #expect(screen.value == .available([1, 2]))
        #expect(await calls.ids.sorted() == [1, 1, 2])
        try await posts.reset()
        await waitUntil { !screen.value.isAvailable }
        #expect(screen.error == nil)
    }

    @Test("Cancelling one waiter leaves shared lookups active", arguments: BucketForm.allCases)
    func cancellation(form: BucketForm) async throws {
        let posts = Bucket([Int].self, local: .inMemory(initialValue: .available([1]))).tested(as: form)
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
        #expect(screen.value == .available("One"))
        #expect(await lookups.calls == [1])
    }

    @Test("An optional relationship retries a failed resolver without reloading the root",
          arguments: BucketForm.allCases, [LoadForwarding.skip, .ifUnavailable])
    func observationOnly(form: BucketForm, forwarding: LoadForwarding) async throws {
        let roots = RootLoads()
        let posts = Bucket([Int].self, remote: .snapshot {
            await roots.record()
            return [1]
        }).tested(as: form)
        let calls = LookupLog()
        let relationship = Input(posts, loadForwarding: forwarding).resolving(\.self) { id in
            if await calls.record(id) == 1 { throw LookupFailure.offline }
            return id
        }
        let screen = Composition { relationship.optional() } transform: { $0?.related[1] ?? 0 }

        await screen.load(using: .remoteWhenAvailable)
        if forwarding == .skip {
            #expect(await roots.count == 0)
            #expect(screen.value == .available(0))
            await posts.load()
        } else {
            #expect(await roots.count == 1)
        }
        await waitUntil { screen.error != nil }
        #expect(screen.value == .available(0))
        let quiet = Composition {
            relationship.optional(ignoringErrors: true)
        } transform: { $0?.related[1] ?? 0 }
        #expect(quiet.value == .available(0))
        #expect(quiet.error == nil)
        await quiet.load(using: .remoteWhenAvailable)
        #expect(await roots.count == 1)
        #expect(quiet.value == .available(1))
        await waitUntil { screen.value == .available(1) }
        #expect(screen.error == nil)
    }

    @Test("Releasing a relationship input cancels its pending work", arguments: BucketForm.allCases)
    func releaseCancelsLookups(form: BucketForm) async {
        let posts = Bucket([Int].self, local: .inMemory(initialValue: .available([1]))).tested(as: form)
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

    @Test("Remote root loads reuse local entries and fetch distinct missing IDs in parallel",
          arguments: BucketForm.allCases)
    func resolvesMissingEntries(form: BucketForm) async throws {
        let lookups = EntryLookups()
        let authors = Bucket(
            IdentifiedArrayOf<Author>.self,
            local: .inMemory(initialValue: .available([Author(id: 1, name: "Local")])),
            mutations: TestEdits<_, Author>(
                edit: .update { _, author in .available([author]) }
            )
        ).tested(as: form)
        let roots = RootLoads()
        let posts = Bucket(
            [Post].self,
            remote: .snapshot {
                await roots.record()
                return [Post(authorID: 1), Post(authorID: 2), Post(authorID: 3), Post(authorID: 2)]
            }
        ).tested(as: form)
        let child = Composition {
            Input(posts).resolving(\.authorID) { id in
                if let author = try? await authors[id].get() { return author }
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
        #expect(!child.value.isAvailable)
        await lookups.finish(2, with: .success("Two"))
        await lookups.finish(3, with: .success("Three"))
        await load.value

        let result = try child.value.get()
        #expect(result.root.map(\.authorID) == [1, 2, 3, 2])
        #expect(result.related[1]?.name == "Local")
        #expect(result.related[2]?.name == "Two")
        #expect(result.related[3]?.name == "Three")
        #expect(try authors.value.get().map(\.id) == [1])
        #expect(screen.value == .available(7))

        try await authors.edit(Author(id: 1, name: "Edited"))
        await child.load()
        #expect((try? child.value.get())?.related[1]?.name == "Local")
        try await authors.reset()
        await child.load()
        #expect((try? child.value.get())?.related[1]?.name == "Local")
        let callsAfterEdit = await lookups.calls
        #expect(callsAfterEdit.sorted() == [2, 3])
    }

    @Test("A complete cached relationship publishes during refresh and stays visible through final lookups",
          arguments: BucketForm.allCases)
    func publishesCachedPairDuringRefresh(form: BucketForm) async throws {
        let lookups = EntryLookups()
        let authors = Bucket(
            IdentifiedArrayOf<Author>.self,
            local: .inMemory(initialValue: .available([Author(id: 1, name: "Local")]))
        ).tested(as: form)
        let (refreshing, didStartRefresh) = AsyncStream<Void>.makeStream()
        let (resume, allowRefreshToFinish) = AsyncStream<Void>.makeStream()
        defer { allowRefreshToFinish.finish() }

        let posts = Bucket(
            [Post].self,
            local: LocalSource.optionalFixture { [Post(authorID: 1)] } write: { _ in },
            remote: .snapshot(staleAfter: .zero) {
                didStartRefresh.finish()
                for await _ in resume {}
                return [Post(authorID: 2)]
            }
        ).tested(as: form)
        let screen = Composition {
            Input(posts).resolving(\.authorID) { id in
                if let author = try? await authors[id].get() { return author }
                return try await lookups.load(id)
            }
        } transform: { $0 }

        let loading = Task { await screen.load() }
        for await _ in refreshing {}
        await withTaskGroup(of: Void.self) { group in
            group.addTask { await waitUntil { screen.value.isAvailable } }
            group.addTask { try? await Task.sleep(for: .seconds(2)) }
            _ = await group.next()
            group.cancelAll()
        }
        #expect((try? screen.value.get())?.root.map(\.authorID) == [1])
        #expect((try? screen.value.get())?.related[1]?.name == "Local")
        #expect(screen.isLoading)

        allowRefreshToFinish.finish()
        await lookups.waitForCalls(1)
        #expect(await lookups.calls == [2])
        #expect((try? screen.value.get())?.root.map(\.authorID) == [1])
        #expect(screen.isLoading)
        await lookups.finish(2, with: .success("Remote"))
        await loading.value

        #expect((try? screen.value.get())?.root.map(\.authorID) == [2])
        #expect((try? screen.value.get())?.related[2]?.name == "Remote")
        #expect(!screen.isLoading)
    }

    @Test("A failed page lookup retains the complete feed and retries without moving the cursor",
          arguments: BucketForm.allCases)
    func retriesCurrentPage(form: BucketForm) async throws {
        let lookups = EntryLookups()
        let pages = RootLoads()
        let authors = Bucket(
            IdentifiedArrayOf<Author>.self,
            local: .inMemory(initialValue: .available([Author(id: 1, name: "Local")])),
            mutations: TestEdits<_, Author>(
                edit: .update { _, author in .available([author]) }
            )
        ).tested(as: form)
        let posts = Bucket(
            [Post].self,
            remote: .initial {
                Page(value: [Post(authorID: 1)], next: 1)
            } next: { (_: Int) in
                await pages.record()
                return Page(value: [Post(authorID: 2), Post(authorID: 3)], next: nil)
            }
        ).tested(as: form)
        let screen = Composition {
            Input(posts).resolving(\.authorID) { id in
                if let author = try? await authors[id].get() { return author }
                return try await lookups.load(id)
            }
        } transform: { $0.root.count }
        await screen.load()
        #expect(screen.value == .available(1))

        try await posts.loadNext()
        #expect(posts.value.map(\.count) == .available(3))
        await lookups.waitForCalls(2)
        await lookups.finish(2, with: .success("Two"))
        await lookups.finish(3, with: .failure(.offline))
        await waitUntil { screen.error != nil }
        #expect(screen.value == .available(1))
        #expect((screen.error as? CompositionError)?.errors.first as? LookupFailure == .offline)
        #expect(authors.error == nil)
        #expect(!posts.pagination.hasNextPage)

        try await authors.edit(Author(id: 1, name: "Edited"))
        let retry = Task { await screen.load() }
        await lookups.waitForCalls(3)
        #expect(screen.error != nil)
        #expect(screen.isLoading)
        let calls = await lookups.calls
        #expect(calls.sorted() == [2, 3, 3])
        await lookups.finish(3, with: .success("Three"))
        await retry.value
        #expect(screen.value == .available(3))
        let pageCalls = await pages.count
        #expect(pageCalls == 1)
        #expect(screen.error == nil)
    }

    @Test("A composition load waits for the current page and keeps lookups for IDs already in flight",
          arguments: BucketForm.allCases)
    func pageArrivesDuringLoad(form: BucketForm) async throws {
        let lookups = EntryLookups()
        let posts = Bucket(
            [Post].self,
            remote: .initial {
                Page(value: [Post(authorID: 2)], next: 1)
            } next: { (_: Int) in Page(value: [Post(authorID: 3)], next: nil) }
        ).tested(as: form)
        let screen = Composition {
            Input(posts).resolving(\.authorID) { try await lookups.load($0) }
        } transform: { $0.root.count }
        let loading = Task { await screen.load() }

        await lookups.waitForCalls(1)
        try await posts.loadNext()
        await lookups.waitForCalls(2)
        await lookups.finish(2, with: .success("Two"))
        #expect(screen.isLoading)
        #expect(!screen.value.isAvailable)
        await lookups.finish(3, with: .success("Three"))
        await loading.value

        #expect(screen.value == .available(2))
        #expect(await lookups.calls == [2, 3])
        #expect(!screen.isLoading)
    }

    @Test("Resetting the root fences late relationship results", arguments: BucketForm.allCases)
    func resetDuringLookup(form: BucketForm) async throws {
        let lookups = EntryLookups()
        let posts = Bucket([Post].self, local: LocalSource.testStore { [Post(authorID: 2)] }).tested(as: form)
        let screen = Composition {
            Input(posts).resolving(\.authorID) { try await lookups.load($0) }
        } transform: { $0 }
        let loading = Task { await screen.load() }
        await lookups.waitForCalls(1)
        try await posts.reset()
        await lookups.finish(2, with: .success("Obsolete"))
        await loading.value
        if case .unavailable = screen.value, screen.error == nil {} else { Issue.record("Expected reset after the obsolete lookup returned") }
        #expect(screen.error == nil)
        #expect(!screen.isLoading)
    }

}

private nonisolated struct Post: Sendable { let authorID: Int }
private nonisolated struct Author: Identifiable, Sendable { let id: Int; let name: String }
private enum LookupFailure: Error { case offline }

@MainActor @Observable
private final class DelayedRoot {
    let value: Availability<[Int]> = .available([1])
    let error: (any Error)? = nil
    let gate: OperationGate<Void>

    init(gate: OperationGate<Void>) { self.gate = gate }

    func load(_ policy: CompositionLoadPolicy) async {
        if policy == .local { await gate.wait() }
    }
}

private actor LookupLog {
    private(set) var ids: [Int] = []

    @discardableResult
    func record(_ id: Int) -> Int {
        ids.append(id)
        return ids.count
    }
}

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


private func waitUntil(_ predicate: @escaping @MainActor () -> Bool) async {
    while !Task.isCancelled {
        let (changes, signal) = AsyncStream<Void>.makeStream()
        if withObservationTracking(predicate, onChange: { signal.yield(()) }) { return }
        for await _ in changes { break }
    }
}
