import Observation
import Testing
@testable import Continuum

@Suite("Local source", .timeLimit(.minutes(1)))
struct LocalSourceTests {
    @Test("An authoritative store distinguishes reset, removal and a stored nil", arguments: BucketForm.allCases)
    func resetRetainingData(form: BucketForm) async throws {
        let store = Store<Availability<Int?>>(.available(1))
        let bucket = Bucket(
            Int?.self,
            local: .read { await store.value ?? .unavailable } write: { request in
                switch request {
                case .reset: return .unavailable
                case .replace(let value):
                    await store.write(value)
                    return value
                }
            },
            mutations: ValueEdits()
        ).tested(as: form)
        await bucket.load()
        try await bucket.write(.available(nil))
        #expect(await store.value == .available(nil))
        try await bucket.reset()
        #expect(!bucket.isLoaded)
        await bucket.load()
        #expect(bucket.value == .available(nil))
        try await bucket.write(.unavailable)
        #expect(await store.value == .unavailable)
        await bucket.load()
        #expect(!bucket.isLoaded)
    }

    @Test("Reset restores unconfirmed writes before asking a store to retain data", arguments: BucketForm.allCases)
    func retainCommittedValue(form: BucketForm) async throws {
        let store = Store(1)
        let endpoint = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: .read { await Availability(fixture: store.value) } write: { request in
                switch request {
                case .reset:
                    #expect(await store.value == 1)
                    return .unavailable
                case .replace(let value):
                    await store.write(try value.get())
                    return value
                }
            },
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { _, value in .available(value) } remote: { _ in
                    await endpoint.wait()
                    return .acknowledged
                }
            )
        ).tested(as: form)
        await bucket.load()
        let edit = Task { try await bucket.edit(2) }
        await endpoint.started()
        #expect(await store.value == 2)
        try await bucket.reset()
        await endpoint.finish(())
        _ = try await edit.value
        await bucket.load()
        #expect(bucket.value == .available(1))
    }


    @Test("A forced load publishes the store result without a separate read", arguments: BucketForm.allCases)
    func committedLoadedSnapshot(form: BucketForm) async {
        let local = LocalSource<Int?>.read {
            Issue.record("A forced load should use the write result")
            return .unavailable
        } write: { request in
            let snapshot = request.cacheValue
            #expect(snapshot == .available(42))
            return .available(nil)
        }
        let bucket = Bucket(Int?.self, local: local, remote: .snapshot { 42 }).tested(as: form)
        await bucket.load(using: .remote)
        #expect(bucket.value == .available(nil))
        #expect(bucket.isLoaded)
    }

    @Test("Pages build on the stored snapshot and retain the remote cursor", arguments: BucketForm.allCases)
    func committedPages(form: BucketForm) async throws {
        let store = Store<[Int]>(nil)
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            local: .read {
                await Availability(fixture: store.value.map(indexedInts))
            } write: { write in
                let proposed: [Int]
                switch write {
                case .initialPage(let page):
                    #expect(page.elements == [3, -1, 1])
                    proposed = page.elements
                case .nextPage(let page):
                    #expect(page.elements == [2, -2])
                    proposed = (await store.value ?? []) + page.elements
                case .replace, .reset:
                    Issue.record("Expected a remote page")
                    return .unavailable
                }
                let stored = proposed.filter { $0 > 0 }.sorted()
                await store.write(stored)
                return .available(indexedInts(stored))
            },
            remote: .initial {
                Page(value: indexedInts([3, -1, 1]), next: 7)
            } next: { cursor in
                #expect(cursor == 7)
                return Page(value: indexedInts([2, -2]), next: Optional<Int>.none)
            }
        ).tested(as: form)
        await bucket.load()
        #expect(try bucket.value.get().elements == [1, 3])
        #expect(bucket.pagination.hasNextPage)
        try await bucket.loadNext()
        #expect(try bucket.value.get().elements == [1, 2, 3])
        #expect(!bucket.pagination.hasNextPage)
        #expect(await store.value == (try? bucket.value.get().elements))
    }

    @Test("Paging repairs a failed confirmation before merging into the stored snapshot",
          arguments: BucketForm.allCases)
    func pageAfterFailedConfirmation(form: BucketForm) async throws {
        let store = Store<[Int]>(nil)
        let rejectReplacement = Store(false)
        let rejectPage = Store(false)
        let bucket = Bucket(
            [Int].self,
            local: .read { await Availability(fixture: store.value) } write: { change in
                let stored: [Int]
                switch change {
                case .initialPage(let page):
                    stored = page
                case .replace(.available(let value)):
                    guard await rejectReplacement.value == false else { throw Failure.rejected }
                    stored = value.sorted()
                case .nextPage(let page):
                    guard await rejectPage.value == false else { throw Failure.rejected }
                    stored = (await store.value ?? []) + page
                case .reset, .replace(.unavailable):
                    await store.write(nil)
                    return .unavailable
                }
                await store.write(stored)
                return .available(stored)
            },
            remote: .initial { Page(value: [1], next: 3) } next: { Page(value: [$0], next: nil) },
            mutations: RemoteEdits<_, [Int], [Int]>(
                edit: .update { current, _ in .available(current) } remote: { items in
                    await rejectReplacement.write(true)
                    return .updated(.available(items), returning: items)
                }
            )
        ).tested(as: form)
        await bucket.load()
        let output = try await bucket.edit([2, 1])
        #expect(output == [2, 1])
        #expect(bucket.error == nil)

        await #expect(throws: Failure.rejected) { try await bucket.loadNext() }
        #expect(bucket.value == .available([2, 1]))
        #expect(await store.value == [1])
        #expect(bucket.pagination.hasNextPage)

        await rejectReplacement.write(false)
        await rejectPage.write(true)
        await #expect(throws: Failure.rejected) { try await bucket.loadNext() }
        #expect(bucket.value == .available([1, 2]))
        #expect(await store.value == [1, 2])
        #expect(bucket.pagination.hasNextPage)

        await rejectReplacement.write(true)
        await rejectPage.write(false)
        try await bucket.loadNext()
        #expect(bucket.value == .available([1, 2, 3]))
        #expect(await store.value == [1, 2, 3])
        #expect(!bucket.pagination.hasNextPage)
        #expect(bucket.error == nil)

        // Repairing the cache while paging doesn't validate the first page.
        await bucket.load()
        #expect(bucket.value == .available([1]))
        #expect(bucket.pagination.hasNextPage)
    }

    @Test("Paginated storage distinguishes refreshes, pages, edits and resets", arguments: BucketForm.allCases)
    func paginatedWrites(form: BucketForm) async throws {
        let store = Store<Int>(nil)
        let (writes, log) = AsyncStream<String>.makeStream()
        let bucket = Bucket(
            Int.self,
            local: .read {
                Availability(fixture: await store.value)
            } write: { write in
                let stored: Int?
                switch write {
                case .initialPage(let value):
                    log.yield("initial")
                    stored = value
                case .nextPage(let value):
                    log.yield("next")
                    stored = value
                case .replace(.available(let value)):
                    log.yield("replace")
                    stored = value
                case .replace(.unavailable):
                    Issue.record("Reset must have its own request")
                    stored = nil
                case .reset:
                    log.yield("reset")
                    stored = nil
                }
                await store.write(stored)
                return Availability(fixture: stored)
            },
            remote: .initial { Page(value: 1, next: 2) } next: { Page(value: $0, next: nil) },
            mutations: Replacement<Int>()
        ).tested(as: form)
        await bucket.load(using: .remote)
        try await bucket.loadNext()
        #expect(bucket.value == .available(2))
        try await bucket.replace(3)
        #expect(bucket.value == .available(3))
        await bucket.load(using: .remote)
        #expect(bucket.value == .available(1))
        #expect(bucket.pagination.hasNextPage)
        try await bucket.reset()
        #expect(!bucket.pagination.hasNextPage)
        #expect(await store.value == nil)
        log.finish()
        var received: [String] = []
        for await entry in writes { received.append(entry) }
        #expect(received == ["initial", "next", "replace", "initial", "reset"])
    }

    @Test("A single-page result commits as an initial page and exhausts navigation",
          arguments: BucketForm.allCases)
    func singlePage(form: BucketForm) async throws {
        let store = Store<Int>(nil)
        let bucket = Bucket(
            Int.self,
            local: .read { await Availability(fixture: store.value) } write: { change in
                guard case .initialPage(let value) = change else {
                    Issue.record("Expected an initial page even without a next cursor")
                    return .unavailable
                }
                await store.write(value)
                return .available(value)
            },
            remote: .initial { Page(value: 1, next: Optional<Int>.none) } next: { cursor in
                Issue.record("Unexpected fetch after reaching the end")
                return Page(value: cursor, next: nil)
            }
        ).tested(as: form)
        await bucket.load()
        #expect(!bucket.pagination.hasNextPage)
        try await bucket.loadNext()
        #expect(bucket.value == .available(1))
        #expect(await store.value == 1)
    }

    @Test("Nested pagination supports a seed, freshness and invalidation together", arguments: BucketForm.allCases)
    func seededNestedPages(form: BucketForm) async throws {
        nonisolated struct Feed: Equatable, Sendable {
            var posts: [Int]
        }
        let (events, signal) = AsyncStream<Void>.makeStream()
        defer { signal.finish() }
        let seed = Feed(posts: [0])
        let feed = Bucket(
            Feed.self,
            local: .inMemory(initialValue: .available(seed), appending: \.posts, invalidationSignal: { events }),
            remote: .initial(staleAfter: .seconds(60)) {
                Page(value: Feed(posts: [1]), next: 2)
            } next: { cursor in
                Page(value: Feed(posts: [cursor]), next: nil)
            }
        ).tested(as: form)
        #expect(feed.value == .available(seed))
        #expect(!feed.pagination.hasNextPage)
        await feed.load()
        #expect(feed.value == .available(Feed(posts: [1])))
        try await feed.loadNext()
        await feed.load()
        var updates = feed.makeAsyncIterator()
        #expect(await updates.next()?.value == .available(Feed(posts: [1, 2])))
        signal.yield(())
        #expect(await updates.next()?.value == .unavailable)
        #expect(!feed.pagination.hasNextPage)
    }

    @Test("A signal clears a committing page immediately and holds new loads through storage reset",
          arguments: BucketForm.allCases, [LoadPolicy.automatic, .local, .remote])
    func signalDuringPageCommit(form: BucketForm, policy: LoadPolicy) async throws {
        let (events, signal) = AsyncStream<Void>.makeStream()
        defer { signal.finish() }
        let pageWrite = OperationGate<Void>()
        let resetWrite = OperationGate<Void>()
        let store = Store<[Int]>(nil)
        let bucket = Bucket(
            [Int].self,
            local: .read(invalidationSignal: { events }) {
                #expect(await resetWrite.isFinished)
                return Availability(fixture: await store.value)
            } write: { request in
                switch request {
                case .initialPage(let rows):
                    await store.write(rows)
                    return .available(rows)
                case .nextPage(let rows):
                    await pageWrite.wait()
                    try Task.checkCancellation()
                    let merged = (await store.value ?? []) + rows
                    await store.write(merged)
                    return .available(merged)
                case .reset:
                    #expect(await store.value == [1, 2])
                    await resetWrite.wait()
                    await store.write([3])
                    return .unavailable
                case .replace:
                    Issue.record("Unexpected replacement")
                    return .unavailable
                }
            },
            remote: .initial {
                if await store.value == nil { return Page(value: [1], next: 2) }
                #expect(await resetWrite.isFinished)
                return Page(value: [4], next: nil)
            } next: { Page(value: [$0], next: $0 + 1) }
        ).tested(as: form)
        await bucket.load(using: .remote)
        var updates = bucket.makeAsyncIterator()
        #expect(await updates.next()?.value == .available([1]))
        let page = Task { try await bucket.loadNext() }
        await pageWrite.started()
        let (queued, requested) = AsyncStream<Void>.makeStream()
        let earlier = Task {
            requested.finish()
            await bucket.load(using: .local)
        }
        for await _ in queued {}
        signal.yield(())
        #expect(await updates.next()?.value == .unavailable)
        #expect(bucket.value == .unavailable)
        #expect(!bucket.pagination.hasNextPage)
        #expect(!bucket.pagination.isLoadingNextPage)
        await #expect(throws: CancellationError.self) { try await page.value }
        await earlier.value

        let (loading, started) = AsyncStream<Void>.makeStream()
        let later = Task {
            started.finish()
            await bucket.load(using: policy)
        }
        for await _ in loading {}
        await pageWrite.finish(())
        await resetWrite.started()
        #expect(bucket.value == .unavailable)
        #expect(!bucket.isLoading)
        await resetWrite.finish(())
        await later.value
        let expected = [policy == .remote ? 4 : 3]
        #expect(bucket.value == .available(expected))
        #expect(await updates.next()?.value == .available(expected))
    }

    @Test("A signal cancels a read even when a reserved write is waiting for it",
          arguments: BucketForm.allCases)
    func signalDuringReadBeforeCommit(form: BucketForm) async {
        let (events, signal) = AsyncStream<Void>.makeStream()
        let (blocked, release) = AsyncStream<Void>.makeStream()
        defer {
            signal.finish()
            release.finish()
        }
        let (reading, started) = AsyncStream<Void>.makeStream()
        let reset = OperationGate<Void>()
        let base = Bucket(
            Int.self,
            local: .read(invalidationSignal: { events }) {
                started.finish()
                for await _ in blocked {}
                #expect(Task.isCancelled)
                return .available(1)
            } write: { request in
                try Task.checkCancellation()
                if case .reset = request { await reset.wait() }
                return request.cacheValue
            },
            remote: .snapshot { 2 }
        )
        let bucket = base.tested(as: form)
        let local = Task { await bucket.load(using: .local) }
        for await _ in reading {}
        let remote = Task { await bucket.load(using: .remote) }
        while !base.isCommitting { await Task.yield() }
        signal.yield(())
        await reset.started()
        await local.value
        await remote.value
        #expect(!bucket.isLoading)
        #expect(bucket.value == .unavailable)
        #expect(bucket.error == nil)
        await reset.finish(())
    }

    @Test("Custom storage receives another reset event after a failed reset", arguments: BucketForm.allCases)
    func invalidateCustomStore(form: BucketForm) async {
        let (events, signal) = AsyncStream<Void>.makeStream()
        defer { signal.finish() }
        let firstReset = OperationGate<Void>()
        let secondReset = OperationGate<Void>()
        let reload = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: .read(invalidationSignal: { events }) {
                if await firstReset.isFinished { await reload.wait() }
                return .available(7)
            } write: { request in
                guard case .reset = request else {
                    Issue.record("Invalidation must send a reset request")
                    return .unavailable
                }
                if await !firstReset.isFinished {
                    await firstReset.wait()
                    throw Failure.rejected
                }
                await secondReset.wait()
                return .unavailable
            }
        ).tested(as: form)
        await bucket.load()
        var updates = bucket.makeAsyncIterator()
        #expect(await updates.next()?.value == .available(7))

        signal.yield(())
        await firstReset.started()
        #expect(await updates.next()?.value == .unavailable)
        let queued = Task { await bucket.load(using: .local) }
        await firstReset.finish(())
        await reload.started()
        #expect(bucket.value == .unavailable)
        #expect(bucket.error == nil)
        await reload.finish(())
        await queued.value
        #expect(await updates.next()?.value == .available(7))

        signal.yield(())
        await secondReset.started()
        #expect(await updates.next()?.value == .unavailable)
        await secondReset.finish(())
    }

    @Test("Invalidating a custom page store clears its rows and the remote cursor", arguments: BucketForm.allCases)
    func invalidateCustomPageStore(form: BucketForm) async throws {
        let (events, signal) = AsyncStream<Void>.makeStream()
        defer { signal.finish() }
        let store = Store<[Int]>(nil)
        let bucket = Bucket(
            [Int].self,
            local: .read(invalidationSignal: { events }) {
                Availability(fixture: await store.value)
            } write: { request in
                let rows: [Int]?
                switch request {
                case .initialPage(let page): rows = page
                case .nextPage(let page): rows = (await store.value ?? []) + page
                case .reset: rows = nil
                case .replace:
                    Issue.record("Unexpected replacement")
                    return .unavailable
                }
                await store.write(rows)
                return Availability(fixture: rows)
            },
            remote: .initial { Page(value: [1], next: 2) } next: { Page(value: [$0], next: $0 + 1) }
        ).tested(as: form)
        await bucket.load()
        try await bucket.loadNext()
        var updates = bucket.makeAsyncIterator()
        #expect(await updates.next()?.value == .available([1, 2]))
        #expect(bucket.pagination.hasNextPage)

        signal.yield(())
        #expect(await updates.next()?.value == .unavailable)
        #expect(!bucket.pagination.hasNextPage)
        await bucket.load(using: .local)
        #expect(await store.value == nil)
        #expect(!bucket.isLoaded)
        await bucket.load()
        #expect(bucket.value == .available([1]))
        #expect(bucket.pagination.hasNextPage)
    }

    @Test("An in-memory signal clears the paginated snapshot and its cursor", arguments: BucketForm.allCases)
    func invalidatePagination(form: BucketForm) async throws {
        let (events, signal) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            local: .inMemory(invalidationSignal: { events }),
            remote: .initial { Page(value: [1], next: 2) } next: { Page(value: [$0], next: nil) }
        ).tested(as: form)
        await bucket.load()
        var updates = bucket.makeAsyncIterator()
        #expect(await updates.next()?.value == .available([1]))
        #expect(bucket.pagination.hasNextPage)
        signal.yield(())
        #expect(await updates.next()?.value == .unavailable)
        #expect(!bucket.pagination.hasNextPage)
        await #expect(throws: ContinuumError.self) { try await bucket.loadNext() }
        await bucket.load()
        #expect(bucket.value == .available([1]))
        #expect(bucket.pagination.hasNextPage)
        signal.finish()
    }

    @Test("Optimistic, acknowledged and confirmed edits use the stored value", arguments: BucketForm.allCases)
    func committedMutation(form: BucketForm) async throws {
        let store = Store(1)
        let bucket = Bucket(
            Int.self,
            local: .read {
                await Availability(fixture: store.value)
            } write: { request in
                let proposed = request.cacheValue
                let stored = proposed.map { min($0, 10) }
                await store.write(try stored.get())
                return stored
            },
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { current, delta in .available(current + delta) } remote: { delta in
                    if delta > 0 {
                        #expect(await store.value == 10)
                        return .acknowledged
                    }
                    #expect(await store.value == 9)
                    return .updated(.available(15))
                }
            )
        ).tested(as: form)
        await bucket.load()
        try await bucket.edit(11)
        #expect(bucket.value == .available(10))
        try await bucket.edit(-1)
        #expect(bucket.value == .available(10))
        #expect(await store.value == 10)
    }

    @Test("An equal write result still supplies the stored instance", arguments: BucketForm.allCases)
    func committedInstance(form: BucketForm) async throws {
        nonisolated final class Record: Sendable, Equatable {
            let id: Int
            init(_ id: Int) { self.id = id }
            static func == (lhs: Record, rhs: Record) -> Bool { lhs.id == rhs.id }
        }

        let optimistic = Record(2)
        let stored = Record(2)
        let write = OperationGate<Void>()
        let bucket = Bucket(
            Record.self,
            local: .read { .available(Record(1)) } write: { _ in
                await write.wait()
                return .available(stored)
            },
            mutations: Replacement<Record>()
        ).tested(as: form)
        await bucket.load()
        let edit = Task { try await bucket.replace(optimistic) }
        await write.started()
        let current = withObservationTracking { bucket.value } onChange: {
            Issue.record("An equal stored value should not publish twice")
        }
        await write.finish(())
        try await edit.value
        #expect(try current.get() === optimistic)
        #expect(try bucket.value.get() === stored)
    }

    @Test("An indexed confirmation applies to the committed optimistic collection", arguments: BucketForm.allCases)
    func committedIndexedEdit(form: BucketForm) async throws {
        let store = Store(IdentifiedArrayOf<Entry>(uniqueElements: [Entry(id: 1, name: "original"), Entry(id: 2, name: "other")]))
        let bucket = Bucket(
            IdentifiedArrayOf<Entry>.self,
            local: .read {
                await Availability(fixture: store.value)
            } write: { request in
                let proposed = request.cacheValue
                let entries = try proposed.get()
                let result = entries.first?.name == "pending" ? IdentifiedArrayOf<Entry>(uniqueElements: entries.prefix(1)) : entries
                await store.write(result)
                return .available(result)
            },
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Entry, Void>(
                edit: .update(id: \.id) { _, entry in
                    entry
                } remote: { _ in
                    #expect(await store.value?.map(\.id) == [1])
                    return .updated(Entry(id: 1, name: "confirmed"))
                }
            )
        ).tested(as: form)
        await bucket.load()
        try await bucket.edit(Entry(id: 1, name: "pending"))
        #expect(try bucket.value.get().map(\.name) == ["confirmed"])
        #expect(await store.value?.map(\.name) == ["confirmed"])
    }

    @Test("An inconsistent write keeps the prior snapshot for loads and clears it for resets",
          arguments: BucketForm.allCases, [false, true])
    func inconsistentWrite(form: BucketForm, clear: Bool) async throws {
        let bucket = Bucket(
            Int.self,
            local: .read { .available(1) } write: { request in
                let proposed = request.cacheValue
                if proposed == .unavailable { return .available(1) }
                return proposed == .available(2) ? .unavailable : proposed
            },
            remote: .snapshot { 2 }
        ).tested(as: form)
        await bucket.load()
        if clear {
            let resetter: any Resetting = bucket
            await #expect(throws: ContinuumError.self) { try await resetter.reset() }
        } else {
            await bucket.load(using: .remote)
            #expect(bucket.error is ContinuumError)
        }
        #expect(bucket.value == (clear ? .unavailable : .available(1)))
    }

    @Test("An omitted local source stores writes and clears on reset", arguments: BucketForm.allCases)
    func defaultInMemory(form: BucketForm) async throws {
        let bucket = Bucket(Int.self, remote: .snapshot { 3 }, mutations: ValueEdits()).tested(as: form)
        await bucket.load(using: .local)
        #expect(bucket.value == .unavailable)
        #expect(bucket.error == nil)
        await bucket.load()
        #expect(bucket.value == .available(3))
        try await bucket.write(.available(4))
        await bucket.load(using: .local)
        #expect(bucket.value == .available(4))
        try await bucket.reset()
        await bucket.load(using: .local)
        #expect(bucket.value == .unavailable)
        #expect(bucket.error == nil)
        await bucket.load()
        #expect(bucket.value == .available(3))
    }

    @Test("In-memory local reads see the published snapshot during and after refresh",
          arguments: BucketForm.allCases)
    func inMemoryPublication(form: BucketForm) async throws {
        let (started, request) = AsyncStream<Void>.makeStream()
        let (response, deliver) = AsyncStream<Int>.makeStream()
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot {
                request.finish()
                for await value in response { return value }
                throw Failure.rejected
            }
        ).tested(as: form)
        let refresh = Task { await bucket.load(using: .remote) }
        for await _ in started {}
        await bucket.load(using: .local)
        #expect(bucket.value == .available(1))

        deliver.yield(3)
        deliver.finish()
        await refresh.value
        #expect(bucket.value == .available(3))
        await bucket.load(using: .local)
        #expect(bucket.value == .available(3))
    }

    @Test("A load leaves a missing snapshot unavailable", arguments: BucketForm.allCases)
    func noSnapshot(form: BucketForm) async {
        let bucket = Bucket(Int.self).tested(as: form)
        await bucket.load()
        #expect(bucket.value == .unavailable)
        #expect(!bucket.isLoaded)
        #expect(bucket.error == nil)
        if case .unavailable = bucket.value, bucket.error == nil {} else { Issue.record("Expected an unloaded bucket") }
    }

    @Test("An optional nil value is a present snapshot", arguments: BucketForm.allCases)
    func presentOptionalSnapshot(form: BucketForm) async {
        let bucket = Bucket(Int?.self, remote: .snapshot { nil as Int? }).tested(as: form)
        await bucket.load()
        guard case .available(nil) = bucket.value else {
            Issue.record("Expected an available nil payload")
            return
        }
        let fetched = bucket.value
        await bucket.load(using: .local)
        let stored = bucket.value
        #expect(fetched == .available(nil))
        #expect(stored == .available(nil))
        #expect(bucket.isLoaded)
        #expect(bucket.error == nil)
    }

    @Test("A custom source persists available nil and reset clears it", arguments: BucketForm.allCases)
    func storedOptionalSnapshot(form: BucketForm) async throws {
        let bucket = Bucket(
            Int?.self,
            local: LocalSource.availabilityFixture { .available(1) },
            mutations: TestEdits<_, Int?>(
                edit: .update { value, replacement in
                    if replacement != nil { #expect(value == nil) }
                    return .available(replacement)
                }
            )
        ).tested(as: form)
        await bucket.load()
        #expect(bucket.value == .available(1))
        try await bucket.edit(nil)
        #expect(bucket.value == .available(nil))

        await bucket.load()
        #expect(bucket.value == .available(nil))
        #expect(bucket.isLoaded)
        try await bucket.edit(2)
        #expect(bucket.value == .available(2))

        try await bucket.reset()
        await bucket.load()
        #expect(bucket.value == .unavailable)
        #expect(!bucket.isLoaded)
    }

    @Test("Indexed reads distinguish a nil payload from a missing index", arguments: BucketForm.allCases)
    func optionalIndexedValue(form: BucketForm) async throws {
        let bucket = Bucket(local: .inMemory(initialValue: .available(IdentifiedArray(uniqueElements: [nil, 2], id: \Int?.fixtureID))))
            .tested(as: form)
        #expect(bucket[-1] == .available(nil))
        #expect(bucket[3] == .unavailable)
        #expect(try bucket[-1].get() == nil)
    }

    @Test("A normalized in-memory seed is published immediately and discarded on reset",
          arguments: BucketForm.allCases)
    func inMemorySeed(form: BucketForm) async throws {
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            local: .inMemory(initialValue: .available(indexedInts([1, 2, 1])))
        ).tested(as: form)

        #expect(bucket.isLoaded)
        #expect(try bucket.value.get().elements == [1, 2])
        await bucket.load()
        #expect(bucket.value == .available(indexedInts([1, 2])))
        try await bucket.reset()
        #expect(!bucket.isLoaded)
        await bucket.load()
        #expect(bucket.value == .unavailable)
    }

    @Test("Reusing an in-memory definition gives each partition its own store", arguments: BucketForm.allCases)
    func partitionStorage(form: BucketForm) async throws {
        let source = LocalSource<Int>.inMemory(initialValue: .available(1))
        let buckets = Partitioned { (_: String) in
            Bucket(
                Int.self,
                local: source,
                mutations: ValueEdits()
            ).tested(as: form)
        }
        #expect(buckets["first"].value == .available(1))
        try await buckets["first"].write(.available(9))
        await buckets["first"].load()
        #expect(buckets["first"].value == .available(9))
        #expect(buckets["second"].value == .available(1))
    }

    @Test("An in-memory signal clears the snapshot and fences an active remote fetch",
          arguments: BucketForm.allCases)
    func invalidateInMemory(form: BucketForm) async {
        let (events, signal) = AsyncStream<Void>.makeStream()
        let (started, request) = AsyncStream<Void>.makeStream()
        let (response, deliver) = AsyncStream<Int>.makeStream()
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1), invalidationSignal: { events }),
            remote: .snapshot {
                request.yield(())
                request.finish()
                for await value in response { return value }
                return 2
            }
        ).tested(as: form)
        var updates = bucket.makeAsyncIterator()
        #expect(bucket.value == .available(1))
        if case .available(1)? = (await updates.next())?.value {} else {
            Issue.record("Expected the initial seed from observation")
        }
        let refresh = Task { await bucket.load(using: .remote) }
        for await _ in started {}
        signal.yield(())
        if let update = await updates.next(), case .unavailable = update.value, update.error == nil {} else { Issue.record("Expected an observable reset") }
        deliver.yield(2)
        deliver.finish()
        await refresh.value
        await bucket.load(using: .local)
        #expect(bucket.value == .unavailable)
        #expect(bucket.error == nil)
        signal.finish()
    }

    @Test("A typed update waits for a published snapshot", arguments: BucketForm.allCases)
    func typedUpdateRequiresLoadedSnapshot(form: BucketForm) async throws {
        let store = Store(7)
        var edits = 0
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await store.value } write: { await store.write($0) },
            mutations: TestEdits<_, Int>(
                edit: .update { current, delta in
                    edits += 1
                    return .available(current + delta)
                }
            )
        ).tested(as: form)

        try await bucket.edit(2)
        #expect(edits == 0)
        #expect(!bucket.isLoaded)
        #expect(await store.value == 7)

        await bucket.load()
        #expect(bucket.value == .available(7))
        try await bucket.edit(2)
        #expect(edits == 1)
        #expect(bucket.value == .available(9))
        #expect(await store.value == 9)

        try await bucket.reset()
        try await bucket.edit(2)
        #expect(edits == 1)
        #expect(!bucket.isLoaded)
        #expect(await store.value == nil)
    }

    @Test("A fresh publication skips the getter and leaves the composition unchanged",
          arguments: BucketForm.allCases)
    func freshPublicationSkipsStorage(form: BucketForm) async {
        let store = Store<[Int]>([])
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            local: LocalSource.optionalFixture {
                await store.recordRead()
                return await store.value.map(indexedInts)
            } write: { await store.write($0?.elements) },
            remote: .snapshot { indexedInts([9]) }
        ).tested(as: form)
        var transforms = 0
        let composition = Composition { Input(bucket) } transform: { values in
            transforms += 1
            return values
        }

        await composition.load()
        await store.write([2])
        await bucket.load()
        await composition.load()
        #expect(composition.value == .available(indexedInts([])))
        #expect(await store.reads == 1)
        #expect(transforms == 1)

        await composition.load(using: .local)
        #expect(composition.value == .available(indexedInts([2])))
        #expect(await store.reads == 2)
        #expect(transforms == 2)
    }

    @Test("A failed explicit read leaves fresh data and its error intact until another read succeeds",
          arguments: BucketForm.allCases)
    func explicitReadRecovery(form: BucketForm) async throws {
        let store = Store(1)
        let bucket = Bucket(Int.self, local: LocalSource.testStore {
            guard let value = await store.value else { throw Failure.rejected }
            return value
        }).tested(as: form)
        await bucket.load()
        await store.write(nil)
        await bucket.load(using: .local)
        await store.write(2)
        await bucket.load()
        #expect(bucket.value == .available(1))
        #expect(bucket.error as? Failure == .rejected)
        await bucket.load(using: .local)
        #expect(bucket.value == .available(2))
        #expect(bucket.error == nil)
    }

    @Test("Local-only buckets reuse fresh snapshots until an explicit local read",
          arguments: BucketForm.allCases, [false, true])
    func localOnlyLoad(form: BucketForm, inMemory: Bool) async {
        let store = Store(1)
        let local: LocalSource<Int> = if inMemory {
            .inMemory(initialValue: .available(1))
        } else {
            LocalSource.optionalFixture { await store.value } write: { await store.write($0) }
        }
        let bucket = Bucket(Int.self, local: local).tested(as: form)

        await bucket.load()
        #expect(bucket.value == .available(1))
        await store.write(2)
        await bucket.load()
        #expect(bucket.value == .available(1))
        await bucket.load(using: .automatic)
        #expect(bucket.value == .available(1))
        await bucket.load(using: .local)
        #expect(bucket.value == .available((inMemory ? 1 : 2)))
        #expect(bucket.error == nil)
    }

    @Test("A local hit preserves a remote load error until a remote refresh succeeds",
          arguments: BucketForm.allCases, combinations([LoadPolicy.automatic, .local], [false, true]))
    func localHitPreservesRemoteError(form: BucketForm, pair: (LoadPolicy, Bool)) async throws {
        let (policy, alreadyLoaded) = pair
        let local = Store(1)
        let remote = Store<Int>(nil)
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await local.value } write: { await local.write($0) },
            remote: .snapshot {
                guard let value = await remote.value else { throw Failure.rejected }
                return value
            }
        ).tested(as: form)

        if alreadyLoaded { await bucket.load() }
        await bucket.load(using: .remote)
        await local.write(2)
        await bucket.load(using: policy)
        let expected = alreadyLoaded && policy == .automatic ? 1 : 2
        #expect(bucket.value == .available(expected))
        #expect(bucket.error as? Failure == .rejected)

        await remote.write(3)
        await bucket.load(using: .remote)
        #expect(bucket.value == .available(3))
        #expect(bucket.error == nil)
    }

    @Test("A successful local read clears a previous local read error",
          arguments: BucketForm.allCases, combinations([LoadPolicy.automatic, .local], [LoadPolicy.automatic, .local]))
    func localReadClearsLocalError(form: BucketForm, pair: (LoadPolicy, LoadPolicy)) async throws {
        let (failedPolicy, recoveryPolicy) = pair
        let store = Store(1)
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture {
                guard let value = await store.value else { throw Failure.rejected }
                return value
            } write: { await store.write($0) },
            remote: .snapshot {
                Issue.record("Expected the snapshot load to stay local")
                throw Failure.rejected
            }
        ).tested(as: form)

        await store.write(nil)
        await bucket.load(using: failedPolicy)
        #expect(bucket.value == .unavailable)
        #expect(bucket.error as? Failure == .rejected)

        await store.write(2)
        await bucket.load(using: recoveryPolicy)
        #expect(bucket.value == .available(2))
        #expect(bucket.error == nil)
    }

    @Test("Local loading reads custom storage and skips remote validation", arguments: BucketForm.allCases)
    func readsCustomSource(form: BucketForm) async {
        let store = Store(1)
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await store.value } write: { await store.write($0) },
            remote: .snapshot(staleAfter: .zero) { 9 }
        ).tested(as: form)
        await bucket.load(using: .local)
        #expect(bucket.value == .available(1))
        await store.write(2)
        #expect(bucket.value == .available(1))
        await bucket.load(using: .local)
        #expect(bucket.value == .available(2))
        await store.write(nil)
        await bucket.load(using: .local)
        #expect(bucket.value == .unavailable)
        #expect(!bucket.isLoaded)
        #expect(bucket.error == nil)
        await bucket.load()
        #expect(bucket.value == .available(9))
        #expect(await store.value == 9)
    }

    @Test("Automatic callers share an explicit local read and fetch only on a miss",
          arguments: BucketForm.allCases, [false, true])
    func automaticJoinsLocalRead(form: BucketForm, hit: Bool) async {
        let (reads, didRead) = AsyncStream<Void>.makeStream()
        let (gate, release) = AsyncStream<Void>.makeStream()
        let (loading, didRequestLoad) = AsyncStream<Void>.makeStream()
        let store = Store<Int>(nil)
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture {
                await store.recordRead()
                didRead.finish()
                for await _ in gate {}
                return hit ? 1 : nil
            } write: { await store.write($0) },
            remote: .snapshot { 2 }
        ).tested(as: form)

        let local = Task { await bucket.load(using: .local) }
        for await _ in reads {}
        let automatic = Task {
            didRequestLoad.finish()
            await bucket.load()
        }
        for await _ in loading {}
        release.finish()
        await local.value
        await automatic.value
        #expect(await store.reads == 1)
        #expect(bucket.value == .available(hit ? 1 : 2))
    }

    @Test("An earlier local read cannot publish once a refresh has reserved its write",
          arguments: BucketForm.allCases)
    func lateLocalReadDuringCommit(form: BucketForm) async {
        let (reading, startRead) = AsyncStream<Void>.makeStream()
        let (releaseRead, finishRead) = AsyncStream<Void>.makeStream()
        let (writing, startWrite) = AsyncStream<Void>.makeStream()
        let (releaseWrite, finishWrite) = AsyncStream<Void>.makeStream()
        defer { finishWrite.finish() }

        let local = LocalSource<Int>.read {
            startRead.finish()
            for await _ in releaseRead {}
            return .available(1)
        } write: { request in
            let snapshot = request.cacheValue
            startWrite.finish()
            for await _ in releaseWrite {}
            return snapshot
        }
        let base = Bucket(local: local, remote: .snapshot { 2 })
        let bucket = base.tested(as: form)
        let read = Task { await bucket.load(using: .local) }
        for await _ in reading {}
        let refresh = Task { await bucket.load(using: .remote) }
        while !base.isCommitting { await Task.yield() }
        finishRead.finish()
        for await _ in writing {}
        await read.value
        #expect(bucket.value == .unavailable)
        #expect(bucket.isLoading)

        finishWrite.finish()
        await refresh.value
        #expect(bucket.value == .available(2))
        #expect(!bucket.isLoading)
    }

    @Test("A stale publication refreshes directly and stays visible during the fetch",
          arguments: BucketForm.allCases)
    func staleRefreshSkipsStorage(form: BucketForm) async throws {
        let store = Store(1)
        let (started, request) = AsyncStream<Void>.makeStream()
        let (response, deliver) = AsyncStream<Int>.makeStream()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture {
                await store.recordRead()
                return await store.value
            } write: { await store.write($0) },
            remote: .snapshot(staleAfter: .zero) {
                request.yield(())
                request.finish()
                for await value in response { return value }
                throw Failure.rejected
            }
        ).tested(as: form)

        await bucket.load(using: .local)
        #expect(bucket.value == .available(1))
        await store.write(3)
        let refresh = Task { await bucket.load() }
        for await _ in started {}
        #expect(await store.reads == 1)
        #expect(bucket.value == .available(1))
        await bucket.load(using: .local)
        #expect(await store.reads == 2)
        #expect(bucket.value == .available(3))
        deliver.yield(4)
        deliver.finish()
        await refresh.value
        #expect(bucket.value == .available(4))
        #expect(await store.value == 4)
    }

    @Test("A fresh automatic hit keeps the publication until the store applies the page",
          arguments: BucketForm.allCases)
    func freshHitPreservesPage(form: BucketForm) async throws {
        let store = Store<[Int]>(nil)
        let (started, request) = AsyncStream<Void>.makeStream()
        let (blocked, release) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            local: LocalSource.paginatedFixture { await store.value.map(indexedInts) } write: { await store.write($0?.elements) },
            remote: .initial {
                Page(value: indexedInts([1]), next: 1)
            } next: { (_: Int) in
                request.yield(())
                request.finish()
                for await _ in blocked {}
                return Page(value: indexedInts([2]), next: Optional<Int>.none)
            }
        ).tested(as: form)

        await bucket.load()
        #expect(bucket.value == .available(indexedInts([1])))
        let oldPage = Task { try await bucket.loadNext() }
        for await _ in started {}
        await store.write([10])
        await bucket.load()
        #expect(bucket.value == .available(indexedInts([1])))
        release.finish()
        try await oldPage.value
        #expect(await store.value == [10, 2])
        #expect(try bucket.value.get().elements == [10, 2])
    }

    @Test("Rollback restores the source value captured before an optimistic edit", arguments: BucketForm.allCases)
    func rollbackToStoredValue(form: BucketForm) async throws {
        let store = Store(1)
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await store.value } write: { await store.write($0) },
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { _, value in .available(value) } remote: { _ in
                    throw Failure.rejected
                }
            )
        ).tested(as: form)
        await bucket.load()
        #expect(bucket.value == .available(1))
        await store.write(2)
        await #expect(throws: Failure.rejected) {
            try await bucket.edit(3)
        }
        #expect(bucket.value == .available(1))
        #expect(await store.value == 2)
        await bucket.load()
        #expect(bucket.value == .available(1))
        await bucket.load(using: .local)
        #expect(bucket.value == .available(2))
    }

    private nonisolated struct Entry: Identifiable, Sendable {
        let id: Int
        let name: String
    }

    private enum Failure: Error { case rejected }

    private actor Store<Value: Sendable> {
        private(set) var value: Value?
        private(set) var reads = 0

        func recordRead() { reads += 1 }

        init(_ value: Value?) { self.value = value }

        func write(_ value: Value?) {
            self.value = value
        }
    }
}

private extension Optional where Wrapped == Int {
    nonisolated var fixtureID: Int { self ?? -1 }
}
