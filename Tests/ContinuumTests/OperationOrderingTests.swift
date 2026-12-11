import Continuum
import Testing

@Suite("Operation ordering", .timeLimit(.minutes(1)))
struct OperationOrderingTests {
    @Test("Cancelled snapshot callers receive cancellation while their load finishes publishing",
          arguments: [LoadPolicy.automatic, .local, .remote])
    func cancelledSnapshotCaller(policy: LoadPolicy) async throws {
        let source = OperationGate<Int>()
        let key = Key<Int>("ordering.cancelled-snapshot-caller")
        let local = LocalSource<Key<Int>> { .available(await source.wait()) } persist: { _ in }

        func checkCancellation(_ bucket: ValueBucket<Int, RemoteKind.Snapshot>) async {
            let caller = Task { try await bucket.load(using: policy) }
            await source.started()
            caller.cancel()
            await source.finish(7)

            await #expect(throws: CancellationError.self) { try await caller.value }
            #expect(bucket.value == .available((policy == .automatic ? 8 : 7)))
            #expect(!bucket.isLoading)
            #expect(bucket.loadError == nil)
        }

        switch policy {
        case .automatic:
            await checkCancellation(Bucket(key, staleAfter: .zero, local: local, remote: RemoteSource { 8 }))
        case .local:
            await checkCancellation(Bucket(
                key,
                local: local,
                remote: RemoteSource {
                    Issue.record("Expected the snapshot load to stay local")
                    return 8
                }
            ))
        case .remote:
            await checkCancellation(Bucket(key, remote: RemoteSource { await source.wait() }))
        }
    }

    @Test("Cancelling both callers of a shared page leaves its publication intact")
    func cancelledPageCallers() async throws {
        let source = OperationGate<[Int]>()
        let (joining, didRequestJoin) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            IndexedKey<Int, Int>("ordering.cancelled-page-callers", indexedBy: { $0 }),
            remote: RemoteSource {
                Page(values: [1], next: 2)
            } nextPage: { _ in
                Page(values: await source.wait(), next: Optional<Int>.none)
            }
        )
        try await bucket.load()
        let first = Task { try await bucket.loadNext() }
        await source.started()
        let second = Task {
            didRequestJoin.finish()
            return try await bucket.loadNext()
        }
        for await _ in joining {}

        first.cancel()
        second.cancel()
        await source.finish([2])

        await #expect(throws: CancellationError.self) { try await first.value }
        await #expect(throws: CancellationError.self) { try await second.value }
        #expect(bucket.values == [1, 2])
        #expect(!bucket.hasNextPage)
    }

    @Test("An obsolete disk write completes before reset clears persistence")
    func resetFencesPersistence() async throws {
        let disk = OrderedDisk()
        let bucket = Bucket(
            Key<Int>("ordering.reset"),
            local: LocalSource.optionalFixture { await disk.value } persist: { await disk.write($0) },
            remote: RemoteSource { 1 }
        )
        await disk.write(9)
        try await bucket.load()
        let load = Task { try await bucket.load(using: .remote) }
        await disk.writeGate.started()
        let reset = Task { try await bucket.reset() }
        while bucket.isLoaded { await Task.yield() }
        #expect(await disk.writes == [9])
        await disk.writeGate.finish(())
        try await reset.value
        await #expect(throws: CancellationError.self) { try await load.value }
        #expect(bucket.value == .unavailable)
        #expect(await disk.value == nil)
        #expect(await disk.writes == [9, 1, nil])
    }

    @Test("A cached read waits for reset to finish clearing disk")
    func cachedReadWaitsForReset() async throws {
        let disk = OrderedDisk(blockReset: true)
        let bucket = Bucket(
            Key<Int>("ordering.cached-reset"),
            local: LocalSource.optionalFixture { await disk.value } persist: { await disk.write($0) },
            remote: RemoteSource { 7 }
        )
        await disk.write(9)
        try await bucket.load()
        let reset = Task { try await bucket.reset() }
        await disk.writeGate.started()
        let cached = Task { try await bucket.load() }
        await disk.writeGate.finish(())
        try await reset.value
        try await cached.value
        #expect(bucket.value == .available(7))
    }

    @Test("A forced refresh waits for an earlier mutation and reads its server result")
    func forcedRefreshWaitsForMutation() async throws {
        let gate = OperationGate<Int>()
        let disk = OrderedDisk()
        let (refreshRequested, requested) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            Key<Int>("ordering.store-refresh"),
            local: LocalSource.optionalFixture { 0 } persist: { await disk.write($0) },
            remote: RemoteSource { await disk.value ?? -1 }
        )
        try await bucket.load()
        let mutation = Task {
            try await bucket.mutate { mutation in
                try await mutation.update { _ in .available(4) } remote: {
                    let response = await gate.wait()
                    try Task.checkCancellation()
                    return .updated(.available(response))
                }
            }
        }
        await gate.started()
        let refresh = Task {
            requested.yield(())
            return try await bucket.load(using: .remote)
        }
        var requests = refreshRequested.makeAsyncIterator()
        _ = await requests.next()
        #expect(bucket.value == .available(4))
        await gate.finish(2)
        _ = try await mutation.value
        try await refresh.value
        #expect(bucket.value == .available(2))
        #expect(bucket.loadError == nil)
        #expect(await disk.writes == [4, 2, 2])
    }

    @Test("Mutations that skip snapshot edits let the active load publish", arguments: NonEditingPlan.allCases)
    func nonEditingMutationKeepsActiveLoad(_ plan: NonEditingPlan) async throws {
        let source = OperationGate<[Int]>()
        let bucket = Bucket(
            IndexedKey<Int, Int>("ordering.non-editing", indexedBy: { $0 }),
            local: .inMemory(initialValue: plan == .declinedEdit ? .available([1]) : .unavailable),
            remote: RemoteSource { await source.wait() },
            mutate: Mutate { (plan: NonEditingPlan) in
                switch plan {
                case .endpointOnly:
                    .remote {}
                case .skippedUpdate:
                    .update(id: 1) { value in
                        Issue.record("Expected to skip the edit while the bucket was unloaded")
                        return value
                    } remote: {
                        .updated(3)
                    }
                case .declinedEdit:
                    .remote { 3 } apply: { snapshot, _ in
                        #expect(snapshot == [1])
                        return .noChange
                    }
                }
            }
        )
        let composition = Composition { Input(bucket) } transform: { $0.count }
        let policy: CompositionLoadPolicy = plan == .declinedEdit ? .remoteWhenAvailable : .automatic
        let loading = Task { await composition.load(using: policy) }
        await source.started()

        try await bucket.mutate(plan)
        #expect(bucket.isLoading)
        #expect(bucket.isLoaded == (plan == .declinedEdit))

        await source.finish([1, 2])
        await loading.value
        #expect(bucket.values == [1, 2])
        #expect(composition.error == nil)
        guard case .available(2) = composition.latest.value else {
            Issue.record("Expected the active load to publish its result")
            return
        }
    }

    @Test("A remote-first edit supersedes an active load only when applying its response", arguments: [false, true])
    func remoteFirstEditOverlapsLoad(loadFinishesFirst: Bool) async throws {
        let source = OperationGate<Int>()
        let endpoint = OperationGate<Int>()
        let bucket = Bucket(
            Key<Int>("ordering.remote-first"),
            local: .inMemory(initialValue: .available(1)),
            remote: RemoteSource { await source.wait() },
            mutate: Mutate { (_: Int) in
                .remote { await endpoint.wait() } apply: { snapshot, response in
                    .update(.available(snapshot + response))
                }
            }
        )
        let load = Task { try await bucket.load(using: .remote) }
        await source.started()
        let mutation = Task { try await bucket.mutate(0) }
        await endpoint.started()
        #expect(bucket.isLoading)

        if loadFinishesFirst {
            await source.finish(2)
            try await load.value
            #expect(bucket.value == .available(2))
            await endpoint.finish(10)
            _ = try await mutation.value
            #expect(bucket.value == .available(12))
        } else {
            await endpoint.finish(10)
            let edited = await mutation.result
            await source.finish(2)
            _ = try edited.get()
            await #expect(throws: CancellationError.self) { try await load.value }
            #expect(bucket.value == .available(11))
        }
    }

    @Test("A failed edit restores the snapshot that loaded before the edit began")
    func rollbackKeepsSnapshotPublishedDuringMutation() async throws {
        let source = OperationGate<Int>()
        let endpoint = OperationGate<Void>()
        let disk = OrderedDisk()
        let bucket = Bucket(
            Key<Int>("ordering.rollback-after-load"),
            local: LocalSource.optionalFixture { await disk.value } persist: { await disk.write($0) },
            remote: RemoteSource { await source.wait() }
        )
        let load = Task { try await bucket.load(using: .remote) }
        await source.started()
        let mutation = Task {
            try await bucket.mutate { mutation in
                await endpoint.wait()
                try await mutation.update { .available($0 + 1) } remote: { throw EditFailure.rejected }
            }
        }
        await endpoint.started()
        await source.finish(2)
        try await load.value
        #expect(bucket.value == .available(2))
        await endpoint.finish(())

        await #expect(throws: EditFailure.rejected) { try await mutation.value }
        #expect(bucket.value == .available(2))
        #expect(await disk.writes == [2, 3, 2])
    }

    @Test("A load from before reset cannot adopt the next session's snapshot")
    func resetFencesReadReplacement() async throws {
        let oldSource = OperationGate<Int>()
        let source = SessionSource(old: oldSource)
        let bucket = Bucket(Key<Int>("ordering.session-load"), remote: RemoteSource { await source.load() })
        let old = Task { try await bucket.load(using: .remote) }
        await oldSource.started()

        try await bucket.reset()
        await source.switchSession()
        try await bucket.load(using: .remote)
        #expect(bucket.value == .available(2))

        await oldSource.finish(1)
        await #expect(throws: CancellationError.self) { try await old.value }
        #expect(bucket.value == .available(2))
    }

    @Test("Reset prevents queued mutations from starting and lets an active remote-only handler finish")
    func resetDiscardsQueuedMutations() async throws {
        let endpoint = OperationGate<Void>()
        let (queued, requested) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(Key<Int>("ordering.reset-queued"))
        var startedQueuedMutation = false

        let running = Task {
            try await bucket.mutate { _ in
                await endpoint.wait()
                try Task.checkCancellation()
            }
        }
        await endpoint.started()
        let pending = Task {
            requested.yield(())
            try await bucket.mutate { _ in startedQueuedMutation = true }
        }
        var requests = queued.makeAsyncIterator()
        _ = await requests.next()

        try await bucket.reset()
        await endpoint.finish(())
        _ = try await running.value
        await #expect(throws: CancellationError.self) { try await pending.value }
        #expect(!startedQueuedMutation)
    }

    @Test("Cancellation rolls back memory and disk")
    func cancellationRestoresState() async throws {
        let gate = OperationGate<Int>()
        let disk = OrderedDisk()
        let bucket = Bucket(
            Key<Int>("ordering.cancel"),
            local: LocalSource.optionalFixture { await disk.value } persist: { await disk.write($0) },
            remote: RemoteSource { 9 }
        )
        try await bucket.load()
        let mutation = Task {
            try await bucket.mutate { mutation in
                try await mutation.update { _ in .available(4) } remote: {
                    _ = await gate.wait()
                    try Task.checkCancellation()
                    return .updated(.available(2))
                }
            }
        }
        await gate.started()
        mutation.cancel()
        await gate.finish(0)
        await #expect(throws: CancellationError.self) { try await mutation.value }
        #expect(bucket.value == .available(9))
        #expect(bucket.loadError == nil)
        #expect(await disk.writes == [9, 4, 9])
    }

    @Test("Pagination waits for store reconciliation before capturing its base")
    func paginationWaitsForStore() async throws {
        let gate = OperationGate<Int>()
        let pageEntered = OperationGate<Void>()
        let bucket = Bucket(
            IndexedKey<Int, Int>("ordering.store-page", indexedBy: { $0 }),
            remote: RemoteSource {
                Page(values: [1], next: 1)
            } nextPage: { (_: Int) in
                await pageEntered.finish(())
                return Page(values: [3], next: Optional<Int>.none)
            }
        )
        try await bucket.load()
        let mutation = Task {
            try await bucket.mutate { mutation in
                try await mutation.update { .available($0 + [2]) } remote: {
                    .updated(.available([1, await gate.wait()]))
                }
            }
        }
        await gate.started()
        let page = Task { try await bucket.loadNext() }
        // Yield to the page caller while the store remains suspended.
        await Task.yield()
        #expect(await pageEntered.isFinished == false)
        await gate.finish(20)
        _ = try await mutation.value
        try await page.value
        #expect(bucket.values == [1, 20, 3])
        #expect(bucket.hasNextPage == false)
    }

    @Test("A queued mutation waits for cancelled mutation cleanup")
    func queuedMutationFollowsRollback() async throws {
        let gate = OperationGate<Void>()
        let disk = OrderedDisk()
        let bucket = Bucket(
            Key<Int>("ordering.cancel-queued"),
            local: LocalSource.optionalFixture { await disk.value } persist: { await disk.write($0) },
            remote: RemoteSource { 9 }
        )
        try await bucket.load()
        let first = Task {
            try await bucket.mutate { mutation in
                try await mutation.update { _ in .available(4) } remote: {
                    await gate.wait()
                    try Task.checkCancellation()
                    return .updated(.available(4))
                }
            }
        }
        await gate.started()
        let second = Task {
            try await bucket.mutate { mutation in
                try await mutation.update { _ in .available(5) } remote: {
                    .updated(.available(5))
                }
            }
        }
        first.cancel()
        await gate.finish(())
        await #expect(throws: CancellationError.self) { try await first.value }
        _ = try await second.value
        #expect(bucket.value == .available(5))
        #expect(await disk.writes == [9, 4, 9, 5, 5])
    }

    @Test("A cancelled reset restores persistence and the pagination checkpoint")
    func cancelledResetRestoresPagination() async throws {
        let disk = PageDisk()
        let bucket = Bucket(
            IndexedKey<Int, Int>("ordering.cancel-reset", indexedBy: { $0 }),
            local: LocalSource.optionalFixture { await disk.value } persist: { await disk.write($0) },
            remote: RemoteSource {
                Page(values: [1], next: 1)
            } nextPage: { (_: Int) in Page(values: [2], next: Optional<Int>.none) }
        )
        try await bucket.load()
        let reset = Task { try await bucket.reset() }
        await disk.resetGate.started()
        reset.cancel()
        await disk.resetGate.finish(())
        await #expect(throws: CancellationError.self) { try await reset.value }
        #expect(bucket.values == [1])
        #expect(bucket.loadError == nil)
        #expect(bucket.hasNextPage)
        #expect(await disk.writes == [[1], nil, [1]])
        try await bucket.loadNext()
        #expect(bucket.values == [1, 2])
    }

    @Test("A remote load waits for a pending mutation")
    func refreshWaitsForMutation() async throws {
        let gate = OperationGate<Int>()
        let bucket = Bucket(
            Key<Int>("ordering.remote-after-mutation"),
            local: LocalSource.testStore { 0 },
            remote: RemoteSource { 9 }
        )
        try await bucket.load()
        let mutation = Task {
            try await bucket.mutate { mutation in
                try await mutation.update { _ in .available(4) } remote: {
                    .updated(.available(await gate.wait()))
                }
            }
        }
        await gate.started()
        let refresh = Task { try await bucket.load(using: .remote) }
        await Task.yield()
        await gate.finish(2)
        _ = try await mutation.value
        try await refresh.value
        #expect(bucket.value == .available(9))
    }

    @Test("A partition retry preserves its failure until it settles", arguments: [false, true])
    func retryPreservesStreamFailure(retryFails: Bool) async throws {
        enum Failure: Error { case initial, retry }
        let gate = OperationGate<Result<Int, Failure>>()
        let bucket = PartitionedBucket(
            Key<Int>("ordering.retry"),
            partitionedBy: String.self,
            remote: { _ in RemoteSource { try await gate.wait().get() } }
        )
        let partition = bucket["selected"]
        let composition = Composition { Input(partition) } transform: { $0 }
        let firstLoad = Task { await composition.load(using: .remoteWhenAvailable) }
        await gate.started()
        await gate.finish(.failure(.initial))
        await firstLoad.value

        var updates = composition.makeAsyncIterator()
        guard let first = await updates.next(), case .unavailable = first.value, first.error != nil else {
            Issue.record("Expected the initial failure")
            return
        }

        let retry = Task { await composition.load(using: .remoteWhenAvailable) }
        await gate.started()
        #expect(partition.isLoading)
        #expect(partition.loadError as? Failure == .initial)
        if case .unavailable = partition.latest.value, partition.latest.error as? Failure == .initial {
            var joinedDuringRetry = partition.makeAsyncIterator()
            if let replayed = await joinedDuringRetry.next(), case .unavailable = replayed.value {
                #expect(replayed.error as? Failure == .initial)
            } else {
                Issue.record("Expected a new partition subscriber to receive the previous failure")
            }
        } else {
            Issue.record("Expected the partition to retain its failure during retry")
        }
        let retainedError = composition.error as? CompositionError
        #expect(retainedError?.errors.first as? Failure == .initial)

        await gate.finish(retryFails ? .failure(.retry) : .success(9))
        await retry.value
        let outcome = await updates.next()
        switch outcome?.value {
        case .unavailable? where retryFails:
            #expect((outcome?.error as? CompositionError)?.errors.first as? Failure == .retry)
        case .available(9)? where !retryFails:
            #expect(outcome?.error == nil)
        default:
            Issue.record("Expected the retry outcome without an intervening reset")
            return
        }

        var resetUpdates = composition.makeAsyncIterator()
        _ = await resetUpdates.next()
        try await partition.reset()
        guard let update = await resetUpdates.next(), case .unavailable = update.value, update.error == nil else {
            Issue.record("Expected an explicit reset to clear the retry outcome")
            return
        }
        #expect(partition.loadError == nil)
        #expect(composition.error == nil)
    }

    @Test("A composition keeps the refresh error alongside its retained snapshot during a retry")
    func retryPreservesRefreshError() async throws {
        enum Failure: Error { case refresh }
        let gate = OperationGate<Result<Int, Failure>>()
        let bucket = Bucket(
            Key<Int>("ordering.refresh-error"),
            local: LocalSource.testStore { 1 },
            remote: RemoteSource { try await gate.wait().get() }
        )
        let query = Composition { Input(bucket) } transform: { $0 }
        await query.load()

        let refresh = Task { await query.load(using: .remoteWhenAvailable) }
        await gate.started()
        await gate.finish(.failure(.refresh))
        await refresh.value
        let refreshError = query.error as? CompositionError
        #expect(refreshError?.errors.first as? Failure == .refresh)

        let retry = Task { await query.load(using: .remoteWhenAvailable) }
        await gate.started()
        #expect(query.isLoading)
        #expect(bucket.loadError as? Failure == .refresh)
        let retainedError = query.error as? CompositionError
        #expect(retainedError?.errors.first as? Failure == .refresh)
        if case .available(let value) = query.latest.value {
            #expect(value == 1)
        } else {
            Issue.record("Expected the query to retain its snapshot during retry")
        }

        await gate.finish(.success(2))
        await retry.value
        #expect(query.error == nil)
        guard case .available(2) = query.latest.value else {
            Issue.record("Expected the retry to publish the new snapshot")
            return
        }
    }
    enum NonEditingPlan: CaseIterable, Sendable {
        case endpointOnly
        case skippedUpdate
        case declinedEdit
    }

    private enum EditFailure: Error {
        case rejected
    }
}

private actor PageDisk {
    private(set) var writes: [[Int]?] = []
    let resetGate = OperationGate<Void>()
    var value: [Int]? { writes.last ?? nil }

    func write(_ value: [Int]?) async {
        if value == nil { await resetGate.wait() }
        writes.append(value)
    }
}

private actor SessionSource {
    let old: OperationGate<Int>
    private var newSession = false

    init(old: OperationGate<Int>) { self.old = old }

    func switchSession() { newSession = true }

    func load() async -> Int {
        if newSession { return 2 }
        return await old.wait()
    }
}

private actor OrderedDisk {
    private(set) var value: Int?
    private(set) var writes: [Int?] = []
    let writeGate = OperationGate<Void>()
    let blockReset: Bool

    init(blockReset: Bool = false) { self.blockReset = blockReset }

    func write(_ value: Int?) async {
        if blockReset ? value == nil : value == 1 { await writeGate.wait() }
        self.value = value
        writes.append(value)
    }
}

private actor OperationGate<Value: Sendable> {
    private var pending: CheckedContinuation<Value, Never>?
    private var ready: [CheckedContinuation<Void, Never>] = []
    private(set) var isFinished = false

    func wait() async -> Value {
        await withCheckedContinuation { continuation in
            pending = continuation
            ready.forEach { $0.resume() }
            ready.removeAll()
        }
    }

    func started() async {
        if pending != nil { return }
        await withCheckedContinuation { ready.append($0) }
    }

    func finish(_ value: Value) {
        isFinished = true
        pending?.resume(returning: value)
        pending = nil
    }
}
