import Continuum
import Testing

@Suite("Operation ordering", .timeLimit(.minutes(1)))
struct OperationOrderingTests {
    @Test("Cancelled snapshot callers receive cancellation while their load finishes publishing",
          arguments: [LoadPolicy.automatic, .local, .remote])
    func cancelledSnapshotCaller(policy: LoadPolicy) async throws {
        let source = OperationGate<Int>()
        let local = LocalSource<Int>.read { .available(await source.wait()) } write: { $0 }

        func checkCancellation(_ bucket: ValueBucket<Int, Never, RemoteKind.Snapshot>) async {
            let caller = Task { try await bucket.load(using: policy) }
            await source.started()
            caller.cancel()
            await source.finish(7)

            await #expect(throws: CancellationError.self) { try await caller.value }
            #expect(bucket.value == .available((policy == .automatic ? 8 : 7)))
            #expect(!bucket.isLoading)
            #expect(bucket.error == nil)
        }

        switch policy {
        case .automatic:
            await checkCancellation(ValueBucket(Int.self, local: local, remote: .snapshot(staleAfter: .zero) { 8 }))
        case .local:
            await checkCancellation(ValueBucket(
                Int.self,
                local: local,
                remote: .snapshot {
                    Issue.record("Expected the snapshot load to stay local")
                    return 8
                }
            ))
        case .remote:
            await checkCancellation(ValueBucket(Int.self, remote: .snapshot { await source.wait() }))
        }
    }

    @Test("Cancelling both callers of a shared page leaves its publication intact")
    func cancelledPageCallers() async throws {
        let source = OperationGate<[Int]>()
        let (joining, didRequestJoin) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            remote: .initial {
                Page(value: indexedInts([1]), next: 2)
            } next: { _ in
                Page(value: indexedInts(await source.wait()), next: Optional<Int>.none)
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
        #expect(try bucket.value.get().elements == [1, 2])
        #expect(!bucket.pagination.hasNextPage)
    }

    @Test("A later refresh waits for the commit and cannot take over its callers",
          arguments: [false, true])
    func refreshDuringCommit(replacementFails: Bool) async throws {
        let disk = OrderedDisk()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let local = LocalSource<Int>.read {
            await Availability(fixture: disk.value)
        } write: { snapshot in
            await disk.write(try snapshot.get())
            try Task.checkCancellation()
            return snapshot
        }
        let bucket = ValueBucket(Int.self, local: local, remote: .snapshot {
            if await disk.value == 9 { return 1 }
            if replacementFails { throw EditFailure.rejected }
            return 7
        })
        await disk.write(9)
        try await bucket.load()
        let first = Task { try await bucket.load(using: .remote) }
        await disk.writeGate.started()
        let second = Task {
            requested.finish()
            try await bucket.load(using: .remote)
        }
        for await _ in requests {}
        #expect(bucket.value == .available(9))
        await disk.writeGate.finish(())
        try await first.value
        if replacementFails {
            await #expect(throws: EditFailure.rejected) { try await second.value }
        } else {
            try await second.value
        }
        let expected = replacementFails ? 1 : 7
        #expect(bucket.value == .available(expected))
        #expect(await disk.writes == (replacementFails ? [9, 1] : [9, 1, 7]))
        let reopened = ValueBucket(Int.self, local: local)
        try await reopened.load()
        #expect(reopened.value == bucket.value)
    }

    @Test("An edit uses the committed value even when its endpoint finishes during the write",
          arguments: [false, true])
    func editDuringCommit(remoteFirst: Bool) async throws {
        let disk = OrderedDisk()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot { 1 },
            mutate: { (_: Int) in
                if remoteFirst {
                    return .remote { requested.finish() } apply: { value, _ in .update(.available(value + 1)) }
                }
                requested.finish()
                return .update { .available($0 + 1) }
            }
        )
        await disk.write(9)
        try await bucket.load()
        let load = Task { try await bucket.load(using: .remote) }
        await disk.writeGate.started()
        let edit = Task { try await bucket.mutate(0) }
        for await _ in requests {}
        await disk.writeGate.finish(())
        try await load.value
        _ = try await edit.value
        #expect(bucket.value == .available(2))
        #expect(await disk.writes == [9, 1, 2])
    }

    @Test("Reset waits for the stored result of a confirmed mutation before taking its rollback point")
    func resetDuringConfirmedWrite() async throws {
        let disk = OrderedDisk()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let bucket = ValueBucket(Int.self, local: .read {
            await Availability(fixture: disk.value)
        } write: { snapshot in
            guard case .available(let proposed) = snapshot else { throw EditFailure.rejected }
            let stored = min(proposed, 1)
            await disk.write(stored)
            return .available(stored)
        }, mutate: { (_: Int) in
            .remote { 5 } apply: { _, response in .update(.available(response)) }
        })
        await disk.write(0)
        try await bucket.load()
        let mutation = Task { try await bucket.mutate(0) }
        await disk.writeGate.started()
        let reset = Task {
            requested.finish()
            try await bucket.reset()
        }
        for await _ in requests {}
        #expect(bucket.value == .available(5))
        await disk.writeGate.finish(())
        _ = try await mutation.value
        await #expect(throws: EditFailure.rejected) { try await reset.value }
        #expect(bucket.value == .available(1))
        #expect(await disk.value == 1)
    }

    @Test("Concurrent next-page requests share a page during its write")
    func joinCommittingPage() async throws {
        let disk = PageDisk()
        let writing = OperationGate<Void>()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            local: LocalSource.paginatedFixture { await disk.value.map(indexedInts) } write: { snapshot in
                if snapshot?.elements == [1, 2] { await writing.wait() }
                await disk.write(snapshot?.elements)
            },
            remote: .initial { Page(value: indexedInts([1]), next: 2) } next: { cursor in
                Page(value: indexedInts([cursor]), next: cursor + 1)
            }
        )
        try await bucket.load()
        let first = Task { try await bucket.loadNext() }
        await writing.started()
        let second = Task {
            requested.finish()
            try await bucket.loadNext()
        }
        for await _ in requests {}
        await writing.finish(())
        try await first.value
        try await second.value
        #expect(try bucket.value.get().elements == [1, 2])
        #expect(await disk.writes == [[1], [1, 2]])
    }

    @Test("A failed reset during an optimistic edit restores publication and storage independently",
          arguments: [false, true])
    func failedResetDuringEdit(acknowledged: Bool) async throws {
        let disk = OrderedDisk()
        let endpoint = OperationGate<Void>()
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.optionalFixture {
                await disk.value
            } write: { snapshot in
                if snapshot == nil { throw EditFailure.rejected }
                await disk.write(snapshot)
            },
            mutate: { (value: Int) in
                .update { _ in .available(value) } remote: {
                    if value == 10 { return .acknowledged }
                    await endpoint.wait()
                    throw EditFailure.rejected
                }
            }
        )
        await disk.write(9)
        try await bucket.load()
        await disk.write(8)
        if acknowledged { try await bucket.mutate(10) }
        let edit = Task { try await bucket.mutate(12) }
        await endpoint.started()
        #expect(bucket.value == .available(12))
        await #expect(throws: EditFailure.rejected) { try await bucket.reset() }
        #expect(bucket.value == .available(acknowledged ? 10 : 9))
        #expect(await disk.value == (acknowledged ? 10 : 8))
        await endpoint.finish(())
        await #expect(throws: EditFailure.rejected) { try await edit.value }
        #expect(bucket.value == .available(acknowledged ? 10 : 9))
        #expect(await disk.value == (acknowledged ? 10 : 8))
    }

    @Test("Reset waits for publication before clearing the committed snapshot")
    func resetFencesPersistence() async throws {
        let disk = OrderedDisk()
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot { 1 }
        )
        await disk.write(9)
        try await bucket.load()
        let load = Task { try await bucket.load(using: .remote) }
        await disk.writeGate.started()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let reset = Task {
            requested.finish()
            try await bucket.reset()
        }
        for await _ in requests {}
        #expect(bucket.value == .available(9))
        #expect(await disk.writes == [9])
        await disk.writeGate.finish(())
        try await load.value
        try await reset.value
        #expect(bucket.value == .unavailable)
        #expect(await disk.value == nil)
        #expect(await disk.writes == [9, 1, nil])
    }

    @Test("A cached read waits for reset to finish clearing disk")
    func cachedReadWaitsForReset() async throws {
        let disk = OrderedDisk(blockReset: true)
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot { 7 }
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
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.optionalFixture { 0 } write: { await disk.write($0) },
            remote: .snapshot { await disk.value ?? -1 },
            mutate: { (value: Int) in
                .update { _ in .available(value) } remote: {
                    let response = await gate.wait()
                    try Task.checkCancellation()
                    return .updated(.available(response))
                }
            }
        )
        try await bucket.load()
        let mutation = Task {
            try await bucket.mutate(4)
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
        #expect(bucket.error == nil)
        #expect(await disk.writes == [4, 2, 2])
    }

    @Test("Mutations that skip snapshot edits let the active load publish", arguments: NonEditingPlan.allCases)
    func nonEditingMutationKeepsActiveLoad(_ plan: NonEditingPlan) async throws {
        let source = OperationGate<[Int]>()
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            local: .inMemory(initialValue: plan == .declinedEdit ? .available(indexedInts([1])) : .unavailable),
            remote: .snapshot { indexedInts(await source.wait()) },
            mutate: { (plan: NonEditingPlan) in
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
                        #expect(snapshot.elements == [1])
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
        #expect(try bucket.value.get().elements == [1, 2])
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
        let bucket = ValueBucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot { await source.wait() },
            mutate: { (_: Int) in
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
        enum Edit: Sendable { case wait, increment }
        let source = OperationGate<Int>()
        let endpoint = OperationGate<Void>()
        let disk = OrderedDisk()
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot { await source.wait() },
            mutate: { (edit: Edit) in
                switch edit {
                case .wait: .remote { await endpoint.wait() }
                case .increment: .update { .available($0 + 1) } remote: { throw EditFailure.rejected }
                }
            }
        )
        let load = Task { try await bucket.load(using: .remote) }
        await source.started()
        let first = Task { try await bucket.mutate(.wait) }
        await endpoint.started()
        let mutation = Task { try await bucket.mutate(.increment) }
        await source.finish(2)
        try await load.value
        #expect(bucket.value == .available(2))
        await endpoint.finish(())
        _ = try await first.value

        await #expect(throws: EditFailure.rejected) { try await mutation.value }
        #expect(bucket.value == .available(2))
        #expect(await disk.writes == [2, 3, 2])
    }

    @Test("An edit or reset ends the original load even if another refresh has finished",
          arguments: [false, true])
    func readReplacementBoundary(reset: Bool) async throws {
        let oldSource = OperationGate<Int>()
        let source = SessionSource(old: oldSource)
        let bucket = ValueBucket(
            Int.self, local: .inMemory(initialValue: .available(9)), remote: .snapshot { await source.load() },
            mutate: { (value: Int) in
                .update { _ in .available(value) }
            }
        )
        let old = Task { try await bucket.load(using: .remote) }
        await oldSource.started()

        if reset {
            try await bucket.reset()
        } else {
            try await bucket.mutate(12)
            #expect(bucket.value == .available(12))
        }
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
        var startedQueuedMutation = false
        let bucket = ValueBucket(Int.self, mutate: { (queued: Bool) in
            if queued {
                startedQueuedMutation = true
                return .noChange
            }
            return .remote {
                await endpoint.wait()
                try Task.checkCancellation()
            }
        })

        let running = Task { try await bucket.mutate(false) }
        await endpoint.started()
        let pending = Task {
            requested.yield(())
            return try await bucket.mutate(true)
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
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot { 9 },
            mutate: { (value: Int) in
                .update { _ in .available(value) } remote: {
                    _ = await gate.wait()
                    try Task.checkCancellation()
                    return .updated(.available(2))
                }
            }
        )
        try await bucket.load()
        let mutation = Task {
            try await bucket.mutate(4)
        }
        await gate.started()
        mutation.cancel()
        await gate.finish(0)
        await #expect(throws: CancellationError.self) { try await mutation.value }
        #expect(bucket.value == .available(9))
        #expect(bucket.error == nil)
        #expect(await disk.writes == [9, 4, 9])
    }

    @Test("Pagination waits for store reconciliation before capturing its base")
    func paginationWaitsForStore() async throws {
        let gate = OperationGate<Int>()
        let pageEntered = OperationGate<Void>()
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            remote: .initial {
                Page(value: indexedInts([1]), next: 1)
            } next: { (_: Int) in
                await pageEntered.finish(())
                return Page(value: indexedInts([3]), next: Optional<Int>.none)
            },
            mutate: { (item: Int) in
                .update { items in
                    var items = items
                    items.updateOrAppend(item)
                    return .available(items)
                } remote: {
                    .updated(.available(.init(uniqueElements: [1, await gate.wait()], id: \Int.self)))
                }
            }
        )
        try await bucket.load()
        let mutation = Task {
            try await bucket.mutate(2)
        }
        await gate.started()
        let page = Task { try await bucket.loadNext() }
        // Yield to the page caller while the store remains suspended.
        await Task.yield()
        #expect(await pageEntered.isFinished == false)
        await gate.finish(20)
        _ = try await mutation.value
        try await page.value
        #expect(try bucket.value.get().elements == [1, 20, 3])
        #expect(bucket.pagination.hasNextPage == false)
    }

    @Test("A queued mutation waits for cancelled mutation cleanup")
    func queuedMutationFollowsRollback() async throws {
        let gate = OperationGate<Void>()
        let disk = OrderedDisk()
        enum Edit: Sendable { case first, second }
        var planned: [Edit] = []
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot { 9 },
            mutate: { (edit: Edit) in
                planned.append(edit)
                return switch edit {
                case .first:
                    .update { _ in .available(4) } remote: {
                        await gate.wait()
                        try Task.checkCancellation()
                        return .updated(.available(4))
                    }
                case .second:
                    .update { current in
                        #expect(current == 9)
                        return .available(5)
                    } remote: {
                        .updated(.available(5))
                    }
                }
            }
        )
        try await bucket.load()
        let first = Task {
            try await bucket.mutate(.first)
        }
        await gate.started()
        let second = Task {
            try await bucket.mutate(.second)
        }
        first.cancel()
        await gate.finish(())
        await #expect(throws: CancellationError.self) { try await first.value }
        _ = try await second.value
        #expect(bucket.value == .available(5))
        #expect(planned == [.first, .second])
        #expect(await disk.writes == [9, 4, 9, 5, 5])
    }

    @Test("A superseding reset inherits the last committed snapshot, error and cursor")
    func overlappingResets() async throws {
        let (started, reading) = AsyncStream<Void>.makeStream()
        let (blocked, release) = AsyncStream<Void>.makeStream()
        defer { release.finish() }
        let bucket = Bucket(
            [Int].self,
            local: .read {
                reading.finish()
                // The second reset cancels the first read before starting its own.
                await withTaskCancellationHandler {
                    for await _ in blocked {}
                } onCancel: { release.finish() }
                return .available([1])
            } write: { change in
                switch change {
                case .initialPage(let page): return .available(page)
                case .clear: throw EditFailure.rejected
                case .nextPage, .replace:
                    Issue.record("A rejected clear should leave storage unchanged")
                    return .unavailable
                }
            },
            remote: .initial { Page(value: [1], next: 2) } next: { _ in throw EditFailure.rejected }
        )
        try await bucket.load(using: .remote)
        await #expect(throws: EditFailure.rejected) { try await bucket.loadNext() }

        let first = Task { try await bucket.reset() }
        for await _ in started {}
        #expect(bucket.value == .unavailable)
        await #expect(throws: EditFailure.rejected) { try await bucket.reset() }
        await #expect(throws: CancellationError.self) { try await first.value }

        #expect(bucket.value == .available([1]))
        #expect(bucket.error as? EditFailure == .rejected)
        #expect(bucket.pagination.hasNextPage)
    }

    @Test("A cancelled reset restores persistence and the pagination checkpoint")
    func cancelledResetRestoresPagination() async throws {
        let disk = PageDisk()
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            local: LocalSource.paginatedFixture { await disk.value.map(indexedInts) } write: { await disk.write($0?.elements) },
            remote: .initial {
                Page(value: indexedInts([1]), next: 1)
            } next: { (_: Int) in Page(value: indexedInts([2]), next: Optional<Int>.none) }
        )
        try await bucket.load()
        let reset = Task { try await bucket.reset() }
        await disk.resetGate.started()
        reset.cancel()
        await disk.resetGate.finish(())
        await #expect(throws: CancellationError.self) { try await reset.value }
        #expect(try bucket.value.get().elements == [1])
        #expect(bucket.error == nil)
        #expect(bucket.pagination.hasNextPage)
        #expect(await disk.writes == [[1], nil, [1]])
        try await bucket.loadNext()
        #expect(try bucket.value.get().elements == [1, 2])
    }

    @Test("A remote load waits for a pending mutation")
    func refreshWaitsForMutation() async throws {
        let gate = OperationGate<Int>()
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.testStore { 0 },
            remote: .snapshot { 9 },
            mutate: { (value: Int) in
                .update { _ in .available(value) } remote: {
                    .updated(.available(await gate.wait()))
                }
            }
        )
        try await bucket.load()
        let mutation = Task {
            try await bucket.mutate(4)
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
        let bucket = Partitioned { (_: String) in
            ValueBucket(
                Int.self,
                remote: .snapshot { try await gate.wait().get() }
            )
        }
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
        #expect(partition.error as? Failure == .initial)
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
        #expect(partition.error == nil)
        #expect(composition.error == nil)
    }

    @Test("A composition keeps the refresh error alongside its retained snapshot during a retry")
    func retryPreservesRefreshError() async throws {
        enum Failure: Error { case refresh }
        let gate = OperationGate<Result<Int, Failure>>()
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.testStore { 1 },
            remote: .snapshot { try await gate.wait().get() }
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
        #expect(bucket.error as? Failure == .refresh)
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
        if blockReset ? value == nil : value == 1 {
            if await !writeGate.isFinished { await writeGate.wait() }
        }
        self.value = value
        writes.append(value)
    }
}

actor OperationGate<Value: Sendable> {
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
