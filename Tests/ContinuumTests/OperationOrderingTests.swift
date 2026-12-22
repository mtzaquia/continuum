import Continuum
import Testing

@Suite("Operation ordering", .timeLimit(.minutes(1)))
struct OperationOrderingTests {
    @Test("Cancelled callers return before shared snapshot work publishes",
          arguments: BucketForm.allCases, [LoadPolicy.automatic, .local, .remote])
    func cancelledSnapshotCaller(form: BucketForm, policy: LoadPolicy) async {
        let source = OperationGate<Int>()
        let local = LocalSource<Int>.read { .available(await source.wait()) } write: { $0.cacheValue }

        func checkCancellation(_ base: Bucket<Int, Never, LoadingKind.Remote>) async {
            let bucket = base.tested(as: form)
            let caller = Task { await bucket.load(using: policy) }
            await source.started()
            caller.cancel()
            await caller.value
            #expect(bucket.isLoading)
            #expect(!bucket.isLoaded)
            #expect(bucket.error == nil)

            // With no remaining callers, the read and any automatic refresh still finish.
            var updates = bucket.makeAsyncIterator()
            await source.finish(7)
            let expected = policy == .automatic ? 8 : 7
            let first = await updates.next()?.value
            if policy == .automatic, first == .available(7) {
                #expect(await updates.next()?.value == .available(8))
            } else {
                #expect(first == .available(expected))
            }
            #expect(bucket.value == .available(expected))
            #expect(!bucket.isLoading)
            #expect(bucket.error == nil)
        }

        switch policy {
        case .automatic:
            await checkCancellation(Bucket(Int.self, local: local, remote: .snapshot(staleAfter: .zero) { 8 }))
        case .local:
            await checkCancellation(Bucket(
                Int.self,
                local: local,
                remote: .snapshot {
                    Issue.record("Expected the snapshot load to stay local")
                    return 8
                }
            ))
        case .remote:
            await checkCancellation(Bucket(Int.self, remote: .snapshot { await source.wait() }))
        }
    }

    @Test("Cancelling both callers of a shared page leaves its publication intact", arguments: BucketForm.allCases)
    func cancelledPageCallers(form: BucketForm) async throws {
        let source = OperationGate<[Int]>()
        let (joining, didRequestJoin) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            remote: .initial {
                Page(value: indexedInts([1]), next: 2)
            } next: { _ in
                Page(value: indexedInts(await source.wait()), next: Optional<Int>.none)
            }
        ).tested(as: form)
        await bucket.load()
        let first = Task { try await bucket.loadNext() }
        await source.started()
        let second = Task {
            didRequestJoin.finish()
            return try await bucket.loadNext()
        }
        for await _ in joining {}

        first.cancel()
        second.cancel()
        await #expect(throws: CancellationError.self) { try await first.value }
        await #expect(throws: CancellationError.self) { try await second.value }
        #expect(bucket.pagination.isLoadingNextPage)
        #expect(try bucket.value.get().elements == [1])

        var updates = bucket.makeAsyncIterator()
        _ = await updates.next()
        await source.finish([2])
        #expect(try await updates.next()?.value.get().elements == [1, 2])
        #expect(!bucket.pagination.isLoadingNextPage)
        #expect(try bucket.value.get().elements == [1, 2])
        #expect(!bucket.pagination.hasNextPage)
    }

    @Test("Only the remaining local page caller receives a shared query failure", arguments: BucketForm.allCases)
    func cancelledPageJoiner(form: BucketForm) async throws {
        let source = OperationGate<Void>()
        let (joining, joined) = AsyncStream<Void>.makeStream()
        let bucket = Bucket([Int].self, local: .initial {
            Page(value: [1], next: 2)
        } next: { cursor in
            if await source.isFinished { return Page(value: [cursor], next: nil) }
            await source.wait()
            try Task.checkCancellation()
            throw EditFailure.rejected
        }).tested(as: form)
        await bucket.load()
        let first = Task { try await bucket.loadNext() }
        await source.started()
        let second = Task {
            joined.finish()
            try await bucket.loadNext()
        }
        for await _ in joining {}
        first.cancel()
        await #expect(throws: CancellationError.self) { try await first.value }
        #expect(bucket.pagination.isLoadingNextPage)

        await source.finish(())
        await #expect(throws: EditFailure.rejected) { try await second.value }
        #expect(bucket.error == nil)
        #expect(bucket.pagination.hasNextPage)
        try await bucket.loadNext()
        #expect(bucket.value == .available([1, 2]))
    }

    @Test("Cancelled loads leave a pending mutation alone and never start queued fetches",
          arguments: BucketForm.allCases)
    func cancelledLoadsDuringMutation(form: BucketForm) async throws {
        let endpoint = OperationGate<Void>()
        let bucket = Bucket(
            [Int].self,
            remote: .initial {
                if await endpoint.isFinished { Issue.record("Unexpected refresh") }
                return Page(value: [1], next: 2)
            } next: { _ in
                Issue.record("Unexpected page read")
                return Page(value: [], next: nil)
            },
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { _, value in .available([value]) } remote: { _ in
                    await endpoint.wait()
                    try Task.checkCancellation()
                    return .acknowledged
                }
            )
        ).tested(as: form)
        await bucket.load()
        let mutation = Task { try await bucket.edit(3) }
        await endpoint.started()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let refresh = Task {
            requested.yield(())
            await bucket.load(using: .remote)
        }
        let page = Task {
            requested.yield(())
            try await bucket.loadNext()
        }
        var starts = requests.makeAsyncIterator()
        _ = await starts.next()
        _ = await starts.next()
        refresh.cancel()
        page.cancel()
        await refresh.value
        await #expect(throws: CancellationError.self) { try await page.value }
        #expect(bucket.value == .available([3]))
        #expect(!bucket.isLoading)
        #expect(!bucket.pagination.isLoadingNextPage)
        await endpoint.finish(())
        _ = try await mutation.value
        #expect(bucket.value == .available([3]))
    }

    @Test("A caller can leave an active commit and a queued refresh without interrupting storage",
          arguments: BucketForm.allCases)
    func cancelledLoadsDuringCommit(form: BucketForm) async {
        let disk = OrderedDisk()
        let local = LocalSource<Int>.optionalFixture { await disk.value } write: { await disk.write($0) }
        let bucket = Bucket(Int.self, local: local, remote: .snapshot {
            if await disk.value != nil { Issue.record("Unexpected second fetch") }
            return 1
        }).tested(as: form)
        let first = Task { await bucket.load(using: .remote) }
        await disk.writeGate.started()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let second = Task {
            requested.finish()
            await bucket.load(using: .remote)
        }
        for await _ in requests {}
        first.cancel()
        second.cancel()
        await first.value
        await second.value
        #expect(bucket.isLoading)
        #expect(!bucket.isLoaded)
        var updates = bucket.makeAsyncIterator()
        await disk.writeGate.finish(())
        #expect(await updates.next()?.value == .available(1))
        #expect(await disk.writes == [1])
        #expect(bucket.error == nil)
        #expect(!bucket.isLoading)
    }

    @Test("Leaving a page request during the initial read never starts the next page",
          arguments: BucketForm.allCases)
    func cancelledPageDuringInitialLoad(form: BucketForm) async {
        let source = OperationGate<Int>()
        let bucket = Bucket([Int].self, remote: .initial {
            Page(value: [await source.wait()], next: 2)
        } next: { _ in
            Issue.record("Unexpected page read")
            return Page(value: [], next: nil)
        }).tested(as: form)
        let load = Task { await bucket.load() }
        await source.started()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let page = Task {
            requested.finish()
            try await bucket.loadNext()
        }
        for await _ in requests {}
        page.cancel()
        await #expect(throws: CancellationError.self) { try await page.value }
        #expect(bucket.isLoading)
        await source.finish(1)
        await load.value
        #expect(bucket.value == .available([1]))
        #expect(bucket.pagination.hasNextPage)
    }

    @Test("A later refresh waits for the commit and cannot take over its callers",
          arguments: BucketForm.allCases, [false, true])
    func refreshDuringCommit(form: BucketForm, replacementFails: Bool) async throws {
        let disk = OrderedDisk()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let local = LocalSource<Int>.read {
            await Availability(fixture: disk.value)
        } write: { request in
            let snapshot = request.cacheValue
            await disk.write(try snapshot.get())
            try Task.checkCancellation()
            return snapshot
        }
        let bucket = Bucket(Int.self, local: local, remote: .snapshot {
            if await disk.value == 9 { return 1 }
            if replacementFails { throw EditFailure.rejected }
            return 7
        }).tested(as: form)
        await disk.write(9)
        await bucket.load()
        let first = Task { await bucket.load(using: .remote) }
        await disk.writeGate.started()
        let second = Task {
            requested.finish()
            await bucket.load(using: .remote)
        }
        for await _ in requests {}
        #expect(bucket.value == .available(9))
        await disk.writeGate.finish(())
        await first.value
        await second.value
        #expect(bucket.error as? EditFailure == (replacementFails ? .rejected : nil))
        let expected = replacementFails ? 1 : 7
        #expect(bucket.value == .available(expected))
        #expect(await disk.writes == (replacementFails ? [9, 1] : [9, 1, 7]))
        let reopened = Bucket(Int.self, local: local).tested(as: form)
        await reopened.load()
        #expect(reopened.value == bucket.value)
    }

    @Test("A local edit or a post-mutation refresh waits for an active commit",
          arguments: BucketForm.allCases, [false, true])
    func editDuringCommit(form: BucketForm, remoteFirst: Bool) async throws {
        let disk = OrderedDisk()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot {
                if await disk.value == 1 { return 2 }
                return 1
            },
            mutations: RemoteEdits<Int, Void, Void>(
                edit: remoteFirst
                    ? .remote { _ in requested.finish() }
                    : .update { value, _ in .available(value + 1) }
            )
        ).tested(as: form)
        await disk.write(9)
        await bucket.load()
        let load = Task { await bucket.load(using: .remote) }
        await disk.writeGate.started()
        let edit = Task {
            if !remoteFirst { requested.finish() }
            return try await bucket.edit()
        }
        for await _ in requests {}
        await disk.writeGate.finish(())
        await load.value
        _ = try await edit.value
        #expect(bucket.value == .available(2))
        #expect(await disk.writes == [9, 1, 2])
    }

    @Test("Reset clears a confirmation immediately and ignores its late stored result",
          arguments: BucketForm.allCases)
    func resetDuringConfirmedWrite(form: BucketForm) async throws {
        let disk = OrderedDisk()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(Int.self, local: .read {
            await Availability(fixture: disk.value)
        } write: { snapshot in
            guard case .replace(.available(let proposed)) = snapshot else { throw EditFailure.rejected }
            let stored = min(proposed, 1)
            await disk.write(stored)
            return .available(stored)
        }, remote: .unexpectedRefresh, mutations: RemoteEdits<_, Void, Int>(
            edit: .update { current, _ in .available(current) } remote: { _ in
                .updated(.available(5), returning: 5)
            }
        )).tested(as: form)
        await disk.write(0)
        await bucket.load()
        let mutation = Task { try await bucket.edit() }
        await disk.writeGate.started()
        let reset = Task {
            requested.finish()
            try await bucket.reset()
        }
        for await _ in requests {}
        #expect(bucket.value == .unavailable)
        await disk.writeGate.finish(())
        _ = try await mutation.value
        await #expect(throws: EditFailure.rejected) { try await reset.value }
        #expect(bucket.value == .unavailable)
        #expect(await disk.value == 1)
    }

    @Test("Concurrent next-page requests share a page during its write", arguments: BucketForm.allCases)
    func joinCommittingPage(form: BucketForm) async throws {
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
        ).tested(as: form)
        await bucket.load()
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

    @Test("A failed reset undoes only the unconfirmed stored edit",
          arguments: BucketForm.allCases, [false, true])
    func failedResetDuringEdit(form: BucketForm, acknowledged: Bool) async throws {
        let disk = OrderedDisk()
        let endpoint = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture {
                await disk.value
            } write: { snapshot in
                if snapshot == nil { throw EditFailure.rejected }
                await disk.write(snapshot)
            },
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { _, value in .available(value) } remote: { value in
                    if value == 10 { return .acknowledged }
                    await endpoint.wait()
                    throw EditFailure.rejected
                }
            )
        ).tested(as: form)
        await disk.write(9)
        await bucket.load()
        await disk.write(8)
        if acknowledged { try await bucket.edit(10) }
        let edit = Task { try await bucket.edit(12) }
        await endpoint.started()
        #expect(bucket.value == .available(12))
        await #expect(throws: EditFailure.rejected) { try await bucket.reset() }
        #expect(bucket.value == .unavailable)
        #expect(await disk.value == (acknowledged ? 10 : 8))
        await endpoint.finish(())
        await #expect(throws: EditFailure.rejected) { try await edit.value }
        #expect(bucket.value == .unavailable)
        #expect(await disk.value == (acknowledged ? 10 : 8))
    }

    @Test("A reset during an optimistic write undoes the committed edit before retaining storage",
          arguments: BucketForm.allCases)
    func resetDuringOptimisticWrite(form: BucketForm) async throws {
        let disk = OrderedDisk()
        let bucket = Bucket(
            Int.self,
            local: .read { await Availability(fixture: disk.value) } write: { request in
                if case .replace(let value) = request {
                    await disk.write(try value.get())
                    return value
                }
                #expect(await disk.value == 9)
                return .unavailable
            },
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Void, Void>(
                edit: .update { _, _ in .available(1) } remote: { _ in
                    Issue.record("The superseded edit must not start its endpoint")
                    return .acknowledged
                }
            )
        ).tested(as: form)
        await disk.write(9)
        await bucket.load()
        let edit = Task { try await bucket.edit() }
        await disk.writeGate.started()
        #expect(bucket.value == .available(1))
        let reset = Task { try await bucket.reset() }
        while bucket.isLoaded { await Task.yield() }
        await disk.writeGate.finish(())
        await #expect(throws: CancellationError.self) { try await edit.value }
        try await reset.value
        #expect(bucket.value == .unavailable)
        #expect(await disk.writes == [9, 1, 9])
    }

    @Test("Reset clears memory before the reserved write finishes", arguments: BucketForm.allCases)
    func resetFencesPersistence(form: BucketForm) async throws {
        let disk = OrderedDisk()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot { 1 }
        ).tested(as: form)
        await disk.write(9)
        await bucket.load()
        let load = Task { await bucket.load(using: .remote) }
        await disk.writeGate.started()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let reset = Task {
            requested.finish()
            try await bucket.reset()
        }
        for await _ in requests {}
        #expect(bucket.value == .unavailable)
        #expect(!bucket.isLoading)
        #expect(await disk.writes == [9])
        await disk.writeGate.finish(())
        await load.value
        try await reset.value
        #expect(bucket.value == .unavailable)
        #expect(await disk.value == nil)
        #expect(await disk.writes == [9, 1, nil])
    }

    @Test("A cached read waits for reset to finish clearing disk", arguments: BucketForm.allCases)
    func cachedReadWaitsForReset(form: BucketForm) async throws {
        let disk = OrderedDisk(blockReset: true)
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot { 7 }
        ).tested(as: form)
        await disk.write(9)
        await bucket.load()
        let reset = Task { try await bucket.reset() }
        await disk.writeGate.started()
        let cached = Task { await bucket.load() }
        await disk.writeGate.finish(())
        try await reset.value
        await cached.value
        #expect(bucket.value == .available(7))
    }

    @Test("A forced refresh waits for an earlier mutation and reads its server result",
          arguments: BucketForm.allCases)
    func forcedRefreshWaitsForMutation(form: BucketForm) async throws {
        let gate = OperationGate<Int>()
        let disk = OrderedDisk()
        let (refreshRequested, requested) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { 0 } write: { await disk.write($0) },
            remote: .snapshot { await disk.value ?? -1 },
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { _, value in .available(value) } remote: { _ in
                    let response = await gate.wait()
                    try Task.checkCancellation()
                    return .updated(.available(response))
                }
            )
        ).tested(as: form)
        await bucket.load()
        let mutation = Task {
            try await bucket.edit(4)
        }
        await gate.started()
        let refresh = Task {
            requested.yield(())
            return await bucket.load(using: .remote)
        }
        var requests = refreshRequested.makeAsyncIterator()
        _ = await requests.next()
        #expect(bucket.value == .available(4))
        await gate.finish(2)
        _ = try await mutation.value
        await refresh.value
        #expect(bucket.value == .available(2))
        #expect(bucket.error == nil)
        #expect(await disk.writes == [4, 2, 2])
    }

    @Test("A rejected endpoint or skipped optimistic edit lets an active load publish",
          arguments: BucketForm.allCases, [false, true])
    func nonEditingMutationKeepsActiveLoad(form: BucketForm, reject: Bool) async throws {
        let source = OperationGate<[Int]>()
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            remote: .snapshot { indexedInts(await source.wait()) },
            mutations: RemoteEdits<_, Int, Void>(
                edit: reject ? .remote { _ in throw EditFailure.rejected } : .update(id: \.self) { value, _ in
                    Issue.record("Expected to skip the edit while the bucket was unloaded")
                    return value
                } remote: { _ in .updated(3) }
            )
        ).tested(as: form)
        let composition = Composition { Input(bucket) } transform: { $0.count }
        let loading = Task { await composition.load() }
        await source.started()

        if reject {
            await #expect(throws: EditFailure.rejected) { try await bucket.edit(1) }
        } else {
            try await bucket.edit(1)
        }
        #expect(bucket.isLoading)
        #expect(!bucket.isLoaded)

        await source.finish([1, 2])
        await loading.value
        #expect(try bucket.value.get().elements == [1, 2])
        #expect(composition.error == nil)
        guard case .available(2) = composition.value else {
            Issue.record("Expected the active load to publish its result")
            return
        }
    }

    @Test("A successful endpoint always starts a new fetch", arguments: BucketForm.allCases, [false, true])
    func remoteEditOverlapsLoad(form: BucketForm, loadFinishesFirst: Bool) async throws {
        let old = OperationGate<Int>()
        let source = SessionSource(old: old)
        let endpoint = OperationGate<Int>()
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot { await source.load() },
            mutations: RemoteEdits<_, Void, Int>(
                edit: .remote { _ in
                    let result = await endpoint.wait()
                    await source.switchSession()
                    return result
                }
            )
        ).tested(as: form)
        let load = Task { await bucket.load(using: .remote) }
        await old.started()
        let mutation = Task { try await bucket.edit() }
        await endpoint.started()
        #expect(bucket.isLoading)
        if loadFinishesFirst {
            await old.finish(7)
            await load.value
            #expect(bucket.value == .available(7))
        }
        await endpoint.finish(10)
        let result = try await mutation.value
        #expect(result == 10)
        #expect(bucket.value == .available(2))
        if !loadFinishesFirst {
            await old.finish(7)
            await load.value
            #expect(bucket.value == .available(2))
        }
    }

    @Test("A mutation refresh supersedes an active next page", arguments: BucketForm.allCases)
    func remoteEditOverlapsPage(form: BucketForm) async throws {
        let page = OperationGate<Int>()
        let bucket = Bucket(
            [Int].self,
            remote: .initial {
                Page(value: [1], next: 2)
            } next: { _ in
                Page(value: [await page.wait()], next: nil)
            },
            mutations: RemoteEdits<_, Void, Void>(edit: .remote { _ in })
        ).tested(as: form)
        await bucket.load()
        let next = Task { try await bucket.loadNext() }
        await page.started()
        try await bucket.edit()
        #expect(!bucket.pagination.isLoadingNextPage)
        await page.finish(2)
        await #expect(throws: CancellationError.self) { try await next.value }
        #expect(bucket.value == .available([1]))
        #expect(bucket.pagination.hasNextPage)
    }

    @Test("The next edit waits for the refresh and rolls back to its committed snapshot",
          arguments: BucketForm.allCases, [false, true])
    func rollbackAfterMutationRefresh(form: BucketForm, cancelCaller: Bool) async throws {
        struct CounterEdits: RemoteMutationSet {
            typealias Snapshot = Int
            let wait: Mutation<Void, Void>
            let increment: Mutation<Void, Void>
        }
        let source = OperationGate<Int>()
        let disk = OrderedDisk()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot { await source.wait() },
            mutations: CounterEdits(
                wait: .remote { _ in },
                increment: .update { value, _ in .available(value + 1) } remote: { _ in throw EditFailure.rejected }
            )
        ).tested(as: form)
        let first = Task { try await bucket.wait() }
        await source.started()
        if cancelCaller { first.cancel() }
        let mutation = Task { try await bucket.increment() }
        await Task.yield()
        #expect(bucket.isLoading)
        #expect(!bucket.isLoaded)
        await source.finish(2)
        if cancelCaller {
            await #expect(throws: CancellationError.self) { try await first.value }
        } else {
            _ = try await first.value
        }
        await #expect(throws: EditFailure.rejected) { try await mutation.value }
        #expect(bucket.value == .available(2))
        #expect(await disk.writes == [2, 3, 2])
    }

    @Test("An edit or reset ends the original load even if another refresh has finished",
          arguments: BucketForm.allCases, [false, true])
    func readReplacementBoundary(form: BucketForm, reset: Bool) async throws {
        let oldSource = OperationGate<Int>()
        let source = SessionSource(old: oldSource)
        let bucket = Bucket(
            Int.self, local: .inMemory(initialValue: .available(9)), remote: .snapshot { await source.load() },
            mutations: Replacement<Int>()
        ).tested(as: form)
        let old = Task { await bucket.load(using: .remote) }
        await oldSource.started()

        if reset {
            try await bucket.reset()
        } else {
            try await bucket.replace(12)
            #expect(bucket.value == .available(12))
        }
        await source.switchSession()
        await bucket.load(using: .remote)
        #expect(bucket.value == .available(2))

        await oldSource.finish(1)
        await old.value
        #expect(bucket.value == .available(2))
    }

    @Test("Reset prevents queued mutations from starting and lets an active endpoint finish",
          arguments: BucketForm.allCases)
    func resetDiscardsQueuedMutations(form: BucketForm) async throws {
        let endpoint = OperationGate<Void>()
        let (queued, requested) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(Int.self, remote: .snapshot { 1 }, mutations: RemoteEdits<Int, Bool, Void>(edit: .remote { queued in
            if queued {
                Issue.record("Reset should discard the queued mutation before its endpoint starts")
                return
            }
            await endpoint.wait()
            try Task.checkCancellation()
        })).tested(as: form)

        let running = Task { try await bucket.edit(false) }
        await endpoint.started()
        let load = Task {
            requested.yield(())
            await bucket.load()
        }
        var requests = queued.makeAsyncIterator()
        _ = await requests.next()
        let pending = Task {
            requested.yield(())
            return try await bucket.edit(true)
        }
        _ = await requests.next()

        try await bucket.reset()
        await load.value
        #expect(bucket.value == .unavailable)
        await #expect(throws: CancellationError.self) { try await pending.value }
        await endpoint.finish(())
        _ = try await running.value
    }

    @Test("Cancellation rolls back memory and disk", arguments: BucketForm.allCases)
    func cancellationRestoresState(form: BucketForm) async throws {
        let gate = OperationGate<Int>()
        let disk = OrderedDisk()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot { 9 },
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { _, value in .available(value) } remote: { _ in
                    _ = await gate.wait()
                    try Task.checkCancellation()
                    return .updated(.available(2))
                }
            )
        ).tested(as: form)
        await bucket.load()
        let mutation = Task {
            try await bucket.edit(4)
        }
        await gate.started()
        mutation.cancel()
        await gate.finish(0)
        await #expect(throws: CancellationError.self) { try await mutation.value }
        #expect(bucket.value == .available(9))
        #expect(bucket.error == nil)
        #expect(await disk.writes == [9, 4, 9])
    }

    @Test("Pagination waits for store reconciliation before capturing its base", arguments: BucketForm.allCases)
    func paginationWaitsForStore(form: BucketForm) async throws {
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
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { items, item in
                    var items = items
                    items.updateOrAppend(item)
                    return .available(items)
                } remote: { _ in
                    .updated(.available(.init(uniqueElements: [1, await gate.wait()], id: \Int.self)))
                }
            )
        ).tested(as: form)
        await bucket.load()
        let mutation = Task {
            try await bucket.edit(2)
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

    @Test("A queued mutation waits for cancelled mutation cleanup", arguments: BucketForm.allCases)
    func queuedMutationFollowsRollback(form: BucketForm) async throws {
        let gate = OperationGate<Void>()
        let disk = OrderedDisk()
        nonisolated enum Edit: Sendable { case first, second }
        var planned: [Edit] = []
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await disk.value } write: { await disk.write($0) },
            remote: .snapshot { 9 },
            mutations: RemoteEdits<Int, Edit, Void>(
                edit: .update { current, edit in
                    planned.append(edit)
                    if edit == .first { return .available(4) }
                    #expect(current == 9)
                    return .available(5)
                } remote: { edit in
                    if edit == .first {
                        await gate.wait()
                        try Task.checkCancellation()
                        return .updated(.available(4))
                    }
                    return .updated(.available(5))
                }
            )
        ).tested(as: form)
        await bucket.load()
        let first = Task {
            try await bucket.edit(.first)
        }
        await gate.started()
        let second = Task {
            try await bucket.edit(.second)
        }
        first.cancel()
        await gate.finish(())
        await #expect(throws: CancellationError.self) { try await first.value }
        _ = try await second.value
        #expect(bucket.value == .available(5))
        #expect(planned == [.first, .second])
        #expect(await disk.writes == [9, 4, 9, 5, 5])
    }

    @Test("Superseding a reset during a reserved write leaves the bucket cleared",
          arguments: BucketForm.allCases)
    func overlappingResets(form: BucketForm) async throws {
        let disk = OrderedDisk()
        let bucket = Bucket(
            Int.self,
            local: .read { .available(9) } write: { request in
                guard case .replace(let value) = request else { throw EditFailure.rejected }
                await disk.write(try value.get())
                return value
            },
            remote: .snapshot { 1 }
        ).tested(as: form)
        await bucket.load()
        let load = Task { await bucket.load(using: .remote) }
        await disk.writeGate.started()
        let first = Task { try await bucket.reset() }
        while bucket.isLoaded { await Task.yield() }
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let second = Task {
            requested.finish()
            try await bucket.reset()
        }
        for await _ in requests {}
        await disk.writeGate.finish(())
        await load.value
        await #expect(throws: CancellationError.self) { try await first.value }
        await #expect(throws: EditFailure.rejected) { try await second.value }
        #expect(bucket.value == .unavailable)
        #expect(bucket.error == nil)
        #expect(await disk.writes == [1])
    }

    @Test("Cancelling reset leaves storage and pagination cleared after the write commits", arguments: BucketForm.allCases)
    func cancelledResetClearsPagination(form: BucketForm) async throws {
        let disk = PageDisk()
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            local: LocalSource.paginatedFixture { await disk.value.map(indexedInts) } write: { await disk.write($0?.elements) },
            remote: .initial {
                Page(value: indexedInts([1]), next: 1)
            } next: { (_: Int) in Page(value: indexedInts([2]), next: Optional<Int>.none) }
        ).tested(as: form)
        await bucket.load()
        let reset = Task { try await bucket.reset() }
        await disk.resetGate.started()
        reset.cancel()
        await disk.resetGate.finish(())
        await #expect(throws: CancellationError.self) { try await reset.value }
        #expect(bucket.value == .unavailable)
        #expect(bucket.error == nil)
        #expect(!bucket.pagination.hasNextPage)
        #expect(await disk.writes == [[1], nil])
        await #expect(throws: ContinuumError.self) { try await bucket.loadNext() }
    }

    @Test("A remote load waits for a pending mutation", arguments: BucketForm.allCases)
    func refreshWaitsForMutation(form: BucketForm) async throws {
        let gate = OperationGate<Int>()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.testStore { 0 },
            remote: .snapshot { 9 },
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { _, value in .available(value) } remote: { _ in
                    .updated(.available(await gate.wait()))
                }
            )
        ).tested(as: form)
        await bucket.load()
        let mutation = Task {
            try await bucket.edit(4)
        }
        await gate.started()
        let refresh = Task { await bucket.load(using: .remote) }
        await Task.yield()
        await gate.finish(2)
        _ = try await mutation.value
        await refresh.value
        #expect(bucket.value == .available(9))
    }

    @Test("A partition retry preserves its failure until it settles",
          arguments: BucketForm.allCases, [false, true])
    func retryPreservesStreamFailure(form: BucketForm, retryFails: Bool) async throws {
        enum Failure: Error { case initial, retry }
        let gate = OperationGate<Result<Int, Failure>>()
        let bucket = Partitioned { (_: String) in
            Bucket(
                Int.self,
                remote: .snapshot { try await gate.wait().get() }
            ).tested(as: form)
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
        if case .unavailable = partition.value, partition.error as? Failure == .initial {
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

    @Test("A composition keeps the refresh error alongside its retained snapshot during a retry",
          arguments: BucketForm.allCases)
    func retryPreservesRefreshError(form: BucketForm) async throws {
        enum Failure: Error { case refresh }
        let gate = OperationGate<Result<Int, Failure>>()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.testStore { 1 },
            remote: .snapshot { try await gate.wait().get() }
        ).tested(as: form)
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
        if case .available(let value) = query.value {
            #expect(value == 1)
        } else {
            Issue.record("Expected the query to retain its snapshot during retry")
        }

        await gate.finish(.success(2))
        await retry.value
        #expect(query.error == nil)
        guard case .available(2) = query.value else {
            Issue.record("Expected the retry to publish the new snapshot")
            return
        }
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
