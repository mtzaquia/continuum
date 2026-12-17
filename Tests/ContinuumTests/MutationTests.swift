import Continuum
import Observation
import Testing

@Suite("Bucket mutations", .timeLimit(.minutes(1)))
struct MutationTests {
    @Test("Named mutations edit loaded snapshots and persist authoritative entries")
    func namedMutations() async throws {
        let service = CardService()
        let cards = Bucket(
            IdentifiedArrayOf<Card>.self,
            local: LocalSource.optionalFixture { [Card(id: 1, name: "Old"), Card(id: 2, name: "Other")] } write: {
                await service.persist($0?.elements)
            },
            remote: .snapshot { IdentifiedArrayOf<Card>() },
            mutations: CardMutations(
                rename: .update(id: \.id) { card, input in
                    Card(id: card.id, name: input.name)
                } remote: { input in
                    .updated(await service.rename(input.id, to: input.name))
                },
                terminate: .update { cards, id in
                    .available(cards.filter { $0.id != id })
                } remote: { id in
                    try Task.checkCancellation()
                    await service.terminate(id)
                    return .acknowledged
                },
                request: .remote { _ in await service.request() }
            )
        )

        let unloaded = try await cards.mutations.rename(.init(id: 1, name: "Unloaded"))
        #expect(unloaded.output == Card(id: 1, name: "UNLOADED"))
        #expect(unloaded.persistenceError == nil)
        try await cards.mutations.request()
        #expect(!cards.isLoaded)
        #expect(await service.events == [.rename(1, "Unloaded"), .request])

        await cards.load()
        let (renamed, error) = try await cards.mutations.rename(.init(id: 1, name: "Travel"))
        #expect(error == nil)
        try await cards.mutations.terminate(2)
        try await cards.mutations.request()

        let optimistic = Card(id: 1, name: "Travel")
        let confirmed = Card(id: 1, name: "TRAVEL")
        #expect(renamed == confirmed)
        let sibling = Card(id: 2, name: "Other")
        #expect(try cards.value.get().elements == [confirmed])
        #expect(await service.events == [
            .rename(1, "Unloaded"),
            .request,
            .persist([optimistic, sibling]),
            .rename(1, "Travel"),
            .persist([confirmed, sibling]),
            .persist([confirmed]),
            .terminate(2),
            .request,
        ])
    }

    @Test("Indexed edits preserve the replacement position and persist the resulting order",
          arguments: IndexedEdit.allCases, [1, 4, 99])
    func indexedReplacementOrder(edit: IndexedEdit, destination: Int) async throws {
        let service = CardService()
        let initial = [1, 2, 3, 4].map { Card(id: $0, name: "Original \($0)") }
        let temporary = Card(id: -2, name: "Temporary")
        let replacement = Card(id: destination, name: "Replacement")
        let cards = Bucket(
            IdentifiedArrayOf<Card>.self,
            local: LocalSource.optionalFixture { .init(uniqueElements: initial) } write: { await service.persist($0?.elements) },
            mutations: IndexedMutations(
                optimistic: .update(id: \.self) { _, _ in replacement },
                confirmed: .update(id: \.self) { _, _ in temporary } remote: { _ in
                    .updated(replacement, returning: replacement.id)
                },
                remoteFirst: .remote(id: \.self) { _ in replacement } apply: { card, id, response in
                    #expect(card.id == id)
                    return .update(response)
                }
            )
        )

        await cards.load()
        switch edit {
        case .optimistic: try await cards.mutations.optimistic(2)
        case .confirmed:
            let (id, error) = try await cards.mutations.confirmed(2)
            #expect(id == destination)
            #expect(error == nil)
        case .remoteFirst:
            let result = try await cards.mutations.remoteFirst(2)
            #expect(result.output == replacement)
        }

        let expectedIDs = destination == 99 ? [1, 99, 3, 4] : [1, 3, 4]
        #expect(try Array(cards.value.get().ids) == expectedIDs)
        #expect(cards[destination] == .available(replacement))
        let persistedIDs: [[Int]] = await service.events.compactMap { event in
            guard case .persist(let snapshot) = event else { return nil }
            return snapshot?.map(\.id)
        }
        #expect(persistedIDs == (edit == .confirmed ? [[1, -2, 3, 4], expectedIDs] : [expectedIDs]))
    }

    @Test("A returned optional nil is an established snapshot")
    func optionalServerSnapshot() async throws {
        let bucket = Bucket(
            Int?.self, local: LocalSource.availabilityFixture { .available(1) },
            mutations: RemoteEdits<_, Int, Availability<Int?>>(
                edit: .update { _, value in .available(value) } remote: { _ in
                    .updated(.available(nil))
                }
            )
        )
        await bucket.load()

        let result = try await bucket.mutations.edit(2)
        #expect(result.output == .available(nil))
        #expect(result.persistenceError == nil)
        #expect(bucket.isLoaded)
        guard case .available(nil) = bucket.value else {
            Issue.record("Expected the server's nil value as a successful snapshot")
            return
        }
    }

    @Test("Reset revokes the optimistic edit without discarding a successful endpoint output")
    func optimisticOutputAfterReset() async throws {
        let endpoint = OperationGate<Int>()
        let bucket = Bucket(
            Int.self, local: .inMemory(initialValue: .available(1)),
            mutations: RemoteEdits<Int, Int, String>(
                edit: .update { _, value in .available(value) } remote: { _ in
                    let confirmed = await endpoint.wait()
                    return .updated(.available(confirmed), returning: "receipt-\(confirmed)")
                }
            )
        )

        let edit = Task { try await bucket.mutations.edit(2) }
        await endpoint.started()
        #expect(bucket.value == .available(2))
        try await bucket.reset()
        await endpoint.finish(3)
        let (receipt, saveError) = try await edit.value
        #expect(receipt == "receipt-3")
        #expect(saveError == nil)
        #expect(!bucket.isLoaded)
    }

    @Test("An absent entry skips the local edit and returns the endpoint's explicit output")
    func missingEntryOutput() async throws {
        let cards = Bucket(
            IdentifiedArrayOf<Card>.self, local: .inMemory(initialValue: .available([])),
            mutations: RemoteEdits<_, Int, String>(
                edit: .update(id: \.self) { card, _ in
                    Issue.record("The entry is missing")
                    return card
                } remote: { id in
                    .updated(Card(id: id, name: "Server"), returning: "receipt-\(id)")
                }
            )
        )
        let (output, error) = try await cards.mutations.edit(5)
        #expect(output == "receipt-5")
        #expect(error == nil)
        #expect(try cards.value.get().isEmpty)
    }

    @Test("Mutations keep a prior load failure visible")
    func preservesLoadError() async throws {
        let gate = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.testStore { 1 },
            remote: .snapshot { throw Failure.refresh },
            mutations: TestEdits<_, Int>(
                edit: .update { _, value in .available(value) } remote: { value in
                    if value == 2 { return .acknowledged }
                    await gate.wait()
                    throw Failure.edit
                }
            )
        )
        await bucket.load()
        await bucket.load(using: .remote)
        #expect(bucket.error as? Failure == .refresh)
        let composition = Composition { Input(bucket) } transform: { $0 }

        try await bucket.mutations.edit(2)
        #expect(bucket.error as? Failure == .refresh)
        #expect(bucket.value == .available(2))

        let edit = Task { try await bucket.mutations.edit(3) }
        await gate.started()
        #expect(bucket.value == .available(3))
        #expect(bucket.error as? Failure == .refresh)
        await gate.finish(())
        await #expect(throws: Failure.edit) { try await edit.value }

        #expect(bucket.value == .available(2))
        #expect(bucket.error as? Failure == .refresh)
        #expect((composition.error as? CompositionError)?.errors.first as? Failure == .refresh)
    }

    @Test("An optimistic or confirmed clear emits one unavailable update with no error", arguments: [false, true])
    func mutationClearDropsLoadError(remoteFirst: Bool) async throws {
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot { throw Failure.refresh },
            mutations: TestEdits<Int, Void>(
                edit: remoteFirst
                    ? .remote { _ in } apply: { _, _, _ in .update(.unavailable) }
                    : .update { _, _ in .unavailable }
            )
        )
        await bucket.load(using: .remote)
        #expect(bucket.error as? Failure == .refresh)
        var updates = bucket.makeAsyncIterator()
        let before = try #require(await updates.next())
        #expect(before.value == .available(1))
        #expect(before.error as? Failure == .refresh)

        try await bucket.mutations.edit()
        #expect(bucket.value == .unavailable)
        #expect(bucket.error == nil)
        let cleared = try #require(await updates.next())
        #expect(cleared.value == .unavailable)
        #expect(cleared.error == nil)

        // A subsequent load failure identifies the next update in the stream.
        await bucket.load(using: .remote)
        #expect(bucket.error as? Failure == .refresh)
        let next = try #require(await updates.next())
        #expect(next.value == .unavailable)
        #expect(next.error as? Failure == .refresh)
    }

    @Test("An optimistic clear restores the prior load error on rollback or replacement",
          arguments: [false, true])
    func optimisticClearRestoresLoadError(reject: Bool) async throws {
        let gate = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot { throw Failure.refresh },
            mutations: TestEdits<_, Bool>(
                edit: .update { _, reject in .unavailable } remote: { reject in
                    await gate.wait()
                    if reject { throw Failure.edit }
                    return .updated(.available(2))
                }
            )
        )
        await bucket.load(using: .remote)
        #expect(bucket.error as? Failure == .refresh)

        let edit = Task { try await bucket.mutations.edit(reject) }
        await gate.started()
        #expect(bucket.value == .unavailable)
        #expect(bucket.error == nil)
        await gate.finish(())
        if reject {
            await #expect(throws: Failure.edit) { try await edit.value }
        } else {
            _ = try await edit.value
        }
        #expect(bucket.value == .available(reject ? 1 : 2))
        #expect(bucket.error as? Failure == .refresh)
        await bucket.load(using: .local)
        #expect(bucket.value == .available(reject ? 1 : 2))
    }

    @Test("The confirmed value stays visible when its local write settles", arguments: [false, true], [false, true])
    func confirmedWrite(fails: Bool, optimistic: Bool) async throws {
        let (writing, didStartWrite) = AsyncStream<Void>.makeStream()
        let (resume, allowWriteToFinish) = AsyncStream<Void>.makeStream()
        let (writes, recordedWrite) = AsyncStream<Int?>.makeStream()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { 1 } write: { value in
                recordedWrite.yield(value)
                guard value == 3 else { return }
                didStartWrite.finish()
                for await _ in resume {}
                if fails { throw Failure.persistence }
            },
            remote: .snapshot { throw Failure.refresh },
            mutations: ConfirmationEdits(
                optimistic: .update { _, _ in .available(2) } remote: { _ in
                    .updated(.available(3), returning: 3)
                },
                remoteFirst: .remote { _ in 3 } apply: { _, _, response in .update(.available(response)) }
            )
        )
        await bucket.load()
        await bucket.load(using: .remote)
        #expect(bucket.error as? Failure == .refresh)

        let mutation = Task {
            if optimistic { return try await bucket.mutations.optimistic() }
            return try await bucket.mutations.remoteFirst()
        }
        for await _ in writing {}
        #expect(bucket.value == .available(3))
        let (updates, observedUpdate) = AsyncStream<Void>.makeStream()
        withObservationTracking {
            _ = (bucket.value, bucket.error)
        } onChange: {
            observedUpdate.yield(())
        }

        allowWriteToFinish.finish()
        let (output, saveError) = try await mutation.value
        #expect(output == 3)
        switch (saveError, fails) {
        case (nil, false):
            break
        case (.some(let error), true):
            #expect(error as? Failure == .persistence)
        default:
            Issue.record("Expected the persistence outcome to match the confirmed write")
        }
        #expect(bucket.value == .available(3))
        #expect(bucket.error as? Failure == .refresh)
        observedUpdate.finish()
        var updatesIterator = updates.makeAsyncIterator()
        #expect(await updatesIterator.next() == nil)

        recordedWrite.finish()
        var snapshots: [Int?] = []
        for await snapshot in writes { snapshots.append(snapshot) }
        #expect(snapshots == (optimistic ? [2, 3] : [3]))
        if fails {
            await bucket.load()
            #expect(bucket.value == .available(3))
            #expect(bucket.error as? Failure == .refresh)
        }
    }

    @Test("A failed confirmed write protects the edit or clear from local reads", arguments: [false, true])
    func failedConfirmationProtectsPublication(clear: Bool) async throws {
        let store = ConfirmationStore()
        let confirmed: Availability<Int> = clear ? .unavailable : .available(2)
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await store.value } write: { try await store.write($0) },
            mutations: RemoteEdits<_, Availability<Int>, Availability<Int>>(
                edit: .remote { value in
                    await store.setRejectWrites(true)
                    return value
                } apply: { _, _, response in
                    .update(response)
                }
            )
        )
        await bucket.load()
        #expect(bucket.value == .available(1))

        guard let error = try await bucket.mutations.edit(confirmed).persistenceError else {
            Issue.record("Expected a confirmed write failure")
            return
        }
        #expect(error as? Failure == .persistence)
        await bucket.load()
        #expect(bucket.value == confirmed)

        let composition = Composition { Input(bucket) } transform: { $0 }
        await composition.load(using: .local)
        #expect(await store.value == 1)
        #expect(bucket.value == confirmed)
        #expect(bucket.error == nil)
        if clear {
            guard case .unavailable = bucket.value, bucket.error == nil else {
                Issue.record("Expected the confirmed clear to remain published")
                return
            }
        }

        await #expect(throws: Failure.persistence) { try await bucket.reset() }
        await bucket.load()
        #expect(bucket.value == confirmed)

        await store.setRejectWrites(false)
        try await bucket.reset()
        #expect(await store.value == nil)
        try await store.write(4)
        await bucket.load()
        #expect(bucket.value == .available(4))
    }

    @Test("A cancelled store write after confirmation is distinct from cancelling the caller",
          arguments: [false, true])
    func cancelledConfirmedWrite(cancelCaller: Bool) async throws {
        let gate = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: .read { .available(1) } write: { _ in
                await gate.wait()
                throw CancellationError()
            },
            mutations: RemoteEdits<_, Int, Int>(
                edit: .remote { value in value } apply: { _, _, response in .update(.available(response)) }
            )
        )
        await bucket.load()
        let edit = Task { try await bucket.mutations.edit(2) }
        await gate.started()
        if cancelCaller { edit.cancel() }
        await gate.finish(())

        if cancelCaller {
            await #expect(throws: CancellationError.self) { try await edit.value }
        } else if let error = try await edit.value.persistenceError {
            #expect(error is CancellationError)
        } else {
            Issue.record("The server succeeded but the store cancelled its write")
        }
        await bucket.load(using: .local)
        #expect(bucket.value == .available(2))
        #expect(bucket.error == nil)
    }

    @Test("Rollback preserves an unpersisted confirmation until a later write succeeds")
    func rollbackKeepsUnpersistedConfirmation() async throws {
        let store = ConfirmationStore()
        struct RollbackEdits: MutationSet {
            typealias Snapshot = Int
            let confirm: Mutation<Void, Void>
            let reject: Mutation<Void, Void>
            let increment: Mutation<Void, Void>
        }
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await store.value } write: { try await store.write($0) },
            mutations: RollbackEdits(
                confirm: .update { _, _ in .available(2) } remote: { _ in
                    await store.setRejectWrites(true)
                    return .updated(.available(3))
                },
                reject: .update { value, _ in .available(value + 1) } remote: { _ in throw Failure.edit },
                increment: .update { value, _ in .available(value + 1) }
            )
        )
        await bucket.load()
        let confirmation = try await bucket.mutations.confirm()
        guard confirmation.persistenceError != nil else {
            Issue.record("Expected a confirmed write failure")
            return
        }
        await bucket.load()
        #expect(bucket.value == .available(3))
        #expect(await store.value == 2)

        await store.setRejectWrites(false)
        await #expect(throws: Failure.edit) {
            try await bucket.mutations.reject()
        }
        #expect(await store.value == 2)
        await bucket.load()
        #expect(bucket.value == .available(3))

        try await bucket.mutations.increment()
        #expect(await store.value == 4)
        try await store.write(5)
        await bucket.load()
        #expect(bucket.value == .available(4))
        await bucket.load(using: .local)
        #expect(bucket.value == .available(5))
    }

    @Test("A remote refresh keeps the confirmed edit visible until its snapshot is stored",
          arguments: [LoadPolicy.automatic, .remote])
    func remoteRefreshProtectsUnpersistedConfirmation(policy: LoadPolicy) async throws {
        let store = ConfirmationStore()
        let (loading, didStartLoad) = AsyncStream<Void>.makeStream()
        let (resume, allowLoadToFinish) = AsyncStream<Void>.makeStream()
        defer { allowLoadToFinish.finish() }

        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await store.value } write: { try await store.write($0) },
            remote: .snapshot(staleAfter: .zero) {
                didStartLoad.finish()
                for await _ in resume {}
                return 3
            },
            mutations: RemoteEdits<_, Void, Int>(
                edit: .remote { _ in
                    await store.setRejectWrites(true)
                    return 2
                } apply: { _, _, response in
                    .update(.available(response))
                }
            )
        )
        await bucket.load(using: .local)
        guard try await bucket.mutations.edit().persistenceError != nil else {
            Issue.record("Expected a confirmed write failure")
            return
        }

        await store.setRejectWrites(false)
        let refresh = Task { await bucket.load(using: policy) }
        for await _ in loading {}
        #expect(bucket.value == .available(2))
        #expect(await store.value == 1)
        allowLoadToFinish.finish()
        await refresh.value
        #expect(bucket.value == .available(3))
        #expect(await store.value == 3)

        try await store.write(4)
        await bucket.load(using: .local)
        #expect(bucket.value == .available(4))
    }

    @Test("A failed operation preserves an earlier acknowledged edit")
    func rollbackKeepsAcknowledgedEdit() async throws {
        let bucket = Bucket(
            Int.self, local: LocalSource.testStore { 1 },
            mutations: TestEdits<_, Int>(
                edit: .update { _, value in .available(value) } remote: { value in
                    if value == 3 { throw Failure.edit }
                    return .acknowledged
                }
            )
        )
        await bucket.load()

        try await bucket.mutations.edit(2)
        await #expect(throws: Failure.edit) { try await bucket.mutations.edit(3) }
        #expect(bucket.value == .available(2))
    }

    @Test("A no-change mutation lets an active load publish and persist its result")
    func noChangeKeepsActiveLoad() async throws {
        let (loading, didStartLoad) = AsyncStream<Void>.makeStream()
        let (resume, allowLoadToFinish) = AsyncStream<Void>.makeStream()
        let (writes, recordedWrite) = AsyncStream<Int?>.makeStream()
        defer { allowLoadToFinish.finish() }

        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { 1 } write: { recordedWrite.yield($0) },
            remote: .snapshot {
                didStartLoad.finish()
                for await _ in resume {}
                return 2
            },
            mutations: TestEdits<Int, Void>(edit: .noChange)
        )
        await bucket.load()
        let load = Task { await bucket.load(using: .remote) }
        for await _ in loading {}

        guard try await bucket.mutations.edit().persistenceError == nil else {
            Issue.record("Expected a no-change mutation to complete normally")
            return
        }
        #expect(bucket.isLoading)
        #expect(bucket.value == .available(1))

        allowLoadToFinish.finish()
        await load.value
        #expect(bucket.value == .available(2))
        recordedWrite.finish()
        var snapshots: [Int?] = []
        for await snapshot in writes { snapshots.append(snapshot) }
        #expect(snapshots == [2])
    }

    @Test("A remote response can skip a snapshot edit or explicitly clear it")
    func skipOrClearSnapshot() async throws {
        let service = CardService()
        let original = Card(id: 1, name: "Original")
        let bucket = Bucket(
            [Card].self,
            local: LocalSource.optionalFixture { [original] } write: { await service.persist($0) },
            mutations: TestEdits<[Card], Bool>(
                edit: .remote { _ in
                    await service.request()
                } apply: { _, clear, _ in
                    clear ? .update(.unavailable) : .noChange
                }
            )
        )
        await bucket.load()
        let (updates, observedUpdate) = AsyncStream<Void>.makeStream()
        withObservationTracking {
            _ = (bucket.value, bucket.error)
        } onChange: {
            observedUpdate.yield(())
        }

        guard try await bucket.mutations.edit(false).persistenceError == nil else {
            Issue.record("Expected the remote request to complete without a local edit")
            return
        }
        #expect(bucket.value == .available([original]))
        #expect(await service.events == [.request])
        observedUpdate.finish()
        var iterator = updates.makeAsyncIterator()
        #expect(await iterator.next() == nil)

        try await bucket.mutations.edit(true)
        #expect(!bucket.isLoaded)
        #expect(await service.events == [.request, .request, .persist(nil)])
    }

    @Test("A committed snapshot clear discards the pagination cursor", arguments: SnapshotClear.allCases)
    func clearDiscardsPagination(_ clear: SnapshotClear) async throws {
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            remote: .initial {
                Page(value: indexedInts([1]), next: 2)
            } next: { cursor in
                Page(value: indexedInts([cursor]), next: nil)
            },
            mutations: ClearEdits(
                local: .update { _, _ in .unavailable },
                acknowledged: .update { _, _ in .unavailable } remote: { _ in .acknowledged },
                remoteFirst: .remote { _ in } apply: { _, _, _ in .update(.unavailable) }
            )
        )
        await bucket.load(using: .remote)
        #expect(bucket.pagination.hasNextPage)

        switch clear {
        case .local: try await bucket.mutations.local()
        case .acknowledged: try await bucket.mutations.acknowledged()
        case .remoteFirst: try await bucket.mutations.remoteFirst()
        }
        #expect(!bucket.isLoaded)
        #expect(!bucket.pagination.hasNextPage)

        await bucket.load(using: .local)
        #expect(!bucket.isLoaded)
        #expect(!bucket.pagination.hasNextPage)
        await #expect(throws: ContinuumError.self) { try await bucket.loadNext() }

        await bucket.load(using: .remote)
        try await bucket.loadNext()
        #expect(try bucket.value.get().elements == [1, 2])
    }

    @Test("An optimistic clear can resume pagination on rollback or replacement", arguments: [false, true])
    func optimisticClearKeepsCursorIfSnapshotReturns(reject: Bool) async throws {
        let (started, didStartRequest) = AsyncStream<Void>.makeStream()
        let (resume, allowRequestToFinish) = AsyncStream<Void>.makeStream()
        defer { allowRequestToFinish.finish() }

        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            remote: .initial {
                Page(value: indexedInts([1]), next: 2)
            } next: { cursor in
                Page(value: indexedInts([cursor]), next: nil)
            },
            mutations: TestEdits<_, Bool>(
                edit: .update { _, reject in .unavailable } remote: { reject in
                    didStartRequest.finish()
                    for await _ in resume {}
                    if reject { throw Failure.edit }
                    return .updated(.available(.init(uniqueElements: [3], id: \Int.self)))
                }
            )
        )
        await bucket.load()
        let mutation = Task { try await bucket.mutations.edit(reject) }
        for await _ in started {}
        #expect(!bucket.isLoaded)
        #expect(!bucket.pagination.hasNextPage)
        allowRequestToFinish.finish()

        if reject {
            await #expect(throws: Failure.edit) { try await mutation.value }
        } else {
            _ = try await mutation.value
        }
        #expect(bucket.pagination.hasNextPage)
        try await bucket.loadNext()
        #expect(try bucket.value.get().elements == [reject ? 1 : 3, 2])
    }

    @Test("Each selected partition owns its mutations and snapshot")
    func partitionedMutations() async throws {
        let bucket = Partitioned { (partition: String) in
            Bucket(
                String.self,
                remote: .snapshot { partition },
                mutations: LabelMutations(append: .update { label, suffix in .available(label + suffix) })
            )
        }
        await bucket["first"].load()
        await bucket["second"].load()

        try await bucket["first"].mutations.append("!")
        #expect(bucket["first"].value == .available("first!"))
        #expect(bucket["second"].value == .available("second"))
    }

    @Test("Remote-first entry edits apply only a successful response owned by the bucket")
    func remoteFirstEntry() async throws {
        let service = CardService()
        let (started, didStartRequest) = AsyncStream<Void>.makeStream()
        let (resume, allowRequestToFinish) = AsyncStream<Void>.makeStream()
        let original = Card(id: 1, name: "Original")
        let bucket = Bucket(
            IdentifiedArrayOf<Card>.self,
            local: LocalSource.optionalFixture { [original] } write: { await service.persist($0?.elements) },
            mutations: RemoteEdits<IdentifiedArrayOf<Card>, ConfirmedRename, String>(
                edit: .remote(id: \.id) { operation in
                    if operation.reject { throw Failure.edit }
                    if operation.wait {
                        didStartRequest.finish()
                        for await _ in resume {}
                    }
                    return "Confirmed"
                } apply: { card, operation, name in
                    if operation.skip { return .noChange }
                    return .update(Card(id: card.id, name: name))
                }
            )
        )
        await bucket.load()

        await #expect(throws: Failure.edit) {
            try await bucket.mutations.edit(ConfirmedRename(id: 1, reject: true))
        }
        #expect(try bucket.value.get().elements == [original])
        #expect(await service.events.isEmpty)

        let missing = try await bucket.mutations.edit(ConfirmedRename(id: 2))
        #expect(missing.output == "Confirmed")
        #expect(try bucket.value.get().elements == [original])
        #expect(await service.events.isEmpty)

        let skipped = try await bucket.mutations.edit(ConfirmedRename(id: 1, skip: true))
        #expect(skipped.output == "Confirmed")
        #expect(try bucket.value.get().elements == [original])
        #expect(await service.events.isEmpty)

        try await bucket.mutations.edit(ConfirmedRename(id: 1))
        let confirmed = Card(id: 1, name: "Confirmed")
        #expect(try bucket.value.get().elements == [confirmed])
        #expect(await service.events == [.persist([confirmed])])

        let mutation = Task { try await bucket.mutations.edit(ConfirmedRename(id: 1, wait: true)) }
        for await _ in started {}
        #expect(try bucket.value.get().elements == [confirmed])
        #expect(await service.events == [.persist([confirmed])])
        try await bucket.reset()
        allowRequestToFinish.finish()
        let (output, error) = try await mutation.value
        #expect(output == "Confirmed")
        #expect(error == nil)

        #expect(!bucket.isLoaded)
        #expect(await service.events == [.persist([confirmed]), .persist(nil)])
    }

    fileprivate enum Failure: Error {
        case refresh
        case edit
        case persistence
    }

    enum IndexedEdit: CaseIterable, Sendable {
        case optimistic
        case confirmed
        case remoteFirst
    }

    enum SnapshotClear: CaseIterable, Sendable {
        case local
        case acknowledged
        case remoteFirst
    }
}

private actor ConfirmationStore {
    private(set) var value: Int? = 1
    private var rejectWrites = false

    func setRejectWrites(_ rejectWrites: Bool) {
        self.rejectWrites = rejectWrites
    }

    func write(_ value: Int?) throws {
        if rejectWrites { throw MutationTests.Failure.persistence }
        self.value = value
    }
}

private nonisolated struct Card: Identifiable, Equatable, Sendable {
    let id: Int
    let name: String
}

private struct CardMutations: MutationSet {
    typealias Snapshot = IdentifiedArrayOf<Card>
    struct Rename: Sendable {
        let id: Int
        let name: String
    }
    let rename: Mutation<Rename, Card>
    let terminate: Mutation<Int, Void>
    let request: Mutation<Void, Void>
}

private struct LabelMutations: MutationSet {
    typealias Snapshot = String
    let append: Mutation<String, Void>
}

private struct IndexedMutations: MutationSet {
    typealias Snapshot = IdentifiedArrayOf<Card>
    let optimistic: Mutation<Int, Void>
    let confirmed: Mutation<Int, Card.ID>
    let remoteFirst: Mutation<Int, Card>
}

private struct ConfirmationEdits: MutationSet {
    typealias Snapshot = Int
    let optimistic: Mutation<Void, Int>
    let remoteFirst: Mutation<Void, Int>
}

private struct ClearEdits: MutationSet {
    typealias Snapshot = IdentifiedArray<Int, Int>
    let local: Mutation<Void, Void>
    let acknowledged: Mutation<Void, Void>
    let remoteFirst: Mutation<Void, Void>
}

private nonisolated struct ConfirmedRename: Sendable {
    let id: Int
    var reject = false
    var wait = false
    var skip = false
}

private actor CardService {
    enum Event: Equatable, Sendable {
        case persist([Card]?)
        case rename(Int, String)
        case terminate(Int)
        case request
    }

    private(set) var events: [Event] = []

    func persist(_ cards: [Card]?) { events.append(.persist(cards)) }

    func rename(_ id: Int, to name: String) -> Card {
        events.append(.rename(id, name))
        return Card(id: id, name: name.uppercased())
    }

    func terminate(_ id: Int) { events.append(.terminate(id)) }

    func request() { events.append(.request) }
}
