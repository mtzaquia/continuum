import Continuum
import Observation
import Testing

@Suite("Bucket mutations", .timeLimit(.minutes(1)))
struct MutationTests {
    @Test("Named mutations edit loaded snapshots and persist authoritative entries",
          arguments: BucketForm.allCases)
    func namedMutations(form: BucketForm) async throws {
        let service = CardService()
        let cards = Bucket(
            IdentifiedArrayOf<Card>.self,
            local: LocalSource.optionalFixture { [Card(id: 1, name: "Old"), Card(id: 2, name: "Other")] } write: {
                await service.persist($0?.elements)
            },
            remote: .unexpectedRefresh,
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
                }
            )
        ).tested(as: form)

        let unloaded = try await cards.mutations.rename(.init(id: 1, name: "Unloaded"))
        #expect(unloaded == Card(id: 1, name: "UNLOADED"))
        #expect(!cards.isLoaded)
        #expect(await service.events == [.rename(1, "Unloaded")])

        await cards.load()
        let renamed = try await cards.mutations.rename(.init(id: 1, name: "Travel"))
        try await cards.mutations.terminate(2)

        let optimistic = Card(id: 1, name: "Travel")
        let confirmed = Card(id: 1, name: "TRAVEL")
        #expect(renamed == confirmed)
        let sibling = Card(id: 2, name: "Other")
        #expect(try cards.value.get().elements == [confirmed])
        #expect(await service.events == [
            .rename(1, "Unloaded"),
            .persist([optimistic, sibling]),
            .rename(1, "Travel"),
            .persist([confirmed, sibling]),
            .persist([confirmed]),
            .terminate(2),
        ])
    }

    @Test("Indexed edits preserve the replacement position and persist the resulting order",
          arguments: BucketForm.allCases, combinations(IndexedEdit.allCases, [1, 4, 99]))
    func indexedReplacementOrder(form: BucketForm, pair: (IndexedEdit, Int)) async throws {
        let (edit, destination) = pair
        let service = CardService()
        let initial = [1, 2, 3, 4].map { Card(id: $0, name: "Original \($0)") }
        let temporary = Card(id: -2, name: "Temporary")
        let replacement = Card(id: destination, name: "Replacement")
        let cards = Bucket(
            IdentifiedArrayOf<Card>.self,
            local: LocalSource.optionalFixture { .init(uniqueElements: initial) } write: { await service.persist($0?.elements) },
            remote: .unexpectedRefresh,
            mutations: IndexedMutations(
                optimistic: .update(id: \.self) { _, _ in replacement },
                confirmed: .update(id: \.self) { _, _ in temporary } remote: { _ in
                    .updated(replacement, returning: replacement.id)
                }
            )
        ).tested(as: form)

        await cards.load()
        switch edit {
        case .optimistic: try await cards.mutations.optimistic(2)
        case .confirmed:
            let id = try await cards.mutations.confirmed(2)
            #expect(id == destination)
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

    @Test("A returned optional nil is an established snapshot", arguments: BucketForm.allCases)
    func optionalServerSnapshot(form: BucketForm) async throws {
        let bucket = Bucket(
            Int?.self, local: LocalSource.availabilityFixture { .available(1) },
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<Int?, Int, Availability<Int?>>(
                edit: .update { _, value in .available(value) } remote: { _ in
                    .updated(.available(nil))
                }
            )
        ).tested(as: form)
        await bucket.load()

        let result = try await bucket.mutations.edit(2)
        #expect(result == .available(nil))
        #expect(bucket.isLoaded)
        guard case .available(nil) = bucket.value else {
            Issue.record("Expected the server's nil value as a successful snapshot")
            return
        }
    }

    @Test("Reset revokes the optimistic edit without discarding a successful endpoint output",
          arguments: BucketForm.allCases)
    func optimisticOutputAfterReset(form: BucketForm) async throws {
        let endpoint = OperationGate<Int>()
        let bucket = Bucket(
            Int.self, local: .inMemory(initialValue: .available(1)),
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<Int, Int, String>(
                edit: .update { _, value in .available(value) } remote: { _ in
                    let confirmed = await endpoint.wait()
                    return .updated(.available(confirmed), returning: "receipt-\(confirmed)")
                }
            )
        ).tested(as: form)

        let edit = Task { try await bucket.mutations.edit(2) }
        await endpoint.started()
        #expect(bucket.value == .available(2))
        try await bucket.reset()
        await endpoint.finish(3)
        let receipt = try await edit.value
        #expect(receipt == "receipt-3")
        #expect(!bucket.isLoaded)
    }

    @Test("An absent entry skips the local edit and returns the endpoint's explicit output",
          arguments: BucketForm.allCases)
    func missingEntryOutput(form: BucketForm) async throws {
        let cards = Bucket(
            IdentifiedArrayOf<Card>.self, local: .inMemory(initialValue: .available([])),
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Int, String>(
                edit: .update(id: \.self) { card, _ in
                    Issue.record("The entry is missing")
                    return card
                } remote: { id in
                    .updated(Card(id: id, name: "Server"), returning: "receipt-\(id)")
                }
            )
        ).tested(as: form)
        let output = try await cards.mutations.edit(5)
        #expect(output == "receipt-5")
        #expect(try cards.value.get().isEmpty)
    }

    @Test("Optimistic edits keep a prior load failure visible", arguments: BucketForm.allCases)
    func preservesLoadError(form: BucketForm) async throws {
        let gate = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.testStore { 1 },
            remote: .snapshot { throw Failure.refresh },
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { _, value in .available(value) } remote: { value in
                    if value == 2 { return .acknowledged }
                    await gate.wait()
                    throw Failure.edit
                }
            )
        ).tested(as: form)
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

    @Test("A local clear emits one unavailable update with no error", arguments: BucketForm.allCases)
    func mutationClearDropsLoadError(form: BucketForm) async throws {
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot { throw Failure.refresh },
            mutations: TestEdits<Int, Void>(
                edit: .update { _, _ in .unavailable }
            )
        ).tested(as: form)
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
          arguments: BucketForm.allCases, [false, true])
    func optimisticClearRestoresLoadError(form: BucketForm, reject: Bool) async throws {
        let gate = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot { throw Failure.refresh },
            mutations: RemoteEdits<_, Bool, Void>(
                edit: .update { _, reject in .unavailable } remote: { reject in
                    await gate.wait()
                    if reject { throw Failure.edit }
                    return .updated(.available(2))
                }
            )
        ).tested(as: form)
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

    @Test("The confirmed value stays visible when its local write settles",
          arguments: BucketForm.allCases, [false, true])
    func confirmedWrite(form: BucketForm, fails: Bool) async throws {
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
            mutations: RemoteEdits<_, Void, Int>(
                edit: .update { _, _ in .available(2) } remote: { _ in
                    .updated(.available(3), returning: 3)
                }
            )
        ).tested(as: form)
        await bucket.load()
        await bucket.load(using: .remote)
        #expect(bucket.error as? Failure == .refresh)

        let mutation = Task { try await bucket.mutations.edit() }
        for await _ in writing {}
        #expect(bucket.value == .available(3))
        let (updates, observedUpdate) = AsyncStream<Void>.makeStream()
        withObservationTracking {
            _ = (bucket.value, bucket.error)
        } onChange: {
            observedUpdate.yield(())
        }

        allowWriteToFinish.finish()
        let output = try await mutation.value
        #expect(output == 3)
        #expect(bucket.value == .available(3))
        #expect(bucket.error as? Failure == .refresh)
        observedUpdate.finish()
        var updatesIterator = updates.makeAsyncIterator()
        #expect(await updatesIterator.next() == nil)

        recordedWrite.finish()
        var snapshots: [Int?] = []
        for await snapshot in writes { snapshots.append(snapshot) }
        #expect(snapshots == [2, 3])
        if fails {
            await bucket.load()
            #expect(bucket.value == .available(3))
            #expect(bucket.error as? Failure == .refresh)
        }
    }

    @Test("A failed confirmed write protects the edit or clear from local reads",
          arguments: BucketForm.allCases, [false, true])
    func failedConfirmationProtectsPublication(form: BucketForm, clear: Bool) async throws {
        let store = ConfirmationStore()
        let confirmed: Availability<Int> = clear ? .unavailable : .available(2)
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await store.value } write: { try await store.write($0) },
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Availability<Int>, Availability<Int>>(
                edit: .update { current, _ in .available(current) } remote: { value in
                    await store.setRejectWrites(true)
                    return .updated(value)
                }
            )
        ).tested(as: form)
        await bucket.load()
        #expect(bucket.value == .available(1))

        let output = try await bucket.mutations.edit(confirmed)
        #expect(output == confirmed)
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
        await bucket.load(using: .local)
        #expect(bucket.value == confirmed)

        await store.setRejectWrites(false)
        try await bucket.reset()
        #expect(await store.value == nil)
        try await store.write(4)
        await bucket.load()
        #expect(bucket.value == .available(4))
    }

    @Test("A cancelled store write after confirmation is distinct from cancelling the caller",
          arguments: BucketForm.allCases, [false, true])
    func cancelledConfirmedWrite(form: BucketForm, cancelCaller: Bool) async throws {
        let gate = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: .read { .available(1) } write: { write in
                guard case .replace(.available(2)) = write else { return write.cacheValue }
                await gate.wait()
                throw CancellationError()
            },
            remote: .snapshot { 3 },
            mutations: RemoteEdits<_, Int, Int>(
                edit: .update { current, _ in .available(current) } remote: { value in
                    .updated(.available(value), returning: value)
                }
            )
        ).tested(as: form)
        await bucket.load()
        let edit = Task { try await bucket.mutations.edit(2) }
        await gate.started()
        if cancelCaller { edit.cancel() }
        await gate.finish(())

        if cancelCaller {
            await #expect(throws: CancellationError.self) { try await edit.value }
        } else {
            #expect(try await edit.value == 2)
        }
        await bucket.load(using: .local)
        #expect(bucket.value == .available(2))
        #expect(bucket.error == nil)
        await bucket.load()
        #expect(bucket.value == .available(3))
    }

    @Test("Rollback preserves an unpersisted confirmation until a later write succeeds",
          arguments: BucketForm.allCases)
    func rollbackKeepsUnpersistedConfirmation(form: BucketForm) async throws {
        let store = ConfirmationStore()
        struct RollbackEdits: RemoteMutationSet {
            typealias Snapshot = Int
            let confirm: Mutation<Void, Void>
            let reject: Mutation<Void, Void>
            let increment: Mutation<Void, Void>
        }
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await store.value } write: { try await store.write($0) },
            remote: .snapshot { 6 },
            mutations: RollbackEdits(
                confirm: .update { _, _ in .available(2) } remote: { _ in
                    await store.setRejectWrites(true)
                    return .updated(.available(3))
                },
                reject: .update { value, _ in .available(value + 1) } remote: { _ in throw Failure.edit },
                increment: .update { value, _ in .available(value + 1) }
            )
        ).tested(as: form)
        await bucket.load()
        try await bucket.mutations.confirm()
        await bucket.load(using: .local)
        #expect(bucket.value == .available(3))
        #expect(await store.value == 2)

        await store.setRejectWrites(false)
        await #expect(throws: Failure.edit) {
            try await bucket.mutations.reject()
        }
        #expect(await store.value == 2)
        await bucket.load(using: .local)
        #expect(bucket.value == .available(3))

        try await bucket.mutations.increment()
        #expect(await store.value == 4)
        try await store.write(5)
        #expect(bucket.value == .available(4))
        await bucket.load(using: .local)
        #expect(bucket.value == .available(5))
        await bucket.load()
        #expect(bucket.value == .available(6))
    }

    @Test("A remote refresh keeps the confirmed edit visible until its snapshot is stored",
          arguments: BucketForm.allCases, [LoadPolicy.automatic, .remote])
    func remoteRefreshProtectsUnpersistedConfirmation(form: BucketForm, policy: LoadPolicy) async throws {
        let store = ConfirmationStore()
        let (loading, didStartLoad) = AsyncStream<Void>.makeStream()
        let (resume, allowLoadToFinish) = AsyncStream<Void>.makeStream()
        defer { allowLoadToFinish.finish() }

        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await store.value } write: { try await store.write($0) },
            remote: .snapshot {
                didStartLoad.finish()
                for await _ in resume {}
                return 3
            },
            mutations: RemoteEdits<_, Void, Int>(
                edit: .update { current, _ in .available(current) } remote: { _ in
                    await store.setRejectWrites(true)
                    return .updated(.available(2), returning: 2)
                }
            )
        ).tested(as: form)
        await bucket.load(using: .local)
        #expect(try await bucket.mutations.edit() == 2)
        #expect(bucket.error == nil)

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

    @Test("A failed operation preserves an earlier acknowledged edit", arguments: BucketForm.allCases)
    func rollbackKeepsAcknowledgedEdit(form: BucketForm) async throws {
        let bucket = Bucket(
            Int.self, local: LocalSource.testStore { 1 },
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { _, value in .available(value) } remote: { value in
                    if value == 3 { throw Failure.edit }
                    return .acknowledged
                }
            )
        ).tested(as: form)
        await bucket.load()

        try await bucket.mutations.edit(2)
        await #expect(throws: Failure.edit) { try await bucket.mutations.edit(3) }
        #expect(bucket.value == .available(2))
    }

    @Test("A no-change mutation lets an active load publish and persist its result",
          arguments: BucketForm.allCases)
    func noChangeKeepsActiveLoad(form: BucketForm) async throws {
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
        ).tested(as: form)
        await bucket.load()
        let load = Task { await bucket.load(using: .remote) }
        for await _ in loading {}

        try await bucket.mutations.edit()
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

    @Test("A remote mutation restarts pagination only after a successful refresh",
          arguments: BucketForm.allCases, [false, true])
    func remotePageRefresh(form: BucketForm, fails: Bool) async throws {
        actor Feed {
            var changed = false
            func submit() { changed = true }
        }
        let feed = Feed()
        let bucket = Bucket(
            [Int].self,
            remote: .initial {
                if await feed.changed {
                    if fails { throw Failure.refresh }
                    return Page(value: [10], next: 11)
                }
                return Page(value: [1], next: 2)
            } next: { cursor in
                Page(value: [cursor], next: cursor + 1)
            },
            mutations: RemoteEdits<_, Void, String>(
                edit: .remote { _ in
                    await feed.submit()
                    return "receipt"
                }
            )
        ).tested(as: form)
        await bucket.load()
        try await bucket.loadNext()
        #expect(bucket.value == .available([1, 2]))
        let output = try await bucket.mutations.edit()
        #expect(output == "receipt")
        #expect(bucket.error as? Failure == (fails ? .refresh : nil))
        #expect(bucket.value == .available(fails ? [1, 2] : [10]))
        try await bucket.loadNext()
        #expect(bucket.value == .available(fails ? [1, 2, 3] : [10, 11]))
    }

    @Test("A committed snapshot clear discards the pagination cursor",
          arguments: BucketForm.allCases, SnapshotClear.allCases)
    func clearDiscardsPagination(form: BucketForm, _ clear: SnapshotClear) async throws {
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            remote: .initial {
                Page(value: indexedInts([1]), next: 2)
            } next: { cursor in
                Page(value: indexedInts([cursor]), next: nil)
            },
            mutations: ClearEdits(
                local: .update { _, _ in .unavailable },
                acknowledged: .update { _, _ in .unavailable } remote: { _ in .acknowledged }
            )
        ).tested(as: form)
        await bucket.load(using: .remote)
        #expect(bucket.pagination.hasNextPage)

        switch clear {
        case .local: try await bucket.mutations.local()
        case .acknowledged: try await bucket.mutations.acknowledged()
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

    @Test("An optimistic clear can resume pagination on rollback or replacement",
          arguments: BucketForm.allCases, [false, true])
    func optimisticClearKeepsCursorIfSnapshotReturns(form: BucketForm, reject: Bool) async throws {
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
            mutations: RemoteEdits<_, Bool, Void>(
                edit: .update { _, reject in .unavailable } remote: { reject in
                    didStartRequest.finish()
                    for await _ in resume {}
                    if reject { throw Failure.edit }
                    return .updated(.available(.init(uniqueElements: [3], id: \Int.self)))
                }
            )
        ).tested(as: form)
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

    @Test("Each selected partition owns its mutations and snapshot", arguments: BucketForm.allCases)
    func partitionedMutations(form: BucketForm) async throws {
        let bucket = Partitioned { (partition: String) in
            Bucket(
                String.self,
                remote: .snapshot { partition },
                mutations: LabelMutations(append: .update { label, suffix in .available(label + suffix) })
            ).tested(as: form)
        }
        await bucket["first"].load()
        await bucket["second"].load()

        try await bucket["first"].mutations.append("!")
        #expect(bucket["first"].value == .available("first!"))
        #expect(bucket["second"].value == .available("second"))
    }

    @Test("Reset revokes a remote mutation during its endpoint or refresh",
          arguments: BucketForm.allCases, [false, true])
    func resetRemoteMutation(form: BucketForm, duringRefresh: Bool) async throws {
        let gate = OperationGate<Int>()
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot {
                guard duringRefresh else {
                    Issue.record("A revoked mutation started a refresh")
                    return 0
                }
                return await gate.wait()
            },
            mutations: RemoteEdits<_, Void, Int>(
                edit: .remote { _ in
                    if duringRefresh { return 42 }
                    return await gate.wait()
                }
            )
        ).tested(as: form)
        let mutation = Task { try await bucket.mutations.edit() }
        await gate.started()
        #expect(bucket.isLoading == duringRefresh)
        #expect(bucket.value == .available(1))
        try await bucket.reset()
        await gate.finish(42)
        let output = try await mutation.value
        #expect(output == 42)
        #expect(!bucket.isLoaded)
        #expect(bucket.error == nil)
    }

    fileprivate enum Failure: Error {
        case refresh
        case edit
        case persistence
    }

    enum IndexedEdit: CaseIterable, Sendable {
        case optimistic
        case confirmed
    }

    enum SnapshotClear: CaseIterable, Sendable {
        case local
        case acknowledged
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

private struct CardMutations: RemoteMutationSet {
    typealias Snapshot = IdentifiedArrayOf<Card>
    struct Rename: Sendable {
        let id: Int
        let name: String
    }
    let rename: Mutation<Rename, Card>
    let terminate: Mutation<Int, Void>
}

private struct LabelMutations: MutationSet {
    typealias Snapshot = String
    let append: Mutation<String, Void>
}

private struct IndexedMutations: RemoteMutationSet {
    typealias Snapshot = IdentifiedArrayOf<Card>
    let optimistic: Mutation<Int, Void>
    let confirmed: Mutation<Int, Card.ID>
}

private struct ClearEdits: RemoteMutationSet {
    typealias Snapshot = IdentifiedArray<Int, Int>
    let local: Mutation<Void, Void>
    let acknowledged: Mutation<Void, Void>
}

private actor CardService {
    enum Event: Equatable, Sendable {
        case persist([Card]?)
        case rename(Int, String)
        case terminate(Int)
    }

    private(set) var events: [Event] = []

    func persist(_ cards: [Card]?) { events.append(.persist(cards)) }

    func rename(_ id: Int, to name: String) -> Card {
        events.append(.rename(id, name))
        return Card(id: id, name: name.uppercased())
    }

    func terminate(_ id: Int) { events.append(.terminate(id)) }
}
