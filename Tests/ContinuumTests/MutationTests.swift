import Continuum
import Observation
import Testing

@Suite("Bucket mutations", .timeLimit(.minutes(1)))
struct MutationTests {
    @Test("A typed handler edits loaded snapshots and persists authoritative entries")
    func typedHandler() async throws {
        let service = CardService()
        let cards = Bucket(
            IdentifiedArrayOf<Card>.self,
            local: LocalSource.optionalFixture { [Card(id: 1, name: "Old"), Card(id: 2, name: "Other")] } write: {
                await service.persist($0?.elements)
            },
            remote: .snapshot { IdentifiedArrayOf<Card>() },
            mutate: { (operation: CardOperation) in
                switch operation {
                case let .rename(id, name):
                    return .update(id: id) { card in
                        Card(id: card.id, name: name)
                    } remote: {
                        .updated(await service.rename(id, to: name))
                    }
                case let .terminate(id):
                    return .update { .available($0.filter { $0.id != id }) } remote: {
                        try Task.checkCancellation()
                        await service.terminate(id)
                        return .acknowledged
                    }
                case .request:
                    return .remote { await service.request() }
                }
            }
        )

        try await cards.mutate(.rename(1, name: "Unloaded"))
        try await cards.mutate(.request)
        #expect(!cards.isLoaded)
        #expect(await service.events == [.rename(1, "Unloaded"), .request])

        try await cards.load()
        try await cards.mutate(.rename(1, name: "Travel"))
        try await cards.mutate(.terminate(2))
        try await cards.mutate(.request)

        let optimistic = Card(id: 1, name: "Travel")
        let confirmed = Card(id: 1, name: "TRAVEL")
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
            mutate: { (edit: IndexedEdit) in
                switch edit {
                case .optimistic:
                    .update(id: 2) { _ in replacement }
                case .confirmed:
                    .update(id: 2) { _ in temporary } remote: { .updated(replacement) }
                case .remoteFirst:
                    .remote(id: 2) { replacement } apply: { _, response in .update(response) }
                }
            }
        )

        try await cards.load()
        try await cards.mutate(edit)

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
            mutate: { (value: Int) in
                .update { _ in .available(value) } remote: {
                    .updated(.available(nil))
                }
            }
        )
        try await bucket.load()

        try await bucket.mutate(2)

        #expect(bucket.isLoaded)
        guard case .available(nil) = bucket.latest.value else {
            Issue.record("Expected the server's nil value as a successful snapshot")
            return
        }
    }

    @Test("Mutations keep a prior load failure visible")
    func preservesLoadError() async throws {
        let gate = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.testStore { 1 },
            remote: .snapshot { throw Failure.refresh },
            mutate: { (value: Int) in
                .update { _ in .available(value) } remote: {
                    if value == 2 { return .acknowledged }
                    await gate.wait()
                    throw Failure.edit
                }
            }
        )
        try await bucket.load()
        await #expect(throws: Failure.refresh) { try await bucket.load(using: .remote) }
        let composition = Composition { Input(bucket) } transform: { $0 }

        try await bucket.mutate(2)
        #expect(bucket.error as? Failure == .refresh)
        #expect(bucket.value == .available(2))

        let edit = Task { try await bucket.mutate(3) }
        await gate.started()
        #expect(bucket.value == .available(3))
        #expect(bucket.error as? Failure == .refresh)
        await gate.finish(())
        await #expect(throws: Failure.edit) { try await edit.value }

        #expect(bucket.value == .available(2))
        #expect(bucket.latest.error as? Failure == .refresh)
        #expect((composition.error as? CompositionError)?.errors.first as? Failure == .refresh)
    }

    @Test("An optimistic or confirmed clear emits one unavailable update with no error", arguments: [false, true])
    func mutationClearDropsLoadError(remoteFirst: Bool) async throws {
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(1)),
            remote: .snapshot { throw Failure.refresh },
            mutate: { (remoteFirst: Bool) in
                if remoteFirst {
                    return .remote {} apply: { _, _ in .update(.unavailable) }
                }
                return .update { _ in .unavailable }
            }
        )
        await #expect(throws: Failure.refresh) { try await bucket.load(using: .remote) }
        var updates = bucket.makeAsyncIterator()
        let before = try #require(await updates.next())
        #expect(before.value == .available(1))
        #expect(before.error as? Failure == .refresh)

        try await bucket.mutate(remoteFirst)
        #expect(bucket.latest.value == .unavailable)
        #expect(bucket.latest.error == nil)
        #expect(bucket.error == nil)
        let cleared = try #require(await updates.next())
        #expect(cleared.value == .unavailable)
        #expect(cleared.error == nil)

        // A subsequent load failure identifies the next update in the stream.
        await #expect(throws: Failure.refresh) { try await bucket.load(using: .remote) }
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
            mutate: { (reject: Bool) in
                .update { _ in .unavailable } remote: {
                    await gate.wait()
                    if reject { throw Failure.edit }
                    return .updated(.available(2))
                }
            }
        )
        await #expect(throws: Failure.refresh) { try await bucket.load(using: .remote) }

        let edit = Task { try await bucket.mutate(reject) }
        await gate.started()
        #expect(bucket.latest.value == .unavailable)
        #expect(bucket.error == nil)
        await gate.finish(())
        if reject {
            await #expect(throws: Failure.edit) { try await edit.value }
        } else {
            _ = try await edit.value
        }
        #expect(bucket.latest.value == .available(reject ? 1 : 2))
        #expect(bucket.latest.error as? Failure == .refresh)
        #expect(bucket.error as? Failure == .refresh)
        try await bucket.load(using: .local)
        #expect(bucket.latest.value == .available(reject ? 1 : 2))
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
            mutate: { (_: CardOperation) in
                if optimistic {
                    return .update { _ in .available(2) } remote: { .updated(.available(3)) }
                }
                return .remote { 3 } apply: { _, response in .update(.available(response)) }
            }
        )
        try await bucket.load()
        await #expect(throws: Failure.refresh) { try await bucket.load(using: .remote) }

        let mutation = Task { try await bucket.mutate(.request) }
        for await _ in writing {}
        #expect(bucket.value == .available(3))
        let (updates, observedUpdate) = AsyncStream<Void>.makeStream()
        withObservationTracking {
            _ = bucket.latest
        } onChange: {
            observedUpdate.yield(())
        }

        allowWriteToFinish.finish()
        switch (try await mutation.value, fails) {
        case (.completed, false):
            break
        case (.completedWithPersistenceFailure(let error), true):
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
            try await bucket.load()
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
            mutate: { (value: Availability<Int>) in
                .remote {
                    await store.setRejectWrites(true)
                    return value
                } apply: { _, response in
                    .update(response)
                }
            }
        )
        try await bucket.load()
        #expect(bucket.value == .available(1))

        guard case .completedWithPersistenceFailure(let error) = try await bucket.mutate(confirmed) else {
            Issue.record("Expected a confirmed write failure")
            return
        }
        #expect(error as? Failure == .persistence)
        try await bucket.load()
        #expect(bucket.value == confirmed)

        let composition = Composition { Input(bucket) } transform: { $0 }
        await composition.load(using: .local)
        #expect(await store.value == 1)
        #expect(bucket.value == confirmed)
        #expect(bucket.error == nil)
        if clear {
            guard case .unavailable = bucket.latest.value, bucket.latest.error == nil else {
                Issue.record("Expected the confirmed clear to remain published")
                return
            }
        }

        await #expect(throws: Failure.persistence) { try await bucket.reset() }
        try await bucket.load()
        #expect(bucket.value == confirmed)
        #expect(bucket.value == confirmed)

        await store.setRejectWrites(false)
        try await bucket.reset()
        #expect(await store.value == nil)
        try await store.write(4)
        try await bucket.load()
        #expect(bucket.value == .available(4))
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
            mutate: { (value: Int) in
                .remote { value } apply: { _, response in .update(.available(response)) }
            }
        )
        try await bucket.load()
        let edit = Task { try await bucket.mutate(2) }
        await gate.started()
        if cancelCaller { edit.cancel() }
        await gate.finish(())

        if cancelCaller {
            await #expect(throws: CancellationError.self) { try await edit.value }
        } else if case .completedWithPersistenceFailure(let error) = try await edit.value {
            #expect(error is CancellationError)
        } else {
            Issue.record("The server succeeded but the store cancelled its write")
        }
        try await bucket.load(using: .local)
        #expect(bucket.value == .available(2))
        #expect(bucket.error == nil)
    }

    @Test("Rollback preserves an unpersisted confirmation until a later write succeeds")
    func rollbackKeepsUnpersistedConfirmation() async throws {
        let store = ConfirmationStore()
        enum Edit: Sendable { case confirm, reject, increment }
        let bucket = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { await store.value } write: { try await store.write($0) },
            mutate: { (edit: Edit) in
                switch edit {
                case .confirm:
                    .update { _ in .available(2) } remote: {
                        await store.setRejectWrites(true)
                        return .updated(.available(3))
                    }
                case .reject:
                    .update { .available($0 + 1) } remote: { throw Failure.edit }
                case .increment:
                    .update { .available($0 + 1) }
                }
            }
        )
        try await bucket.load()
        let confirmation = try await bucket.mutate(.confirm)
        guard case .completedWithPersistenceFailure = confirmation else {
            Issue.record("Expected a confirmed write failure")
            return
        }
        try await bucket.load()
        #expect(bucket.value == .available(3))
        #expect(await store.value == 2)

        await store.setRejectWrites(false)
        await #expect(throws: Failure.edit) {
            try await bucket.mutate(.reject)
        }
        #expect(await store.value == 2)
        try await bucket.load()
        #expect(bucket.value == .available(3))

        try await bucket.mutate(.increment)
        #expect(await store.value == 4)
        try await store.write(5)
        try await bucket.load()
        #expect(bucket.value == .available(4))
        try await bucket.load(using: .local)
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
            mutate: { (_: Int) in
                .remote {
                    await store.setRejectWrites(true)
                    return 2
                } apply: { _, response in
                    .update(.available(response))
                }
            }
        )
        try await bucket.load(using: .local)
        guard case .completedWithPersistenceFailure = try await bucket.mutate(0) else {
            Issue.record("Expected a confirmed write failure")
            return
        }

        await store.setRejectWrites(false)
        let refresh = Task { try await bucket.load(using: policy) }
        for await _ in loading {}
        #expect(bucket.value == .available(2))
        #expect(await store.value == 1)
        allowLoadToFinish.finish()
        try await refresh.value
        #expect(bucket.value == .available(3))
        #expect(await store.value == 3)

        try await store.write(4)
        try await bucket.load(using: .local)
        #expect(bucket.value == .available(4))
        #expect(bucket.value == .available(4))
    }

    @Test("A failed operation preserves an earlier acknowledged edit")
    func rollbackKeepsAcknowledgedEdit() async throws {
        let bucket = Bucket(
            Int.self, local: LocalSource.testStore { 1 },
            mutate: { (value: Int) in
                .update { _ in .available(value) } remote: {
                    if value == 3 { throw Failure.edit }
                    return .acknowledged
                }
            }
        )
        try await bucket.load()

        try await bucket.mutate(2)
        await #expect(throws: Failure.edit) { try await bucket.mutate(3) }
        #expect(bucket.value == .available(2))
    }

    @Test("A no-change plan lets an active load publish and persist its result")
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
            mutate: { (_: CardOperation) in .noChange }
        )
        try await bucket.load()
        let load = Task { try await bucket.load(using: .remote) }
        for await _ in loading {}

        guard case .completed = try await bucket.mutate(.request) else {
            Issue.record("Expected a no-change plan to complete normally")
            return
        }
        #expect(bucket.isLoading)
        #expect(bucket.value == .available(1))

        allowLoadToFinish.finish()
        try await load.value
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
            mutate: { (clear: Bool) in
                .remote { await service.request() } apply: { _, _ in
                    clear ? .update(.unavailable) : .noChange
                }
            }
        )
        try await bucket.load()
        let (updates, observedUpdate) = AsyncStream<Void>.makeStream()
        withObservationTracking {
            _ = bucket.latest
        } onChange: {
            observedUpdate.yield(())
        }

        guard case .completed = try await bucket.mutate(false) else {
            Issue.record("Expected the remote request to complete without a local edit")
            return
        }
        #expect(bucket.value == .available([original]))
        #expect(await service.events == [.request])
        observedUpdate.finish()
        var iterator = updates.makeAsyncIterator()
        #expect(await iterator.next() == nil)

        try await bucket.mutate(true)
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
            mutate: { (clear: SnapshotClear) in
                switch clear {
                case .local:
                    .update { _ in .unavailable }
                case .acknowledged:
                    .update { _ in .unavailable } remote: { .acknowledged }
                case .remoteFirst:
                    .remote {} apply: { _, _ in .update(.unavailable) }
                }
            }
        )
        try await bucket.load(using: .remote)
        #expect(bucket.pagination.hasNextPage)

        try await bucket.mutate(clear)
        #expect(!bucket.isLoaded)
        #expect(!bucket.pagination.hasNextPage)

        try await bucket.load(using: .local)
        #expect(!bucket.isLoaded)
        #expect(!bucket.pagination.hasNextPage)
        await #expect(throws: ContinuumError.self) { try await bucket.loadNext() }

        try await bucket.load(using: .remote)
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
            mutate: { (reject: Bool) in
                .update { _ in .unavailable } remote: {
                    didStartRequest.finish()
                    for await _ in resume {}
                    if reject { throw Failure.edit }
                    return .updated(.available(.init(uniqueElements: [3], id: \Int.self)))
                }
            }
        )
        try await bucket.load()
        let mutation = Task { try await bucket.mutate(reject) }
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

    @Test("Each selected partition owns the handler and its snapshot")
    func partitionedHandler() async throws {
        let bucket = Partitioned { (partition: String) in
            Bucket(
                String.self,
                remote: .snapshot { partition },
                mutate: { (operation: LabelOperation) in
                    switch operation {
                    case let .append(suffix):
                        return .update { .available($0 + suffix) }
                    }
                }
            )
        }
        try await bucket["first"].load()
        try await bucket["second"].load()

        try await bucket["first"].mutate(.append("!"))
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
            mutate: { (operation: ConfirmedRename) in
                return .remote(id: operation.id) {
                    if operation.reject { throw Failure.edit }
                    if operation.wait {
                        didStartRequest.finish()
                        for await _ in resume {}
                    }
                    return "Confirmed"
                } apply: { card, name in
                    if operation.skip { return .noChange }
                    return .update(Card(id: card.id, name: name))
                }
            }
        )
        try await bucket.load()

        await #expect(throws: Failure.edit) {
            try await bucket.mutate(ConfirmedRename(id: 1, reject: true))
        }
        #expect(try bucket.value.get().elements == [original])
        #expect(await service.events.isEmpty)

        try await bucket.mutate(ConfirmedRename(id: 2))
        #expect(try bucket.value.get().elements == [original])
        #expect(await service.events.isEmpty)

        try await bucket.mutate(ConfirmedRename(id: 1, skip: true))
        #expect(try bucket.value.get().elements == [original])
        #expect(await service.events.isEmpty)

        try await bucket.mutate(ConfirmedRename(id: 1))
        let confirmed = Card(id: 1, name: "Confirmed")
        #expect(try bucket.value.get().elements == [confirmed])
        #expect(await service.events == [.persist([confirmed])])

        let mutation = Task { try await bucket.mutate(ConfirmedRename(id: 1, wait: true)) }
        for await _ in started {}
        #expect(try bucket.value.get().elements == [confirmed])
        #expect(await service.events == [.persist([confirmed])])
        try await bucket.reset()
        allowRequestToFinish.finish()
        guard case .completed = try await mutation.value else {
            Issue.record("Expected the remote request to complete after reset")
            return
        }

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

private nonisolated enum CardOperation: Sendable {
    case rename(Int, name: String)
    case terminate(Int)
    case request
}

private nonisolated enum LabelOperation: Sendable {
    case append(String)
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
