import Continuum
import Foundation
import Observation
import Testing

@Suite("Data buckets")
struct BucketTests {
    private typealias Labels = IdentifiedArrayOf<Label>

    nonisolated private struct Label: Identifiable, Equatable, Sendable {
        let id: Int
        let text: String
    }

    nonisolated private struct Run: Equatable, Identifiable, Sendable {
        let id: Int
        let status: String
    }

    nonisolated private struct Subscription: Equatable, Sendable {
        let plan: String
        var runs: [Run]
    }

    nonisolated private enum Purpose: Hashable, Sendable {
        case buy
        case sell
    }

    @Test("A singleton bucket stores and removes its value")
    func singletonMemory() async throws {
        let count = ValueBucket(Int.self, local: LocalSource.testStore { 0 }, mutate: writeValue)

        #expect(count.value == .unavailable)
        #expect(count.isLoaded == false)

        try await count.load()
        try await count.mutate(.available(3))

        #expect(count.value == .available(3))
        #expect(count.isLoaded)

        try await count.mutate(.unavailable)

        #expect(count.value == .unavailable)
        #expect(count.isLoaded == false)
    }

    @Test("A stored value participates in observation tracking")
    func observation() async throws {
        let count = ValueBucket(Int.self, local: LocalSource.testStore { 0 }, mutate: writeValue)
        try await count.load()

        try await confirmation { changed in
            withObservationTracking {
                _ = count.value
            } onChange: {
                changed()
            }

            try await count.mutate(.available(1))
        }
    }

    @Test("Updates emit an established snapshot immediately")
    func updatesEmitEstablishedSnapshot() async throws {
        let expected = Label(id: 1, text: "one")
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [expected] })
        try await labels.load()
        var updates = labels.makeAsyncIterator()

        guard case .available(let snapshot)? = (await updates.next())?.value else {
            Issue.record("Expected the established snapshot")
            return
        }
        #expect(snapshot == [expected])
    }

    @Test("Updates emit reset while the bucket remains unavailable")
    func updatesEmitReset() async throws {
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [Label(id: 1, text: "before")] })
        try await labels.load()
        var updates = labels.makeAsyncIterator()
        _ = await updates.next()

        try await labels.reset()

        guard let update = await updates.next(), case .unavailable = update.value, update.error == nil else {
            Issue.record("Expected reset")
            return
        }
    }

    @Test("An indexed subscript returns the model")
    func indexedSubscript() async throws {
        let label = Label(id: 7, text: "seven")
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [label] })

        try await labels.load()

        #expect(labels[7] == .available(label))
        #expect(try labels.value.get()[id: 7] == label)
    }

    @Test("Removing the final indexed value emits loaded empty")
    func indexedRemovalRemainsAvailable() async throws {
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [Label(id: 1, text: "one")] }, mutate: editItems)
        try await labels.load()
        var updates = labels.makeAsyncIterator()
        _ = await updates.next()

        try await labels.mutate(.delete(1))

        #expect(labels.isLoaded)
        #expect(labels.value == .available([]))
        guard case .available(let snapshot)? = (await updates.next())?.value else {
            Issue.record("Expected a successful empty snapshot")
            return
        }
        #expect(snapshot.isEmpty)
    }

    @Test("The snapshot type provides context for the remote source")
    func singletonRemoteSourceInference() async throws {
        let count = ValueBucket(Int.self, remote: RemoteSource { 42 })

        try await count.load()
        let value = count.value

        #expect(value == .available(42))
        #expect(count.value == .available(42))
        #expect(count.isLoaded)
    }

    @Test("An indexed source loads the complete snapshot atomically")
    func indexedRemoteSourceInference() async throws {
        let labels = Bucket(
            Labels.self,
            remote: RemoteSource {
                [
                    Label(id: 2, text: "two"),
                    Label(id: 1, text: "one"),
                ]
            }
        )

        try await labels.load()
        let snapshot = publishedSnapshot(of: labels.latest)

        #expect(snapshot?.map(\.id) == [2, 1])
        #expect(try labels.value.get().ids == [2, 1])
        #expect(labels[1].map(\.text) == .available("one"))
        #expect(labels.isLoaded)
    }

    @Test("The partition initializer establishes independent snapshots")
    func partitionedSnapshots() async throws {
        let requested = PartitionCounter<Purpose>()
        let labels = Partitioned { (purpose: Purpose) in
            Bucket(
                Labels.self,
                remote: RemoteSource {
                    await requested.increment(purpose)
                    switch purpose {
                    case .buy:
                        return [Label(id: 1, text: "buy")]
                    case .sell:
                        return [Label(id: 2, text: "sell")]
                    }
                }
            )
        }

        let buying = labels[.buy]
        let selling = labels[.sell]

        #expect(buying === labels[.buy])
        #expect(buying.isLoaded == false)
        #expect(selling.isLoaded == false)

        try await buying.load()

        #expect(buying.isLoaded)
        #expect(buying[1].map(\.text) == .available("buy"))
        #expect(selling.isLoaded == false)
        #expect(selling.value == .unavailable)

        try await selling.load()

        #expect(selling.isLoaded)
        #expect(selling[2].map(\.text) == .available("sell"))
        #expect(await requested.value(for: .buy) == 1)
        #expect(await requested.value(for: .sell) == 1)
    }

    @Test("Update streams are scoped to a partition lifetime")
    func partitionedUpdates() async throws {
        let labels = Partitioned { (_: Purpose) in
            Bucket(
                Labels.self,
                local: LocalSource.testStore { [Label(id: 1, text: "buy")] }
            )
        }
        let buying = labels[.buy]
        let selling = labels[.sell]
        var buyingUpdates = buying.makeAsyncIterator()

        #expect(buying === labels[.buy])

        try await buying.load()
        _ = await buyingUpdates.next()
        try await buying.reset()

        guard let update = await buyingUpdates.next(), case .unavailable = update.value, update.error == nil else {
            Issue.record("Expected the selected partition to reset")
            return
        }
        #expect(selling.isLoaded == false)
    }

    @Test("A composition combines buckets and selected partitions")
    func combinedUpdates() async throws {
        let count = ValueBucket(Int.self, local: LocalSource.testStore { 2 })
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [Label(id: 1, text: "one")] })
        let subscriptions = Partitioned { (_: Purpose) in
            ValueBucket(
                Subscription.self,
                local: LocalSource.testStore { Subscription(plan: "plus", runs: []) }
            )
        }
        let subscription = subscriptions[.buy]
        let composition = Composition {
            Input(count)
            Input(labels)
            Input(subscription)
        } transform: { count, labels, subscription in
            "\(count):\(labels.count):\(subscription.plan)"
        }
        var updates = composition.makeAsyncIterator()

        try await count.load()
        try await labels.load()
        try await subscription.load()

        guard case .available(let value)? = (await updates.next())?.value else {
            Issue.record("Expected the combined value")
            return
        }
        #expect(value == "2:1:plus")

        try await labels.reset()

        guard let update = await updates.next(), case .unavailable = update.value, update.error == nil else {
            Issue.record("Expected the combined stream to reset")
            return
        }
    }

    @Test("A refresh does not republish the established snapshot")
    func updatesIgnoreRefreshBookkeeping() async throws {
        let gate = SnapshotGate<Labels>()
        let labels = Bucket(
            Labels.self,
            remote: RemoteSource {
                await gate.load()
            }
        )

        let initialLoad = Task {
            try await labels.load(using: .remote)
        }
        await gate.waitForLoads(1)
        await gate.complete(
            load: 1,
            with: [Label(id: 1, text: "before")]
        )
        _ = try await initialLoad.value

        var updates = labels.makeAsyncIterator()
        _ = await updates.next()

        let refresh = Task {
            try await labels.load(using: .remote)
        }
        await gate.waitForLoads(2)
        await gate.complete(
            load: 2,
            with: [Label(id: 2, text: "after")]
        )
        _ = try await refresh.value

        guard case .available(let snapshot)? = (await updates.next())?.value else {
            Issue.record("Expected the refreshed snapshot")
            return
        }
        #expect(snapshot.map(\.text) == ["after"])
    }

    @Test("A loaded empty partition does not load another partition")
    func partitionedEmptyState() async throws {
        let labels = Partitioned { (_: Purpose) in
            Bucket(
                Labels.self,
                remote: RemoteSource { [] }
            )
        }

        try await labels[.buy].load()

        #expect(labels[.buy].isLoaded)
        #expect(labels[.buy].value == .available([]))
        #expect(labels[.sell].isLoaded == false)
        #expect(labels[.sell].value == .unavailable)
    }

    @Test("Partition mutations remain scoped to the selected list")
    func partitionedMutations() async throws {
        let labels = Partitioned { (_: Purpose) in
            Bucket(
                Labels.self,
                local: LocalSource.testStore { [] },
                mutate: editItems
            )
        }

        try await labels[.buy].load()
        try await labels[.sell].load()
        try await labels[.buy].mutate(.put(Label(id: 1, text: "buy")))
        try await labels[.sell].mutate(.put(Label(id: 1, text: "sell")))

        #expect(labels[.buy][1].map(\.text) == .available("buy"))
        #expect(labels[.sell][1].map(\.text) == .available("sell"))

        try await labels[.buy].mutate(.delete(1))

        #expect(labels[.buy].isLoaded)
        #expect(labels[.buy].value == .available([]))
        #expect(labels[.sell][1].map(\.text) == .available("sell"))
    }

    @Test("Loads coalesce within a partition but not across partitions")
    func partitionedCoalescing() async throws {
        let counter = PartitionCounter<Purpose>()
        let labels = Partitioned { (purpose: Purpose) in
            Bucket(
                Labels.self,
                remote: RemoteSource {
                    await counter.increment(purpose)
                    try await Task.sleep(for: .milliseconds(20))
                    return [Label(id: purpose == .buy ? 1 : 2, text: "loaded")]
                }
            )
        }

        async let firstBuy = labels[.buy].load()
        async let secondBuy = labels[.buy].load()
        async let sell = labels[.sell].load()
        _ = try await (firstBuy, secondBuy, sell)

        #expect(await counter.value(for: .buy) == 1)
        #expect(await counter.value(for: .sell) == 1)
    }

    @Test("A selected partition participates in observation tracking")
    func partitionObservation() async throws {
        let labels = Partitioned { (_: Purpose) in
            Bucket(
                Labels.self,
                local: LocalSource.testStore { [] },
                mutate: editItems
            )
        }
        let buying = labels[.buy]
        try await buying.load()

        try await confirmation { changed in
            withObservationTracking {
                _ = buying.value
            } onChange: {
                changed()
            }

            try await buying.mutate(.put(Label(id: 1, text: "buy")))
        }
    }

    @Test("Mutations persist normalized atomic snapshots")
    func mutationPersistence() async throws {
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                []
            } persist: { snapshot in
                await writes.record(snapshot)
            },
            mutate: editItems
        )
        try await labels.load()

        try await labels.mutate(.put(Label(id: 1, text: "one")))
        try await labels.mutate(.put(Label(id: 2, text: "two")))
        try await labels.mutate(.delete(1))
        try await labels.mutate(.delete(2))

        let snapshots = await writes.snapshots
        #expect(snapshots.count == 4)
        #expect(snapshots[0]?.map(\.id) == [1])
        #expect(snapshots[1]?.map(\.id) == [1, 2])
        #expect(snapshots[2]?.map(\.id) == [2])
        #expect(snapshots[3]?.isEmpty == true)
        #expect(labels.isLoaded)
        #expect(labels.value == .available([]))
    }

    @Test("Remote mutations publish locally before remote reconciliation")
    func remoteMutations() async throws {
        let calls = StringRecorder()
        let writes = SnapshotRecorder<Labels>()
        let remoteStores = SnapshotRecorder<Label>()
        let submitted = Label(id: 1, text: "draft")
        let authoritative = Label(id: 1, text: "published")
        enum Edit: Sendable { case save, remove }
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                []
            } persist: { snapshot in
                await calls.record("local")
                await writes.record(snapshot)
            },
            remote: RemoteSource { Labels() },
            mutate: { (edit: Edit) in
                switch edit {
                case .save:
                    .update { _ in .available([submitted]) } remote: {
                        await remoteStores.record(submitted)
                        await calls.record("remote store")
                        return .updated(.available([authoritative]))
                    }
                case .remove:
                    .update { .available($0.filter { $0.id != authoritative.id }) } remote: {
                        await calls.record("remote remove")
                        return .acknowledged
                    }
                }
            }
        )
        try await labels.load()

        try await labels.mutate(.save)

        #expect(try labels.value.get().elements == [authoritative])
        #expect(await remoteStores.snapshots == [submitted])
        #expect(await calls.values == ["local", "remote store", "local"])
        #expect(await writes.snapshots == [[submitted], [authoritative]])

        try await labels.mutate(.remove)

        #expect(labels.isLoaded)
        #expect(labels.value == .available([]))
        #expect(
            await calls.values
                == [
                    "local", "remote store", "local", "local",
                    "remote remove",
                ]
        )
        #expect(await writes.snapshots == [[submitted], [authoritative], []])
    }

    @Test("Reset keeps a running request's outcome and discards its snapshot edits", arguments: [false, true])
    func resetDuringMutation(fails: Bool) async throws {
        let remoteStore = SnapshotGate<Label>()
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                []
            } persist: { snapshot in
                await writes.record(snapshot)
            },
            remote: RemoteSource { Labels() },
            mutate: { (draft: Label) in
                .update { _ in .available([draft]) } remote: {
                    let response = await remoteStore.load()
                    try Task.checkCancellation()
                    if fails { throw TestError.failed }
                    return .updated(.available([response]))
                }
            }
        )
        try await labels.load()
        let mutation = Task {
            try await labels.mutate(Label(id: 1, text: "draft"))
        }
        await remoteStore.waitForLoads(1)

        #expect(try labels.value.get().elements == [Label(id: 1, text: "draft")])
        #expect(await writes.snapshots == [[Label(id: 1, text: "draft")]])

        try await labels.reset()
        #expect(!labels.isLoaded)
        await remoteStore.complete(
            load: 1,
            with: Label(id: 1, text: "published")
        )

        if fails {
            await #expect(throws: TestError.self) { try await mutation.value }
        } else {
            _ = try await mutation.value
        }
        #expect(
            await writes.snapshots
                == [[Label(id: 1, text: "draft")], nil]
        )
        #expect(labels.isLoaded == false)
        #expect(labels.value == .unavailable)
        #expect(labels.error == nil)
    }

    @Test("An authoritative remote identifier replaces the submitted entry")
    func authoritativeRemoteIdentifier() async throws {
        let existing = Label(id: 1, text: "existing")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.testStore {
                [existing]
            },
            remote: RemoteSource { Labels() },
            mutate: { (draft: Label) in
                .update(id: existing.id) { _ in
                    draft
                } remote: {
                    .updated(Label(id: 2, text: "created"))
                }
            }
        )
        try await labels.load()

        try await labels.mutate(Label(id: 1, text: "draft"))

        #expect(try labels.value.get().ids == [2])
        #expect(labels[1] == .unavailable)
        #expect(labels[2].map(\.text) == .available("created"))
    }

    @Test("A remote acknowledgment retains the optimistic value")
    func voidRemoteStore() async throws {
        let stored = SnapshotRecorder<Int>()
        let removed = Counter()
        enum Edit: Sendable { case save, remove }
        let count = ValueBucket(
            Int.self, local: LocalSource.testStore { 0 },
            mutate: { (edit: Edit) in
                switch edit {
                case .save:
                    .update { _ in .available(3) } remote: {
                        await stored.record(3)
                        return .acknowledged
                    }
                case .remove:
                    .update { _ in .unavailable } remote: {
                        await removed.increment()
                        return .acknowledged
                    }
                }
            }
        )
        try await count.load()

        try await count.mutate(.save)

        #expect(count.value == .available(3))
        #expect(await stored.snapshots == [3])

        try await count.mutate(.remove)

        #expect(count.value == .unavailable)
        #expect(count.isLoaded == false)
        #expect(await removed.value == 1)
    }

    @Test("A failed remote store rolls back local and memory state")
    func remoteStoreFailure() async throws {
        let writes = SnapshotRecorder<Labels>()
        let remoteStore = SnapshotGate<Label>()
        let existing = Label(id: 1, text: "existing")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                [existing]
            } persist: { snapshot in
                await writes.record(snapshot)
            },
            remote: RemoteSource { Labels() },
            mutate: { (label: Label) in
                .update { .available($0 + [label]) } remote: {
                    _ = await remoteStore.load()
                    throw TestError.failed
                }
            }
        )
        try await labels.load()

        let mutation = Task {
            try await labels.mutate(Label(id: 2, text: "new"))
        }
        await remoteStore.waitForLoads(1)

        #expect(try labels.value.get().elements == [existing, Label(id: 2, text: "new")])
        #expect(
            await writes.snapshots
                == [[existing, Label(id: 2, text: "new")]]
        )

        await remoteStore.complete(
            load: 1,
            with: Label(id: 2, text: "ignored")
        )

        await #expect(throws: TestError.self) {
            try await mutation.value
        }

        #expect(
            await writes.snapshots
                == [[existing, Label(id: 2, text: "new")], [existing]]
        )
        #expect(try labels.value.get().elements == [existing])
        #expect(labels.isLoaded)
        #expect(labels.error == nil)
        if case .available(let snapshot) = labels.latest.value {
            #expect(snapshot == [existing])
        } else { Issue.record("Expected the snapshot restored by rollback") }
    }

    @Test("A failed remote mutation while unloaded only throws to the caller")
    func unloadedMutationFailure() async {
        let writes = SnapshotRecorder<Int>()
        let count = ValueBucket(
            Int.self,
            local: LocalSource.optionalFixture { nil } persist: { snapshot in
                await writes.record(snapshot)
            },
            mutate: { (value: Int) in
                .update { _ in
                    Issue.record("The local edit should be skipped on an unloaded bucket")
                    return .available(value)
                } remote: {
                    throw TestError.failed
                }
            }
        )
        await #expect(throws: TestError.self) {
            try await count.mutate(1)
        }
        #expect(await writes.snapshots.isEmpty)
        #expect(count.value == .unavailable)
        #expect(count.error == nil)
        if case .unavailable = count.latest.value, count.latest.error == nil {} else { Issue.record("Expected the original unavailable outcome") }
    }

    @Test("A failed remote remove rolls back local and memory state")
    func remoteRemoveFailure() async throws {
        let writes = SnapshotRecorder<Labels>()
        let remoteRemove = SnapshotGate<Void>()
        let existing = Label(id: 1, text: "existing")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                [existing]
            } persist: { snapshot in
                await writes.record(snapshot)
            },
            remote: RemoteSource { Labels() },
            mutate: { (id: Int) in
                .update { .available($0.filter { $0.id != id }) } remote: {
                    await remoteRemove.load()
                    throw TestError.failed
                }
            }
        )
        try await labels.load()

        let mutation = Task {
            try await labels.mutate(existing.id)
        }
        await remoteRemove.waitForLoads(1)

        #expect(labels.value == .available([]))
        #expect(await writes.snapshots == [[]])

        await remoteRemove.complete(load: 1, with: ())

        await #expect(throws: TestError.self) {
            try await mutation.value
        }

        #expect(await writes.snapshots == [[], [existing]])
        #expect(try labels.value.get().elements == [existing])
        #expect(labels.error == nil)
    }

    @Test("A local failure rolls back before requesting the remote store")
    func localFailureAfterRemoteStore() async throws {
        let remoteStores = Counter()
        let localWrites = Counter()
        let existing = Label(id: 1, text: "existing")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                [existing]
            } persist: { _ in
                await localWrites.increment()
                if await localWrites.value == 1 {
                    throw TestError.failed
                }
            },
            remote: RemoteSource { Labels() },
            mutate: { (label: Label) in
                .update { .available($0 + [label]) } remote: {
                    await remoteStores.increment()
                    return .acknowledged
                }
            }
        )
        try await labels.load()

        await #expect(throws: TestError.self) {
            try await labels.mutate(Label(id: 2, text: "remote"))
        }

        #expect(await remoteStores.value == 0)
        #expect(await localWrites.value == 2)
        #expect(try labels.value.get().elements == [existing])
        #expect(labels.error == nil)
    }

    @Test("Removing a singleton persists an absent snapshot")
    func singletonPersistenceRemoval() async throws {
        let writes = SnapshotRecorder<Int>()
        let count = ValueBucket(
            Int.self,
            local: LocalSource.optionalFixture {
                0
            } persist: { snapshot in
                await writes.record(snapshot)
            },
            mutate: writeValue
        )
        try await count.load()

        try await count.mutate(.available(3))
        try await count.mutate(.unavailable)

        let snapshots = await writes.snapshots
        #expect(snapshots.count == 2)
        #expect(snapshots[0] == 3)
        #expect(snapshots[1] == nil)
        #expect(count.isLoaded == false)
    }

    @Test("Concurrent mutations derive snapshots serially")
    func concurrentMutationPersistence() async throws {
        let writes = PersistenceGate<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                []
            } persist: { snapshot in
                await writes.persist(snapshot)
            },
            mutate: editItems
        )
        try await labels.load()

        let first = Task {
            try await labels.mutate(.put(Label(id: 1, text: "one")))
        }
        await writes.waitForWrites(1)

        let second = Task {
            try await labels.mutate(.put(Label(id: 2, text: "two")))
        }
        await Task.yield()

        #expect(await writes.writeCount == 1)
        await writes.complete(write: 1)
        await writes.waitForWrites(2)

        let snapshots = await writes.snapshots
        #expect(snapshots[1]?.map(\.id) == [1, 2])

        await writes.complete(write: 2)
        _ = try await (first.value, second.value)

        #expect(try labels.value.get().ids == [1, 2])
    }

    @Test("Coalesced remote loading writes through once")
    func remoteWriteThroughCoalescing() async throws {
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                nil
            } persist: { snapshot in
                await writes.record(snapshot)
            },
            remote: RemoteSource {
                try await Task.sleep(for: .milliseconds(20))
                return [Label(id: 1, text: "remote")]
            }
        )

        async let first = labels.load()
        async let second = labels.load()
        _ = try await (first, second)

        #expect(await writes.snapshots.count == 1)
        #expect(labels[1].map(\.text) == .available("remote"))
    }

    @Test("A first load failure emits unavailability with the error")
    func remotePersistenceFailure() async {
        let response = SnapshotGate<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                nil
            } persist: { _ in
                throw TestError.failed
            },
            remote: RemoteSource { await response.load() }
        )

        let waitingUpdate = Task {
            var updates = labels.makeAsyncIterator()
            return await updates.next()
        }
        let loading = Task { try await labels.load() }
        await response.waitForLoads(1)
        await response.complete(load: 1, with: [Label(id: 1, text: "remote")])
        await #expect(throws: TestError.self) {
            try await loading.value
        }

        #expect(labels.isLoaded == false)
        #expect(labels.value == .unavailable)
        #expect(labels.error is TestError)
        #expect(labels.latest.value == .unavailable)
        #expect(labels.latest.error is TestError)
        let failed = await waitingUpdate.value
        guard case .unavailable? = failed?.value else {
            Issue.record("Expected an unavailable snapshot on the stream")
            return
        }
        #expect(failed?.error is TestError)
    }

    @Test("Initial load and retry failures each publish unavailability with their error")
    func initialLoadRetryFailure() async {
        let attempts = Counter()
        let bucket = ValueBucket(
            Int.self,
            remote: RemoteSource {
                await attempts.increment()
                if await attempts.value == 1 { throw TestError.failed }
                throw TestError.refresh
            }
        )

        for expectedError in [TestError.failed, .refresh] {
            await #expect(throws: expectedError) { try await bucket.load() }

            let latest = bucket.latest
            #expect(latest.value == .unavailable)
            #expect(latest.error as? TestError == expectedError)
        }
    }

    @Test("A remote persistence failure retains an established empty snapshot")
    func remotePersistenceFailureWithSnapshot() async throws {
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture { Labels() } persist: { _ in throw TestError.failed },
            remote: RemoteSource { [Label(id: 1, text: "remote")] }
        )
        try await labels.load()
        #expect(publishedSnapshot(of: labels.latest)?.isEmpty == true)
        await #expect(throws: TestError.self) { try await labels.load(using: .remote) }
        #expect(labels.isLoaded)
        #expect(labels.error is TestError)
        if case .available(let snapshot) = labels.latest.value {
            #expect(snapshot.isEmpty)
        } else { Issue.record("Expected the empty local snapshot") }
    }

    @Test("Indexed values preserve insertion order")
    func insertionOrder() async throws {
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [] }, mutate: editItems)

        #expect(labels.value == .unavailable)
        #expect(labels.isLoaded == false)

        try await labels.load()
        try await labels.mutate(.put(Label(id: 3, text: "three")))
        try await labels.mutate(.put(Label(id: 1, text: "one")))
        try await labels.mutate(.put(Label(id: 2, text: "two")))

        #expect(try labels.value.get().count == 3)
        #expect(try labels.value.get().ids == [3, 1, 2])
        #expect(try labels.value.get().map(\.text) == ["three", "one", "two"])

        try await labels.mutate(.put(Label(id: 1, text: "ONE")))

        #expect(try labels.value.get().ids == [3, 1, 2])
        #expect(try labels.value.get().map(\.text) == ["three", "ONE", "two"])

        try await labels.mutate(.delete(1))
        try await labels.mutate(.put(Label(id: 1, text: "one-again")))

        #expect(try labels.value.get().ids == [3, 2, 1])
        #expect(try labels.value.get().map(\.text) == ["three", "two", "one-again"])
    }

    @Test("Duplicate indices retain first position and last value")
    func sourceDuplicateNormalization() async throws {
        let labels = Bucket(
            Labels.self,
            local: LocalSource.testStore {
                Labels([
                    Label(id: 1, text: "first"),
                    Label(id: 2, text: "second"),
                    Label(id: 1, text: "replacement"),
                ], uniquingIDsWith: { _, latest in latest })
            }
        )

        try await labels.load()

        #expect(try labels.value.get().ids == [1, 2])
        #expect(try labels.value.get().map(\.text) == ["replacement", "second"])
    }

    @Test("A successful empty snapshot is loaded, not untouched")
    func emptySnapshotState() async throws {
        let labels = Bucket(Labels.self, remote: RemoteSource { [] })

        #expect(labels.value == .unavailable)
        #expect(labels.isLoaded == false)

        try await labels.load()
        let snapshot = publishedSnapshot(of: labels.latest)

        #expect(snapshot?.isEmpty == true)
        #expect(labels.value == .available([]))
        #expect(labels.isLoaded)
        #expect(labels.isLoading == false)
        #expect(labels.error == nil)
    }

    @Test("A cached empty snapshot resolves from memory")
    func cachedEmptySnapshot() async throws {
        let counter = Counter()
        let labels = Bucket(
            Labels.self,
            remote: RemoteSource {
                await counter.increment()
                return []
            }
        )

        try await labels.load()
        try await labels.load()

        #expect(await counter.value == 1)
    }

    @Test("An automatic load falls through a local miss to remote")
    func remoteFallback() async throws {
        let labels = Bucket(
            Labels.self,
            local: .inMemory(),
            remote: RemoteSource { [Label(id: 5, text: "remote")] }
        )

        try await labels.load()
        let snapshot = publishedSnapshot(of: labels.latest)

        #expect(snapshot == [Label(id: 5, text: "remote")])
    }

    @Test("A remote load skips established memory and local snapshots")
    func remoteLoading() async throws {
        let local = Counter()
        let remote = Counter()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.testStore {
                await local.increment()
                return [Label(id: 3, text: "local")]
            },
            remote: RemoteSource {
                await remote.increment()
                return [Label(id: 3, text: await remote.value == 1 ? "memory" : "remote")]
            }
        )

        try await labels.load(using: .remote)
        try await labels.load(using: .remote)
        let snapshot = publishedSnapshot(of: labels.latest)

        #expect(snapshot?.map(\.text) == ["remote"])
        #expect(await local.value == 0)
        #expect(labels[3].map(\.text) == .available("remote"))
    }

    @Test("Concurrent cached loads share one source flight")
    func coalescing() async throws {
        let counter = Counter()
        let labels = Bucket(
            Labels.self,
            remote: RemoteSource {
                await counter.increment()
                try await Task.sleep(for: .milliseconds(20))
                return [Label(id: 4, text: "four")]
            }
        )

        async let first = labels.load()
        async let second = labels.load()
        let snapshots = try await (first, second)

        #expect(snapshots.0 == snapshots.1)
        #expect(await counter.value == 1)
    }

    @Test("Concurrent forced refreshes share one fetch and its outcome", arguments: [false, true])
    func repeatedRemoteLoads(fails: Bool) async throws {
        let calls = Counter()
        let (blocked, release) = AsyncStream<Void>.makeStream()
        let (started, didStart) = AsyncStream<Void>.makeStream()
        let bucket = ValueBucket(Int.self, remote: RemoteSource {
            await calls.increment()
            for await _ in blocked {}
            if fails { throw TestError.refresh }
            return 7
        })

        let first = Task { try await bucket.load(using: .remote) }
        await calls.waitUntilIncremented()
        let second = Task {
            didStart.finish()
            try await bucket.load(using: .remote)
        }
        for await _ in started {}
        release.finish()
        if fails {
            await #expect(throws: TestError.refresh) { try await first.value }
            await #expect(throws: TestError.refresh) { try await second.value }
            #expect(bucket.error as? TestError == .refresh)
            #expect(!bucket.isLoaded)
        } else {
            try await first.value
            try await second.value
            #expect(bucket.value == .available(7))
            #expect(bucket.error == nil)
        }
        #expect(await calls.value == 1)
        #expect(!bucket.isLoading)
    }

    @Test("Superseding a shared fetch cancels every waiter even if the old endpoint fails later")
    func sharedRefreshSuperseded() async throws {
        let remote = SnapshotGate<Result<Int, TestError>>()
        let bucket = ValueBucket(Int.self, remote: RemoteSource { try await remote.load().get() })
        let first = Task { try await bucket.load(using: .remote) }
        await remote.waitForLoads(1)
        let (started, didStart) = AsyncStream<Void>.makeStream()
        let second = Task {
            didStart.finish()
            try await bucket.load(using: .remote)
        }
        for await _ in started {}
        try await bucket.reset()
        await remote.complete(load: 1, with: .failure(.refresh))
        await #expect(throws: CancellationError.self) { try await first.value }
        await #expect(throws: CancellationError.self) { try await second.value }
        #expect(await remote.loadCount == 1)
        #expect(!bucket.isLoaded)
        #expect(bucket.error == nil)
    }

    @Test("A local read can publish while a remote fetch is pending", arguments: [false, true])
    func localDuringRefresh(fails: Bool) async throws {
        let remote = SnapshotGate<Result<Int, TestError>>()
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.testStore { 7 },
            remote: RemoteSource { try await remote.load().get() }
        )
        let refresh = Task { try await bucket.load(using: .remote) }
        await remote.waitForLoads(1)
        try await bucket.load(using: .local)
        #expect(bucket.isLoading)
        #expect(bucket.value == .available(7))
        await remote.complete(load: 1, with: fails ? .failure(.refresh) : .success(8))
        if fails {
            await #expect(throws: TestError.refresh) { try await refresh.value }
            #expect(bucket.value == .available(7))
            #expect(bucket.error as? TestError == .refresh)
        } else {
            try await refresh.value
            #expect(bucket.value == .available(8))
            #expect(bucket.error == nil)
        }
        #expect(!bucket.isLoading)
    }

    @Test("A forced refresh starts during a local read and both can publish in order")
    func refreshDuringLocalRead() async throws {
        let local = SnapshotGate<Int>()
        let remote = SnapshotGate<Int>()
        let bucket = ValueBucket(
            Int.self, local: LocalSource.testStore { await local.load() },
            remote: RemoteSource { await remote.load() }
        )
        let read = Task { try await bucket.load(using: .local) }
        await local.waitForLoads(1)
        let refresh = Task { try await bucket.load(using: .remote) }
        await remote.waitForLoads(1)

        await local.complete(load: 1, with: 3)
        try await read.value
        #expect(bucket.value == .available(3))
        #expect(bucket.isLoading)
        await remote.complete(load: 1, with: 4)
        try await refresh.value
        #expect(bucket.value == .available(4))
        #expect(!bucket.isLoading)
    }

    @Test("A late local hit preserves the failure of an overlapping refresh")
    func localAfterRefreshFailure() async throws {
        let local = SnapshotGate<Int>()
        let bucket = ValueBucket(
            Int.self, local: LocalSource.testStore { await local.load() },
            remote: RemoteSource { throw TestError.refresh }
        )
        let read = Task { try await bucket.load(using: .local) }
        await local.waitForLoads(1)
        await #expect(throws: TestError.refresh) { try await bucket.load(using: .remote) }
        await local.complete(load: 1, with: 3)
        try await read.value
        #expect(bucket.value == .available(3))
        #expect(bucket.error as? TestError == .refresh)
    }

    @Test("Local callers share the automatic read and finish before remote validation")
    func localJoinsAutomaticRead() async throws {
        let calls = Counter()
        let remote = SnapshotGate<Int>()
        let (started, didStart) = AsyncStream<Void>.makeStream()
        let (blocked, release) = AsyncStream<Void>.makeStream()
        let bucket = ValueBucket(
            Int.self,
            staleAfter: .zero,
            local: LocalSource.testStore {
                await calls.increment()
                for await _ in blocked {}
                return 3
            },
            remote: RemoteSource { await remote.load() }
        )
        let automatic = Task { try await bucket.load() }
        await calls.waitUntilIncremented()
        let local = Task {
            didStart.finish()
            try await bucket.load(using: .local)
        }
        for await _ in started {}
        release.finish()
        try await local.value
        await remote.waitForLoads(1)
        #expect(await calls.value == 1)
        #expect(bucket.value == .available(3))
        #expect(bucket.isLoading)
        await remote.complete(load: 1, with: 4)
        try await automatic.value
        #expect(bucket.value == .available(4))
    }

    @Test("An automatic miss uses the refresh that overlapped the read even if it already failed")
    func automaticMissSharesFailedRefresh() async throws {
        let local = SnapshotGate<Int?>()
        let calls = Counter()
        let bucket = ValueBucket(
            Int.self, local: LocalSource.testStore { await local.load() },
            remote: RemoteSource {
                await calls.increment()
                throw TestError.refresh
            }
        )
        let automatic = Task { try await bucket.load() }
        await local.waitForLoads(1)
        await #expect(throws: TestError.refresh) { try await bucket.load(using: .remote) }
        await local.complete(load: 1, with: nil)
        await #expect(throws: TestError.refresh) { try await automatic.value }
        #expect(await calls.value == 1)
        #expect(bucket.error as? TestError == .refresh)
        #expect(!bucket.isLoaded)
    }

    @Test("Reset cancels both an active local read and a remote fetch")
    func resetBothLoads() async throws {
        let reads = Counter()
        let (blocked, release) = AsyncStream<Void>.makeStream()
        defer { release.finish() }
        let remote = SnapshotGate<Int>()
        let bucket = ValueBucket(
            Int.self,
            local: LocalSource.testStore {
                await reads.increment()
                if await reads.value == 1 {
                    for await _ in blocked {}
                }
                return 3
            },
            remote: RemoteSource { await remote.load() }
        )
        let read = Task { try await bucket.load(using: .local) }
        await reads.waitUntilIncremented()
        let refresh = Task { try await bucket.load(using: .remote) }
        await remote.waitForLoads(1)
        try await bucket.reset()
        await remote.complete(load: 1, with: 7)
        await #expect(throws: CancellationError.self) { try await read.value }
        await #expect(throws: CancellationError.self) { try await refresh.value }
        #expect(!bucket.isLoaded)
        #expect(!bucket.isLoading)
        #expect(bucket.error == nil)
    }

    @Test("A local read started before pagination cannot change the active page's base")
    func pageProtectsBase() async throws {
        let local = SnapshotGate<[Int]>()
        let next = SnapshotGate<[Int]>()
        let reads = Counter()
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            local: LocalSource {
                await reads.increment()
                if await reads.value == 1 { return .available(indexedInts(await local.load())) }
                return .available(indexedInts([1]))
            } persist: { $0 },
            remote: RemoteSource { Page(value: indexedInts([1]), next: 2) } nextPage: { (_: Int) in
                Page(value: indexedInts(await next.load()), next: nil)
            }
        )
        try await bucket.load(using: .remote)
        let read = Task { try await bucket.load(using: .local) }
        await local.waitForLoads(1)
        let page = Task { try await bucket.loadNext() }
        await next.waitForLoads(1)
        #expect(bucket.isLoading)
        #expect(bucket.pagination.isLoadingNextPage)
        await local.complete(load: 1, with: [9])
        try await read.value
        #expect(try bucket.value.get().elements == [1])
        #expect(!bucket.isLoading)
        #expect(bucket.pagination.isLoadingNextPage)
        await next.complete(load: 1, with: [2])
        try await page.value
        #expect(try bucket.value.get().elements == [1, 2])
    }

    @Test("An automatic load joins an active remote refresh even with fresh memory")
    func automaticJoinsRefresh() async throws {
        let remote = SnapshotGate<Labels>()
        let labels = Bucket(
            Labels.self,
            local: .inMemory(initialValue: .available([Label(id: 1, text: "memory")])),
            remote: RemoteSource {
                await remote.load()
            }
        )
        try await labels.load()

        let refresh = Task {
            try await labels.load(using: .remote)
        }
        await remote.waitForLoads(1)

        let (started, didStart) = AsyncStream<Void>.makeStream()
        let automatic = Task {
            didStart.finish()
            try await labels.load()
            return try Array(labels.value.get().ids)
        }
        for await _ in started {}
        #expect(labels.isLoading)
        #expect(labels[1].map(\.text) == .available("memory"))

        await remote.complete(
            load: 1,
            with: [Label(id: 2, text: "remote")]
        )
        try await refresh.value
        #expect(try await automatic.value == [2])

        #expect(try labels.value.get().ids == [2])
        #expect(labels.isLoading == false)
    }

    @Test("Automatic validation publishes both phases before completing")
    func automaticValidation() async throws {
        let local = Counter()
        let remote = SnapshotGate<Labels>()
        let labels = Bucket(
            Labels.self,
            staleAfter: .zero,
            local: LocalSource.testStore {
                await local.increment()
                return [Label(id: 1, text: "cached")]
            },
            remote: RemoteSource {
                await remote.load()
            }
        )

        let refresh = Task {
            try await labels.load()
        }
        await remote.waitForLoads(1)

        #expect(labels.isLoaded)
        #expect(labels.isLoading)
        #expect(labels[1].map(\.text) == .available("cached"))

        await remote.complete(
            load: 1,
            with: [Label(id: 2, text: "remote")]
        )

        try await refresh.value
        #expect(publishedSnapshot(of: labels.latest)?.map(\.text) == ["remote"])
        #expect(try labels.value.get().ids == [2])
        #expect(labels.isLoading == false)
        #expect(labels.error == nil)
        #expect(await local.value == 1)
        #expect(await remote.loadCount == 1)
    }

    @Test("A failed remote phase preserves the published cached phase")
    func automaticValidationFailure() async {
        let labels = Bucket(
            Labels.self,
            staleAfter: .zero,
            local: LocalSource.testStore {
                [Label(id: 1, text: "cached")]
            },
            remote: RemoteSource { () async throws -> Labels in
                throw TestError.failed
            }
        )

        await #expect(throws: TestError.self) {
            try await labels.load()
        }

        #expect(labels[1].map(\.text) == .available("cached"))
        #expect(labels.isLoaded)
        #expect(labels.isLoading == false)
        #expect(labels.error is TestError)
    }

    @Test("A failed refresh preserves the established snapshot")
    func failedRefresh() async throws {
        let labels = Bucket(
            Labels.self,
            local: LocalSource.testStore { [Label(id: 1, text: "existing")] },
            remote: RemoteSource { () async throws -> Labels in
                throw TestError.failed
            }
        )
        try await labels.load()

        await #expect(throws: TestError.self) {
            try await labels.load(using: .remote)
        }

        #expect(labels.isLoaded)
        #expect(labels.isLoading == false)
        #expect(labels[1].map(\.text) == .available("existing"))
        #expect(labels.error != nil)
    }

    @Test("Paginated remote pages append in order and replace duplicates")
    func pagination() async throws {
        let nextPages = Counter()
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                nil
            } persist: { snapshot in
                await writes.record(snapshot)
            },
            remote: RemoteSource {
                Page(
                    value: [
                        Label(id: 1, text: "one"),
                        Label(id: 2, text: "two"),
                    ],
                    next: 2
                )
            } nextPage: { cursor in
                await nextPages.increment()
                #expect(cursor == 2)
                return Page(
                    value: [
                        Label(id: 2, text: "TWO"),
                        Label(id: 3, text: "three"),
                    ],
                    next: Optional<Int>.none
                )
            }
        )

        #expect(labels.pagination.hasNextPage == false)
        #expect(labels.pagination.isLoadingNextPage == false)

        try await labels.load()
        let first = publishedSnapshot(of: labels.latest)

        #expect(first?.map(\.id) == [1, 2])
        #expect(labels.pagination.hasNextPage)
        #expect(labels.error == nil)

        try await labels.loadNext()
        let merged = try #require(publishedSnapshot(of: labels.latest))

        #expect(merged.map(\.id) == [1, 2, 3])
        #expect(merged.map(\.text) == ["one", "TWO", "three"])
        #expect(try labels.value.get().ids == [1, 2, 3])
        #expect(labels.pagination.hasNextPage == false)
        #expect(labels.pagination.isLoadingNextPage == false)
        #expect(labels.error == nil)
        let persisted = await writes.snapshots
        #expect(persisted.count == 2)
        #expect(persisted[0]?.map(\.id) == [1, 2])
        #expect(persisted[1]?.map(\.id) == [1, 2, 3])

        try await labels.loadNext()
        let exhausted = try #require(publishedSnapshot(of: labels.latest))

        #expect(exhausted == merged)
        #expect(await nextPages.value == 1)
    }

    @Test("A paginated remote source can also mutate values")
    func paginatedRemoteMutations() async throws {
        let calls = StringRecorder()
        enum Edit: Sendable { case save, remove }
        let labels = Bucket(
            Labels.self,
            remote: RemoteSource {
                Page(
                    value: [Label(id: 1, text: "one")],
                    next: 2
                )
            } nextPage: { _ in
                Page(
                    value: Labels(),
                    next: Optional<Int>.none
                )
            },
            mutate: { (edit: Edit) in
                switch edit {
                case .save:
                    .update { .available($0 + [Label(id: 2, text: "draft")]) } remote: {
                        await calls.record("store 2")
                        return .updated(.available([Label(id: 1, text: "one"), Label(id: 2, text: "remote")]))
                    }
                case .remove:
                    .update { .available($0.filter { $0.id != 1 }) } remote: {
                        await calls.record("remove 1")
                        return .acknowledged
                    }
                }
            }
        )
        try await labels.load()

        try await labels.mutate(.save)
        try await labels.mutate(.remove)

        #expect(try labels.value.get().ids == [2])
        #expect(labels[2].map(\.text) == .available("remote"))
        #expect(labels.pagination.hasNextPage)
        #expect(await calls.values == ["store 2", "remove 1"])
    }

    @Test("Concurrent next-page loads share one cursor operation")
    func paginationCoalescing() async throws {
        let nextPage = SnapshotGate<Page<Labels, Int>>()
        let labels = Bucket(
            Labels.self,
            remote: RemoteSource {
                Page(
                    value: [Label(id: 1, text: "one")],
                    next: 2
                )
            } page: { cursor in
                #expect(cursor == 2)
                return await nextPage.load()
            }
        )
        try await labels.load()

        try await confirmation("Page loading is observable") { started in
            #expect(!withObservationTracking { labels.pagination.isLoadingNextPage } onChange: { started() })
            let first = Task { try await labels.loadNext() }
            let second = Task { try await labels.loadNext() }
            await nextPage.waitForLoads(1)

            #expect(labels.pagination.isLoadingNextPage)
            #expect(!labels.isLoading)

            try await confirmation("Cursor changes are observable") { exhausted in
                #expect(withObservationTracking { labels.pagination.hasNextPage } onChange: { exhausted() })
                await nextPage.complete(
                    load: 1,
                    with: Page(
                        value: [Label(id: 2, text: "two")],
                        next: nil
                    )
                )
                try await first.value
                try await second.value
                #expect(try labels.value.get().ids == [1, 2])
                #expect(!labels.pagination.hasNextPage)
            }
        }
        #expect(await nextPage.loadCount == 1)
    }

    @Test("Snapshot and page loads share an error and cached loads preserve the cursor")
    func paginationFailure() async throws {
        let attempts = Counter()
        let refreshes = Counter()
        let labels = Bucket(
            Labels.self,
            remote: RemoteSource {
                await refreshes.increment()
                if await refreshes.value == 2 { throw TestError.refresh }
                return Page(
                    value: [Label(id: 1, text: "one")],
                    next: "cursor"
                )
            } nextPage: { cursor in
                #expect(cursor == "cursor")
                await attempts.increment()
                if await attempts.value == 1 {
                    throw TestError.failed
                }
                return Page(
                    value: [Label(id: 2, text: "two")],
                    next: Optional<String>.none
                )
            }
        )
        try await labels.load()
        await #expect(throws: TestError.refresh) { try await labels.load(using: .remote) }
        #expect(labels.error as? TestError == .refresh)

        await #expect(throws: TestError.failed) {
            try await labels.loadNext()
        }

        #expect(try labels.value.get().ids == [1])
        #expect(labels.pagination.hasNextPage)
        #expect(labels.pagination.isLoadingNextPage == false)
        #expect(labels.error as? TestError == .failed)
        #expect(labels.latest.error as? TestError == .failed)

        try await labels.load()
        #expect(labels.pagination.hasNextPage)
        #expect(labels.error as? TestError == .failed)
        #expect(await refreshes.value == 2)

        try await labels.loadNext()
        let recovered = try #require(publishedSnapshot(of: labels.latest))

        #expect(recovered.map(\.id) == [1, 2])
        #expect(labels.pagination.hasNextPage == false)
        #expect(labels.error == nil)
        #expect(await attempts.value == 2)

        try await labels.load()
        #expect(try labels.value.get().ids == [1, 2])
        #expect(!labels.pagination.hasNextPage)
        #expect(await refreshes.value == 2)

        try await labels.load(using: .remote)
        #expect(try labels.value.get().ids == [1])
        #expect(labels.pagination.hasNextPage)
        #expect(await refreshes.value == 3)
    }

    @Test("A local read started during pagination cannot replace its snapshot after a page failure")
    func pageOwnsPublicationDuringRead() async throws {
        let local = SnapshotGate<Labels>()
        let next = SnapshotGate<Result<Page<Labels, Int>, TestError>>()
        let first = Label(id: 1, text: "remote")
        let cached = Label(id: 1, text: "local")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture { await local.load() } persist: { _ in },
            remote: RemoteSource { Page(value: [first], next: 2) } nextPage: { _ in
                try await next.load().get()
            }
        )
        try await labels.load(using: .remote)

        let page = Task { try await labels.loadNext() }
        await next.waitForLoads(1)
        let read = Task { try await labels.load(using: .local) }
        await local.waitForLoads(1)

        await next.complete(load: 1, with: .failure(.failed))
        await #expect(throws: TestError.failed) { try await page.value }
        #expect(try labels.value.get().elements == [first])
        #expect(labels.isLoading)
        #expect(labels.error as? TestError == .failed)

        await local.complete(load: 1, with: [cached])
        try await read.value
        #expect(try labels.value.get().elements == [first])
        #expect(!labels.isLoading)
        #expect(labels.error as? TestError == .failed)
    }

    @Test("Appending follows the next cursor when the source returns both cursors")
    func appendingFollowsNextCursor() async throws {
        let next = SnapshotGate<Page<[Int], Int>>()
        let bucket = ValueBucket(
            [Int].self,
            remote: RemoteSource(pagination: .appending) {
                Page(values: [2], next: 3, previous: 1)
            } page: { cursor in
                #expect(cursor == 3)
                return await next.load()
            }
        )
        try await bucket.load()
        let forward = Task { try await bucket.loadNext() }
        await next.waitForLoads(1)

        #expect(bucket.error == nil)
        #expect(bucket.pagination.isLoadingNextPage)
        #expect(bucket.value == .available([2]))

        await next.complete(load: 1, with: Page(values: [3], next: nil, previous: 2))
        try await forward.value
        #expect(bucket.value == .available([2, 3]))
        #expect(!bucket.pagination.hasNextPage)
    }

    @Test("Replacing navigates by the latest committed page and restores its links on rollback")
    func replacingPages() async throws {
        let first = Subscription(plan: "First", runs: [Run(id: 1, status: "first")])
        let second = Subscription(plan: "Second", runs: [Run(id: 2, status: "second")])
        let bucket: ValueBucket<Subscription, Availability<Subscription>, RemoteKind.Bidirectional> = ValueBucket(
            Subscription.self,
            remote: RemoteSource(pagination: .replacing) {
                Page(value: first, next: 2)
            } page: { cursor in
                if cursor == 1 { return Page(value: first, next: 2) }
                #expect(cursor == 2)
                return Page(value: second, next: nil, previous: 1)
            },
            mutate: { (edit: Availability<Subscription>) in
                .update { _ in edit } remote: { throw TestError.failed }
            }
        )

        try await bucket.load()
        #expect(bucket.value == .available(first))
        try await bucket.loadPrevious()
        #expect(bucket.value == .available(first))
        try await bucket.loadNext()
        #expect(bucket.value == .available(second))
        #expect(!bucket.pagination.hasNextPage)
        #expect(bucket.pagination.hasPreviousPage)
        try await bucket.loadNext()
        #expect(bucket.value == .available(second))

        await #expect(throws: TestError.failed) {
            try await bucket.mutate(.unavailable)
        }
        #expect(bucket.value == .available(second))
        #expect(bucket.pagination.hasPreviousPage)
        #expect(!bucket.pagination.hasNextPage)

        try await bucket.loadPrevious()
        #expect(bucket.value == .available(first))
        #expect(bucket.pagination.hasNextPage)
        #expect(!bucket.pagination.hasPreviousPage)
        try await bucket.loadNext()
        #expect(bucket.value == .available(second))
        try await bucket.reset()
        #expect(!bucket.pagination.hasPreviousPage)
        #expect(!bucket.pagination.hasNextPage)
    }

    @Test("A failed previous page retains its snapshot and cursor for retry", arguments: [false, true])
    func previousPageFailure(failDuringPersistence: Bool) async throws {
        let attempts = Counter()
        let writes = SnapshotRecorder<[Int]>()
        let bucket = ValueBucket(
            [Int].self,
            local: LocalSource.optionalFixture { await writes.snapshots.last ?? nil } persist: { snapshot in
                await writes.record(snapshot)
                if failDuringPersistence, snapshot == [1], await attempts.value == 1 {
                    throw TestError.failed
                }
            },
            remote: RemoteSource(pagination: .replacing) {
                Page(values: [2], next: 3, previous: 1)
            } page: { cursor in
                #expect(cursor == 1)
                await attempts.increment()
                if !failDuringPersistence, await attempts.value == 1 { throw TestError.failed }
                return Page(values: [1], next: 2, previous: nil)
            }
        )
        try await bucket.load()

        await #expect(throws: TestError.failed) { try await bucket.loadPrevious() }
        #expect(bucket.value == .available([2]))
        #expect(await writes.snapshots.last == .some([2]))
        #expect(bucket.pagination.hasPreviousPage)
        #expect(bucket.pagination.hasNextPage)
        #expect(bucket.error as? TestError == .failed)

        try await bucket.loadPrevious()
        #expect(bucket.value == .available([1]))
        #expect(bucket.error == nil)
        #expect(!bucket.pagination.hasPreviousPage)
        #expect(await attempts.value == 2)
    }

    @Test("Previous supersedes next and concurrent previous requests share their operation")
    func pageDirectionsShareOneFlight() async throws {
        let next = SnapshotGate<Page<[Int], Int>>()
        let previous = SnapshotGate<Page<[Int], Int>>()
        let bucket = ValueBucket(
            [Int].self,
            remote: RemoteSource(pagination: .replacing) {
                Page(values: [2], next: 3, previous: 1)
            } page: { cursor in
                if cursor == 1 { return await previous.load() }
                #expect(cursor == 3)
                return await next.load()
            }
        )
        try await bucket.load()
        let forward = Task { try await bucket.loadNext() }
        await next.waitForLoads(1)
        let backward = Task { try await bucket.loadPrevious() }
        let duplicate = Task { try await bucket.loadPrevious() }
        await previous.waitForLoads(1)
        #expect(!bucket.isLoading)
        #expect(bucket.pagination.isLoadingPreviousPage)
        #expect(!bucket.pagination.isLoadingNextPage)
        #expect(bucket.value == .available([2]))

        await previous.complete(load: 1, with: Page(values: [1], next: 2))
        try await backward.value
        try await duplicate.value
        await next.complete(load: 1, with: Page(values: [3], next: nil, previous: 2))
        await #expect(throws: CancellationError.self) { try await forward.value }
        #expect(await previous.loadCount == 1)
        #expect(bucket.value == .available([1]))
        #expect(!bucket.pagination.isLoadingPreviousPage)
        #expect(bucket.error == nil)
    }

    @Test("An opposite page waits for a commit and uses the new cursor", arguments: [false, true])
    func oppositePageDuringCommit(replacementFails: Bool) async throws {
        let writes = SnapshotRecorder<[Int]>()
        let nextWrite = SnapshotGate<Void>()
        let (requests, requested) = AsyncStream<Void>.makeStream()
        let bucket = ValueBucket(
            [Int].self,
            local: LocalSource.optionalFixture { await writes.snapshots.last ?? nil } persist: { snapshot in
                if snapshot == [3] { await nextWrite.load() }
                try Task.checkCancellation()
                await writes.record(snapshot)
            },
            remote: RemoteSource(pagination: .replacing) {
                Page(values: [2], next: 3, previous: 1)
            } page: { cursor in
                if cursor == 3 { return Page(values: [3], next: nil, previous: 2) }
                #expect(cursor == 2)
                if replacementFails { throw TestError.failed }
                return Page(values: [2], next: 3, previous: 1)
            }
        )
        try await bucket.load()
        let forward = Task { try await bucket.loadNext() }
        await nextWrite.waitForLoads(1)
        let backward = Task {
            requested.finish()
            try await bucket.loadPrevious()
        }
        for await _ in requests {}
        #expect(bucket.pagination.isLoadingNextPage)
        await nextWrite.complete(load: 1, with: ())
        try await forward.value
        if replacementFails {
            await #expect(throws: TestError.failed) { try await backward.value }
            #expect(bucket.value == .available([3]))
            #expect(await writes.snapshots == [[2], [3]])
            #expect(bucket.pagination.hasPreviousPage)
            #expect(!bucket.pagination.hasNextPage)
            #expect(bucket.error as? TestError == .failed)
        } else {
            try await backward.value
            #expect(bucket.value == .available([2]))
            #expect(await writes.snapshots == [[2], [3], [2]])
            #expect(bucket.error == nil)
        }
    }

    @Test("A mutation supersedes an active previous page and preserves its cursor for retry")
    func mutationSupersedesPreviousPage() async throws {
        let previous = SnapshotGate<Page<[Int], Int>>()
        let bucket = ValueBucket(
            [Int].self,
            remote: RemoteSource(pagination: .replacing) {
                Page(values: [2], next: 3, previous: 1)
            } page: { cursor in
                #expect(cursor == 1)
                return await previous.load()
            },
            mutate: { (value: Int) in .update { _ in .available([value]) } }
        )
        try await bucket.load()
        let pending = Task { try await bucket.loadPrevious() }
        await previous.waitForLoads(1)

        try await bucket.mutate(20)
        #expect(bucket.pagination.hasPreviousPage)
        #expect(bucket.pagination.hasNextPage)
        #expect(bucket.value == .available([20]))
        await previous.complete(load: 1, with: Page(values: [1], next: 2))
        await #expect(throws: CancellationError.self) { try await pending.value }
        #expect(bucket.value == .available([20]))

        let retry = Task { try await bucket.loadPrevious() }
        await previous.waitForLoads(2)
        await previous.complete(load: 2, with: Page(values: [1], next: 2))
        try await retry.value
        #expect(bucket.value == .available([1]))
        #expect(!bucket.pagination.hasPreviousPage)
    }

    @Test("A failed optimistic reset restores its pagination checkpoint")
    func resetFailureRestoresPagination() async throws {
        let existing = Label(id: 1, text: "existing")
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                await writes.snapshots.last ?? nil
            } persist: { snapshot in
                await writes.record(snapshot)
                if snapshot == nil {
                    throw TestError.failed
                }
            },
            remote: RemoteSource {
                Page(value: [existing], next: "cursor")
            } nextPage: { (_: String) in
                Page(value: Labels(), next: nil)
            }
        )
        try await labels.load()

        await #expect(throws: TestError.self) {
            try await labels.reset()
        }

        let snapshots = await writes.snapshots
        #expect(snapshots.count == 3)
        #expect(snapshots[0] == [existing])
        #expect(snapshots[1] == nil)
        #expect(snapshots[2] == [existing])
        #expect(try labels.value.get().elements == [existing])
        #expect(labels.pagination.hasNextPage)
        #expect(labels.error == nil)
    }

    @Test("A remote initial page prevents an obsolete next page from publishing")
    func paginationSupersession() async throws {
        let firstPages = Counter()
        let nextPage = SnapshotGate<Page<Labels, Int>>()
        let labels = Bucket(
            Labels.self,
            remote: RemoteSource {
                await firstPages.increment()
                if await firstPages.value == 1 {
                    return Page(
                        value: [Label(id: 1, text: "first")],
                        next: 2
                    )
                }
                return Page(
                    value: [Label(id: 9, text: "refreshed")],
                    next: nil
                )
            } nextPage: { _ in
                await nextPage.load()
            }
        )
        try await labels.load()

        let obsolete = Task {
            try await labels.loadNext()
        }
        await nextPage.waitForLoads(1)

        try await labels.load(using: .remote)
        let refreshed = publishedSnapshot(of: labels.latest)

        await nextPage.complete(
            load: 1,
            with: Page(
                value: [Label(id: 2, text: "obsolete")],
                next: nil
            )
        )
        await #expect(throws: CancellationError.self) {
            try await obsolete.value
        }

        #expect(refreshed?.map(\.id) == [9])
        #expect(try labels.value.get().ids == [9])
        #expect(labels.pagination.hasNextPage == false)
        #expect(labels.pagination.isLoadingNextPage == false)
    }

    @Test("Pagination remains independent for each selected partition")
    func partitionPagination() async throws {
        let pages = PartitionCounter<Purpose>()
        let labels = Partitioned { (purpose: Purpose) in
            Bucket(
                Labels.self,
                remote: RemoteSource {
                    Page(
                        value: [
                            Label(
                                id: purpose == .buy ? 1 : 10,
                                text: "first"
                            ),
                        ],
                        next: 2
                    )
                } nextPage: { _ in
                    await pages.increment(purpose)
                    return Page(
                        value: [
                            Label(
                                id: purpose == .buy ? 2 : 20,
                                text: "next"
                            ),
                        ],
                        next: Optional<Int>.none
                    )
                }
            )
        }

        let buying: IndexedBucket<Int, Label, Never, RemoteKind.Forward> = labels[.buy]
        let selling = labels[.sell]
        try await buying.load()
        try await selling.load()
        try await buying.loadNext()

        #expect(try buying.value.get().ids == [1, 2])
        #expect(buying.pagination.hasNextPage == false)
        #expect(try selling.value.get().ids == [10])
        #expect(selling.pagination.hasNextPage)
        #expect(await pages.value(for: .buy) == 1)
        #expect(await pages.value(for: .sell) == 0)
    }

    @Test("A local snapshot does not establish a remote page cursor",
          arguments: [false, true], [false, true])
    func paginationPreconditions(hasLocalSnapshot: Bool, hasLoadError: Bool) async throws {
        let local: Availability<Labels> = hasLocalSnapshot ? .available([Label(id: 1, text: "local")]) : .unavailable
        let paginated = Bucket(
            Labels.self,
            local: .inMemory(initialValue: local),
            remote: RemoteSource {
                if hasLoadError { throw TestError.failed }
                return Page(
                    value: [Label(id: 1, text: "one")],
                    next: 2
                )
            } nextPage: { _ in
                Page(
                    value: Labels(),
                    next: Optional<Int>.none
                )
            }
        )

        if hasLoadError {
            await #expect(throws: TestError.failed) { try await paginated.load(using: .remote) }
        }
        do {
            try await paginated.loadNext()
            Issue.record("Expected an initial-page prerequisite error")
        } catch ContinuumError.initialPageNotLoaded {
            // A call-order error leaves the published state alone.
        }

        #expect(paginated.isLoaded == hasLocalSnapshot)
        #expect(paginated.latest.value == local)
        #expect(paginated.latest.error as? TestError == (hasLoadError ? .failed : nil))
        #expect(paginated.error as? TestError == (hasLoadError ? .failed : nil))
    }

    enum NestedAppend: Sendable, CaseIterable {
        case identifiable, indexed
    }

    @Test("Nested append deduplicates by identity and preserves siblings for key-path modes", arguments: NestedAppend.allCases)
    func nestedPagination(_ mode: NestedAppend) async throws {
        let firstPage: @Sendable () -> Page<Subscription, Int> = {
            Page(
                value: Subscription(
                    plan: "starter",
                    runs: [Run(id: 1, status: "finished"), Run(id: 2, status: "running")]
                ),
                next: 2
            )
        }
        let page: @Sendable (Int) -> Page<Subscription, Int> = { cursor in
            #expect(cursor == 2)
            return Page(
                value: Subscription(
                    plan: "pro",
                    runs: [Run(id: 2, status: "finished"), Run(id: 3, status: "running")]
                ),
                next: nil
            )
        }
        let remote: RemoteSource<Subscription, RemoteKind.Forward> = switch mode {
        case .identifiable:
            RemoteSource(pagination: .appending(\.runs), firstPage, page: page)
        case .indexed:
            RemoteSource(pagination: .appending(\.runs, indexedBy: \.id), firstPage, page: page)
        }
        let subscription = ValueBucket(Subscription.self, remote: remote)

        try await subscription.load()
        #expect(subscription.value.map(\.plan) == .available("starter"))
        #expect(subscription.value.map { $0.runs.map(\.id) } == .available([1, 2]))
        #expect(subscription.pagination.hasNextPage)

        try await subscription.loadNext()
        guard case .available(let merged) = subscription.value else {
            Issue.record("Expected an available subscription")
            return
        }

        #expect(merged.plan == "starter")
        #expect(merged.runs.map(\.id) == [1, 2, 3])
        #expect(
            merged.runs.map(\.status)
                == ["finished", "finished", "running"]
        )
        #expect(subscription.value == .available(merged))
        #expect(subscription.pagination.hasNextPage == false)
    }

    @Test("Nested replacement updates only the selected field in either direction")
    func nestedReplacement() async throws {
        let first = Subscription(plan: "starter", runs: [Run(id: 1, status: "finished")])
        let second = Subscription(plan: "pro", runs: [Run(id: 2, status: "running")])
        let snapshots = SnapshotRecorder<Subscription>()
        let subscription = ValueBucket(
            Subscription.self,
            local: LocalSource.optionalFixture { nil } persist: { await snapshots.record($0) },
            remote: RemoteSource(pagination: .replacing(\.runs)) {
                Page(value: first, next: 2)
            } page: { cursor in
                cursor == 1 ? Page(value: first, next: 2) : Page(value: second, next: nil, previous: 1)
            },
            mutate: { (plan: String) in
                .update { .available(Subscription(plan: plan, runs: $0.runs)) }
            }
        )

        try await subscription.load()
        #expect(subscription.value == .available(first))
        try await subscription.mutate("local")

        let updatedFirst = Subscription(plan: "local", runs: first.runs)
        let updatedSecond = Subscription(plan: "local", runs: second.runs)
        try await subscription.loadNext()
        #expect(subscription.value == .available(updatedSecond))
        #expect(subscription.pagination.hasPreviousPage)
        try await subscription.loadPrevious()
        #expect(subscription.value == .available(updatedFirst))
        #expect(subscription.pagination.hasNextPage)
        #expect(await snapshots.snapshots == [first, updatedFirst, updatedSecond, updatedFirst])
    }

    @Test("Reset distinguishes untouched state from loaded empty")
    func reset() async throws {
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                []
            } persist: { snapshot in
                await writes.record(snapshot)
            }
        )

        try await labels.load()
        #expect(await writes.snapshots.isEmpty)

        #expect(labels.value == .available([]))
        #expect(labels.isLoaded)

        try await labels.reset()

        #expect(await writes.snapshots == [nil])
        #expect(labels.value == .unavailable)
        #expect(labels.isLoaded == false)
    }

    @Test("A memory reset prevents pending source work from publishing")
    func resetDuringLoad() async throws {
        let remote = SnapshotGate<Labels>()
        let labels = Bucket(
            Labels.self,
            remote: RemoteSource {
                await remote.load()
            }
        )
        let load = Task {
            try await labels.load()
        }
        await remote.waitForLoads(1)

        try await labels.reset()
        await remote.complete(
            load: 1,
            with: [Label(id: 1, text: "obsolete")]
        )

        await #expect(throws: CancellationError.self) {
            try await load.value
        }
        #expect(labels.isLoaded == false)
        #expect(labels.value == .unavailable)
    }

    @Test("A reset removes persistence and memory")
    func localInclusiveReset() async throws {
        let existing = Label(id: 1, text: "one")
        let writes = PersistenceGate<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                [existing]
            } persist: { snapshot in
                await writes.persist(snapshot)
            }
        )
        try await labels.load()

        let mutation = Task {
            try await labels.reset()
        }
        await writes.waitForWrites(1)

        #expect(labels.isLoaded == false)
        #expect(labels.value == .unavailable)
        #expect(await writes.snapshots == [nil])

        await writes.complete(write: 1)
        try await mutation.value

        #expect(labels.isLoaded == false)
        #expect(labels.value == .unavailable)
        #expect(labels.error == nil)
    }

    @Test("A failed reset restores the snapshot and its prior load error")
    func localInclusiveResetFailure() async throws {
        let existing = Label(id: 1, text: "existing")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                [existing]
            } persist: { snapshot in
                guard snapshot != nil else {
                    throw TestError.failed
                }
            },
            remote: RemoteSource { throw TestError.refresh }
        )
        try await labels.load()
        await #expect(throws: TestError.refresh) { try await labels.load(using: .remote) }
        var updates = labels.makeAsyncIterator()
        _ = await updates.next()

        await #expect(throws: TestError.self) {
            try await labels.reset()
        }

        #expect(try labels.value.get().elements == [existing])
        #expect(labels.isLoaded)
        #expect(labels.error as? TestError == .refresh)
        var update = await updates.next()
        if case .unavailable? = update?.value, update?.error == nil { update = await updates.next() }
        guard case .available(let snapshot)? = (update)?.value else {
            Issue.record("Expected the snapshot restored after the failed reset")
            return
        }
        #expect(snapshot == [existing])
    }

    @Test("An invalidation signal resets the published snapshot and its in-memory source")
    func invalidationSignal() async throws {
        let (events, continuation) = AsyncStream<Void>.makeStream()
        let labels = Bucket(Labels.self, local: .inMemory(initialValue: .available([])) { events }, mutate: editItems)
        try await labels.load()
        try await labels.mutate(.put(Label(id: 1, text: "one")))

        continuation.yield()
        while labels.isLoaded {
            await Task.yield()
        }
        continuation.finish()

        try await labels.load()
        #expect(publishedSnapshot(of: labels.latest) == nil)
        #expect(labels.value == .unavailable)
    }

    @Test("NotificationCenter can provide invalidation events")
    func notificationInvalidation() async throws {
        let name = Notification.Name("ContinuumTests.notificationInvalidation")
        let labels = Bucket(
            Labels.self,
            local: .inMemory(initialValue: .available([Label(id: 1, text: "one")])) {
                NotificationCenter.default.notifications(named: name)
            }
        )
        try await labels.load()

        for _ in 0..<100 where labels.isLoaded {
            NotificationCenter.default.post(name: name, object: nil)
            try await Task.sleep(for: .milliseconds(10))
        }

        #expect(!labels.isLoaded)
        try await labels.load()
        #expect(publishedSnapshot(of: labels.latest) == nil)
        #expect(labels.value == .unavailable)
    }
}

private func publishedSnapshot<Value>(of update: Update<Value>) -> Value? {
    guard case .available(let value) = update.value else { return nil }
    return value
}

private enum TestError: Error {
    case failed
    case refresh
}

private actor Counter {
    private(set) var value = 0
    private var waiters: [CheckedContinuation<Void, Never>] = []

    func increment() {
        value += 1
        let waiters = waiters
        self.waiters.removeAll()
        for waiter in waiters {
            waiter.resume()
        }
    }

    func waitUntilIncremented() async {
        guard value == 0 else { return }
        await withCheckedContinuation { continuation in
            waiters.append(continuation)
        }
    }
}

private actor PartitionCounter<Partition: Hashable & Sendable> {
    private var values: [Partition: Int] = [:]

    func increment(_ partition: Partition) {
        values[partition, default: 0] += 1
    }

    func value(for partition: Partition) -> Int {
        values[partition, default: 0]
    }
}

private actor SnapshotRecorder<Snapshot: Sendable> {
    private(set) var snapshots: [Snapshot?] = []
    private var waiters:
        [(count: Int, continuation: CheckedContinuation<Void, Never>)] = []

    func record(_ snapshot: Snapshot?) {
        snapshots.append(snapshot)
        resumeWaiters()
    }

    func waitForSnapshots(_ count: Int) async {
        guard snapshots.count < count else { return }

        await withCheckedContinuation { continuation in
            waiters.append((count, continuation))
        }
    }

    private func resumeWaiters() {
        let ready = waiters.filter { $0.count <= snapshots.count }
        waiters.removeAll { $0.count <= snapshots.count }
        for waiter in ready {
            waiter.continuation.resume()
        }
    }
}

private actor StringRecorder {
    private(set) var values: [String] = []

    func record(_ value: String) {
        values.append(value)
    }
}

private actor PersistenceGate<Snapshot: Sendable> {
    private(set) var snapshots: [Snapshot?] = []
    private var writes: [Int: CheckedContinuation<Void, Never>] = [:]
    private var waiters:
        [(count: Int, continuation: CheckedContinuation<Void, Never>)] = []

    var writeCount: Int {
        snapshots.count
    }

    func persist(_ snapshot: Snapshot?) async {
        snapshots.append(snapshot)
        let write = snapshots.count
        resumeWaiters()

        await withCheckedContinuation { continuation in
            writes[write] = continuation
        }
    }

    func waitForWrites(_ count: Int) async {
        guard writeCount < count else { return }

        await withCheckedContinuation { continuation in
            waiters.append((count, continuation))
        }
    }

    func complete(write: Int) {
        writes.removeValue(forKey: write)?.resume()
    }

    private func resumeWaiters() {
        let ready = waiters.filter { $0.count <= writeCount }
        waiters.removeAll { $0.count <= writeCount }
        for waiter in ready {
            waiter.continuation.resume()
        }
    }
}

private actor SnapshotGate<Snapshot: Sendable> {
    private(set) var loadCount = 0
    private var loads: [Int: CheckedContinuation<Snapshot, Never>] = [:]
    private var waiters:
        [(count: Int, continuation: CheckedContinuation<Void, Never>)] = []

    func load() async -> Snapshot {
        loadCount += 1
        let load = loadCount
        resumeWaiters()

        return await withCheckedContinuation { continuation in
            loads[load] = continuation
        }
    }

    func waitForLoads(_ count: Int) async {
        guard loadCount < count else { return }

        await withCheckedContinuation { continuation in
            waiters.append((count, continuation))
        }
    }

    func complete(load: Int, with snapshot: Snapshot) {
        loads.removeValue(forKey: load)?.resume(returning: snapshot)
    }

    private func resumeWaiters() {
        let ready = waiters.filter { $0.count <= loadCount }
        waiters.removeAll { $0.count <= loadCount }
        for waiter in ready {
            waiter.continuation.resume()
        }
    }
}
