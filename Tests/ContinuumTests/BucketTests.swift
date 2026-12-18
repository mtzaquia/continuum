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
        var runs: IdentifiedArrayOf<Run>
    }

    nonisolated private enum Purpose: Hashable, Sendable {
        case buy
        case sell
    }

    @Test("Local pagination reuses its window until a local reload or reset", arguments: BucketForm.allCases)
    func localPages(form: BucketForm) async throws {
        let reads = Counter()
        let feed = Bucket([Int].self, local: .initial {
            await reads.increment()
            return Page(value: [await reads.value], next: 2)
        } next: { cursor in
            Page(value: [1, cursor], next: nil)
        }).tested(as: form)
        let source: any Source<[Int]> & Paginating & LocalLoading = feed
        let child = Composition { Input(source) } transform: { $0 }
        do {
            try await source.loadNext()
            Issue.record("A page requires an initial read")
        } catch ContinuumError.initialPageNotLoaded {}
        #expect(source.error == nil)
        await child.load()
        #expect(child.value == .available([1]))
        try await source.loadNext()
        try await source.loadNext()
        await child.load()
        #expect(child.value == .available([1, 1, 2]))
        #expect(!source.pagination.hasNextPage)
        #expect(await reads.value == 1)

        await child.load(using: .remoteWhenAvailable)
        #expect(child.value == .available([2]))
        #expect(source.pagination.hasNextPage)
        await source.load(using: .local)
        #expect(source.value == .available([3]))
        try await feed.reset()
        #expect(source.value == .unavailable)
        #expect(!source.pagination.hasNextPage)
        await source.load()
        #expect(source.value == .available([4]))
    }

    @Test("Local retries preserve the cursor and separate page failures from refresh failures",
          arguments: BucketForm.allCases)
    func localPageRetry(form: BucketForm) async throws {
        let reads = Counter()
        let pages = Counter()
        let feed = Bucket(local: .initial {
            await reads.increment()
            switch await reads.value {
            case 2: throw TestError.refresh
            case 3: throw CancellationError()
            default: return Page(value: [1], next: 2)
            }
        } next: { cursor in
            await pages.increment()
            if await pages.value == 1 { throw TestError.failed }
            return Page(value: [cursor], next: nil)
        }).tested(as: form)
        await feed.load()
        await feed.load(using: .local)
        await feed.load(using: .local)
        #expect(feed.error as? TestError == .refresh)
        await #expect(throws: TestError.failed) { try await feed.loadNext() }
        #expect(feed.value == .available([1]))
        #expect(feed.pagination.hasNextPage)
        #expect(feed.error as? TestError == .refresh)
        try await feed.loadNext()
        #expect(feed.value == .available([1, 2]))
        #expect(feed.error as? TestError == .refresh)
        await feed.load(using: .local)
        #expect(feed.error == nil)
        #expect(feed.value == .available([1]))
    }

    @Test("Local indexed pages merge into the edited window and leave the query unchanged",
          arguments: BucketForm.allCases)
    func localIndexedPages(form: BucketForm) async throws {
        let feed = Bucket(Labels.self, local: .initial {
            Page(value: [Label(id: 1, text: "one"), Label(id: 2, text: "two")], next: 3)
        } next: { id in
            Page(value: [Label(id: 2, text: "updated"), Label(id: id, text: "three")], next: nil)
        }, mutations: TestEdits<_, Label>(
            edit: .update(id: \.id) { _, label in label }
        )).tested(as: form)
        await feed.load()
        try await feed.mutations.edit(Label(id: 1, text: "edited"))
        try await feed.loadNext()
        #expect(try feed.value.get().map(\.text) == ["edited", "updated", "three"])
        await feed.load(using: .local)
        #expect(try feed.value.get().map(\.text) == ["one", "two"])
    }

    @Test("Local nested pages preserve sibling fields and invalidate together", arguments: BucketForm.allCases)
    func localNestedPages(form: BucketForm) async throws {
        nonisolated struct Feed: Sendable, Equatable {
            var title: String
            var rows: [Int]
        }
        let (events, signal) = AsyncStream<Void>.makeStream()
        defer { signal.finish() }
        let feed = Bucket(Feed.self, local: .initial(appending: \.rows, invalidationSignal: { events }) {
            Page(value: Feed(title: "first", rows: [1]), next: 2)
        } next: { cursor in
            Page(value: Feed(title: "later", rows: [cursor]), next: 3)
        }).tested(as: form)
        await feed.load()
        try await feed.loadNext()
        var updates = feed.makeAsyncIterator()
        #expect(await updates.next()?.value == .available(Feed(title: "first", rows: [1, 2])))
        #expect(feed.pagination.hasNextPage)
        signal.yield(())
        #expect(await updates.next()?.value == .unavailable)
        #expect(!feed.pagination.hasNextPage)
    }

    @Test("An explicit local restart supersedes a pending page", arguments: BucketForm.allCases)
    func restartLocalFeed(form: BucketForm) async throws {
        let page = SnapshotGate<[Int]>()
        let feed = Bucket(local: .initial {
            Page(value: [1], next: 2)
        } next: { _ in
            Page(value: await page.load(), next: nil)
        }).tested(as: form)
        await feed.load()
        let pending = Task { try await feed.loadNext() }
        await page.waitForLoads(1)
        #expect(!feed.isLoading)
        #expect(feed.pagination.isLoadingNextPage)
        await feed.load(using: .local)
        await page.complete(load: 1, with: [2])
        await #expect(throws: CancellationError.self) { try await pending.value }
        #expect(feed.value == .available([1]))
        #expect(feed.pagination.hasNextPage)
        #expect(!feed.pagination.isLoadingNextPage)
    }

    @Test("A singleton bucket stores and removes its value", arguments: BucketForm.allCases)
    func singletonMemory(form: BucketForm) async throws {
        let count = Bucket(Int.self, local: LocalSource.testStore { 0 }, mutations: ValueEdits()).tested(as: form)

        #expect(count.value == .unavailable)
        #expect(count.isLoaded == false)

        await count.load()
        try await count.mutations.write(.available(3))

        #expect(count.value == .available(3))
        #expect(count.isLoaded)

        try await count.mutations.write(.unavailable)

        #expect(count.value == .unavailable)
        #expect(count.isLoaded == false)
    }

    @Test("A stored value participates in observation tracking", arguments: BucketForm.allCases)
    func observation(form: BucketForm) async throws {
        let count = Bucket(Int.self, local: LocalSource.testStore { 0 }, mutations: ValueEdits()).tested(as: form)
        await count.load()

        try await confirmation { changed in
            withObservationTracking {
                _ = count.value
            } onChange: {
                changed()
            }

            try await count.mutations.write(.available(1))
        }
    }

    @Test("Updates emit an established snapshot immediately", arguments: BucketForm.allCases)
    func updatesEmitEstablishedSnapshot(form: BucketForm) async {
        let expected = Label(id: 1, text: "one")
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [expected] }).tested(as: form)
        await labels.load()
        var updates = labels.makeAsyncIterator()

        guard case .available(let snapshot)? = (await updates.next())?.value else {
            Issue.record("Expected the established snapshot")
            return
        }
        #expect(snapshot == [expected])
    }

    @Test("Updates emit reset while the bucket remains unavailable", arguments: BucketForm.allCases)
    func updatesEmitReset(form: BucketForm) async throws {
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [Label(id: 1, text: "before")] }).tested(as: form)
        await labels.load()
        var updates = labels.makeAsyncIterator()
        _ = await updates.next()

        try await labels.reset()

        guard let update = await updates.next(), case .unavailable = update.value, update.error == nil else {
            Issue.record("Expected reset")
            return
        }
    }

    @Test("An indexed subscript returns the model", arguments: BucketForm.allCases)
    func indexedSubscript(form: BucketForm) async throws {
        let label = Label(id: 7, text: "seven")
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [label] }).tested(as: form)

        await labels.load()

        #expect(labels[7] == .available(label))
        #expect(try labels.value.get()[id: 7] == label)
    }

    @Test("Removing the final indexed value emits loaded empty", arguments: BucketForm.allCases)
    func indexedRemovalRemainsAvailable(form: BucketForm) async throws {
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [Label(id: 1, text: "one")] }, mutations: ItemEdits())
            .tested(as: form)
        await labels.load()
        var updates = labels.makeAsyncIterator()
        _ = await updates.next()

        try await labels.mutations.delete(1)

        #expect(labels.isLoaded)
        #expect(labels.value == .available([]))
        guard case .available(let snapshot)? = (await updates.next())?.value else {
            Issue.record("Expected a successful empty snapshot")
            return
        }
        #expect(snapshot.isEmpty)
    }

    @Test("The snapshot type provides context for the remote source", arguments: BucketForm.allCases)
    func singletonRemoteSourceInference(form: BucketForm) async {
        let count = Bucket(Int.self, remote: .snapshot { 42 }).tested(as: form)

        await count.load()
        let value = count.value

        #expect(value == .available(42))
        #expect(count.value == .available(42))
        #expect(count.isLoaded)
    }

    @Test("An indexed source loads the complete snapshot atomically", arguments: BucketForm.allCases)
    func indexedRemoteSourceInference(form: BucketForm) async throws {
        let labels = Bucket(
            Labels.self,
            remote: .snapshot {
                [
                    Label(id: 2, text: "two"),
                    Label(id: 1, text: "one"),
                ]
            }
        ).tested(as: form)

        await labels.load()
        let snapshot = try? labels.value.get()

        #expect(snapshot?.map(\.id) == [2, 1])
        #expect(try labels.value.get().ids == [2, 1])
        #expect(labels[1].map(\.text) == .available("one"))
        #expect(labels.isLoaded)
    }

    @Test("The partition initializer establishes independent snapshots", arguments: BucketForm.allCases)
    func partitionedSnapshots(form: BucketForm) async {
        let requested = PartitionCounter<Purpose>()
        let labels = Partitioned { (purpose: Purpose) in
            Bucket(
                Labels.self,
                remote: .snapshot {
                    await requested.increment(purpose)
                    switch purpose {
                    case .buy:
                        return [Label(id: 1, text: "buy")]
                    case .sell:
                        return [Label(id: 2, text: "sell")]
                    }
                }
            ).tested(as: form)
        }

        let buying = labels[.buy]
        let selling = labels[.sell]

        #expect(buying === labels[.buy])
        #expect(buying.isLoaded == false)
        #expect(selling.isLoaded == false)

        await buying.load()

        #expect(buying.isLoaded)
        #expect(buying[1].map(\.text) == .available("buy"))
        #expect(selling.isLoaded == false)
        #expect(selling.value == .unavailable)

        await selling.load()

        #expect(selling.isLoaded)
        #expect(selling[2].map(\.text) == .available("sell"))
        #expect(await requested.value(for: .buy) == 1)
        #expect(await requested.value(for: .sell) == 1)
    }

    @Test("Update streams are scoped to a partition lifetime", arguments: BucketForm.allCases)
    func partitionedUpdates(form: BucketForm) async throws {
        let labels = Partitioned { (_: Purpose) in
            Bucket(
                Labels.self,
                local: LocalSource.testStore { [Label(id: 1, text: "buy")] }
            ).tested(as: form)
        }
        let buying = labels[.buy]
        let selling = labels[.sell]
        var buyingUpdates = buying.makeAsyncIterator()

        #expect(buying === labels[.buy])

        await buying.load()
        _ = await buyingUpdates.next()
        try await buying.reset()

        guard let update = await buyingUpdates.next(), case .unavailable = update.value, update.error == nil else {
            Issue.record("Expected the selected partition to reset")
            return
        }
        #expect(selling.isLoaded == false)
    }

    @Test("A composition combines buckets and selected partitions", arguments: BucketForm.allCases)
    func combinedUpdates(form: BucketForm) async throws {
        let count = Bucket(Int.self, local: LocalSource.testStore { 2 }).tested(as: form)
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [Label(id: 1, text: "one")] }).tested(as: form)
        let subscriptions = Partitioned { (_: Purpose) in
            Bucket(
                Subscription.self,
                local: LocalSource.testStore { Subscription(plan: "plus", runs: []) }
            ).tested(as: form)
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

        await count.load()
        await labels.load()
        await subscription.load()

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

    @Test("A refresh does not republish the established snapshot", arguments: BucketForm.allCases)
    func updatesIgnoreRefreshBookkeeping(form: BucketForm) async {
        let gate = SnapshotGate<Labels>()
        let labels = Bucket(
            Labels.self,
            remote: .snapshot {
                await gate.load()
            }
        ).tested(as: form)

        let initialLoad = Task {
            await labels.load(using: .remote)
        }
        await gate.waitForLoads(1)
        await gate.complete(
            load: 1,
            with: [Label(id: 1, text: "before")]
        )
        await initialLoad.value

        var updates = labels.makeAsyncIterator()
        _ = await updates.next()

        let refresh = Task {
            await labels.load(using: .remote)
        }
        await gate.waitForLoads(2)
        await gate.complete(
            load: 2,
            with: [Label(id: 2, text: "after")]
        )
        await refresh.value

        guard case .available(let snapshot)? = (await updates.next())?.value else {
            Issue.record("Expected the refreshed snapshot")
            return
        }
        #expect(snapshot.map(\.text) == ["after"])
    }

    @Test("A loaded empty partition does not load another partition", arguments: BucketForm.allCases)
    func partitionedEmptyState(form: BucketForm) async {
        let labels = Partitioned { (_: Purpose) in
            Bucket(
                Labels.self,
                remote: .snapshot { [] }
            ).tested(as: form)
        }

        await labels[.buy].load()

        #expect(labels[.buy].isLoaded)
        #expect(labels[.buy].value == .available([]))
        #expect(labels[.sell].isLoaded == false)
        #expect(labels[.sell].value == .unavailable)
    }

    @Test("Partition mutations remain scoped to the selected list", arguments: BucketForm.allCases)
    func partitionedMutations(form: BucketForm) async throws {
        let labels = Partitioned { (_: Purpose) in
            Bucket(
                Labels.self,
                local: LocalSource.testStore { [] },
                mutations: ItemEdits()
            ).tested(as: form)
        }

        await labels[.buy].load()
        await labels[.sell].load()
        try await labels[.buy].mutations.put(Label(id: 1, text: "buy"))
        try await labels[.sell].mutations.put(Label(id: 1, text: "sell"))

        #expect(labels[.buy][1].map(\.text) == .available("buy"))
        #expect(labels[.sell][1].map(\.text) == .available("sell"))

        try await labels[.buy].mutations.delete(1)

        #expect(labels[.buy].isLoaded)
        #expect(labels[.buy].value == .available([]))
        #expect(labels[.sell][1].map(\.text) == .available("sell"))
    }

    @Test("Loads coalesce within a partition but not across partitions", arguments: BucketForm.allCases)
    func partitionedCoalescing(form: BucketForm) async throws {
        let counter = PartitionCounter<Purpose>()
        let labels = Partitioned { (purpose: Purpose) in
            Bucket(
                Labels.self,
                remote: .snapshot {
                    await counter.increment(purpose)
                    try await Task.sleep(for: .milliseconds(20))
                    return [Label(id: purpose == .buy ? 1 : 2, text: "loaded")]
                }
            ).tested(as: form)
        }

        async let firstBuy = labels[.buy].load()
        async let secondBuy = labels[.buy].load()
        async let sell = labels[.sell].load()
        _ = await (firstBuy, secondBuy, sell)

        #expect(await counter.value(for: .buy) == 1)
        #expect(await counter.value(for: .sell) == 1)
    }

    @Test("A selected partition participates in observation tracking", arguments: BucketForm.allCases)
    func partitionObservation(form: BucketForm) async throws {
        let labels = Partitioned { (_: Purpose) in
            Bucket(
                Labels.self,
                local: LocalSource.testStore { [] },
                mutations: ItemEdits()
            ).tested(as: form)
        }
        let buying = labels[.buy]
        await buying.load()

        try await confirmation { changed in
            withObservationTracking {
                _ = buying.value
            } onChange: {
                changed()
            }

            try await buying.mutations.put(Label(id: 1, text: "buy"))
        }
    }

    @Test("Mutations persist normalized atomic snapshots", arguments: BucketForm.allCases)
    func mutationPersistence(form: BucketForm) async throws {
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                []
            } write: { snapshot in
                await writes.record(snapshot)
            },
            mutations: ItemEdits()
        ).tested(as: form)
        await labels.load()

        try await labels.mutations.put(Label(id: 1, text: "one"))
        try await labels.mutations.put(Label(id: 2, text: "two"))
        try await labels.mutations.delete(1)
        try await labels.mutations.delete(2)

        let snapshots = await writes.snapshots
        #expect(snapshots.count == 4)
        #expect(snapshots[0]?.map(\.id) == [1])
        #expect(snapshots[1]?.map(\.id) == [1, 2])
        #expect(snapshots[2]?.map(\.id) == [2])
        #expect(snapshots[3]?.isEmpty == true)
        #expect(labels.isLoaded)
        #expect(labels.value == .available([]))
    }

    @Test("Remote mutations publish locally before remote reconciliation", arguments: BucketForm.allCases)
    func remoteMutations(form: BucketForm) async throws {
        let calls = StringRecorder()
        let writes = SnapshotRecorder<Labels>()
        let remoteStores = SnapshotRecorder<Label>()
        let submitted = Label(id: 1, text: "draft")
        let authoritative = Label(id: 1, text: "published")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                []
            } write: { snapshot in
                await calls.record("local")
                await writes.record(snapshot)
            },
            remote: .snapshot { Labels() },
            mutations: SaveAndRemove(
                save: .update { _, _ in .available([submitted]) } remote: { _ in
                    await remoteStores.record(submitted)
                    await calls.record("remote store")
                    return .updated(.available([authoritative]))
                },
                remove: .update { current, _ in .available(current.filter { $0.id != authoritative.id }) } remote: { _ in
                    await calls.record("remote remove")
                    return .acknowledged
                }
            )
        ).tested(as: form)
        await labels.load()

        try await labels.mutations.save()

        #expect(try labels.value.get().elements == [authoritative])
        #expect(await remoteStores.snapshots == [submitted])
        #expect(await calls.values == ["local", "remote store", "local"])
        #expect(await writes.snapshots == [[submitted], [authoritative]])

        try await labels.mutations.remove()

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

    @Test("Reset keeps a running request's outcome and discards its snapshot edits",
          arguments: BucketForm.allCases, [false, true])
    func resetDuringMutation(form: BucketForm, fails: Bool) async throws {
        let remoteStore = SnapshotGate<Label>()
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                []
            } write: { snapshot in
                await writes.record(snapshot)
            },
            remote: .snapshot { Labels() },
            mutations: RemoteEdits<_, Label, Void>(
                edit: .update { _, draft in .available([draft]) } remote: { _ in
                    let response = await remoteStore.load()
                    try Task.checkCancellation()
                    if fails { throw TestError.failed }
                    return .updated(.available([response]))
                }
            )
        ).tested(as: form)
        await labels.load()
        let mutation = Task {
            try await labels.mutations.edit(Label(id: 1, text: "draft"))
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
                == [[Label(id: 1, text: "draft")], [], nil]
        )
        #expect(labels.isLoaded == false)
        #expect(labels.value == .unavailable)
        #expect(labels.error == nil)
    }

    @Test("An authoritative remote identifier replaces the submitted entry", arguments: BucketForm.allCases)
    func authoritativeRemoteIdentifier(form: BucketForm) async throws {
        let existing = Label(id: 1, text: "existing")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.testStore {
                [existing]
            },
            remote: .snapshot { Labels() },
            mutations: RemoteEdits<_, Label, Void>(
                edit: .update(id: \.id) { _, draft in
                    draft
                } remote: { _ in
                    .updated(Label(id: 2, text: "created"))
                }
            )
        ).tested(as: form)
        await labels.load()

        try await labels.mutations.edit(Label(id: 1, text: "draft"))

        #expect(try labels.value.get().ids == [2])
        #expect(labels[1] == .unavailable)
        #expect(labels[2].map(\.text) == .available("created"))
    }

    @Test("A remote acknowledgment retains the optimistic value", arguments: BucketForm.allCases)
    func voidRemoteStore(form: BucketForm) async throws {
        let stored = SnapshotRecorder<Int>()
        let removed = Counter()
        let count = Bucket(
            Int.self, local: LocalSource.testStore { 0 },
            remote: .unexpectedRefresh,
            mutations: SaveAndRemove(
                save: .update { _, _ in .available(3) } remote: { _ in
                    await stored.record(3)
                    return .acknowledged
                },
                remove: .update { _, _ in .unavailable } remote: { _ in
                    await removed.increment()
                    return .acknowledged
                }
            )
        ).tested(as: form)
        await count.load()

        try await count.mutations.save()

        #expect(count.value == .available(3))
        #expect(await stored.snapshots == [3])

        try await count.mutations.remove()

        #expect(count.value == .unavailable)
        #expect(count.isLoaded == false)
        #expect(await removed.value == 1)
    }

    @Test("A failed remote store rolls back local and memory state", arguments: BucketForm.allCases)
    func remoteStoreFailure(form: BucketForm) async throws {
        let writes = SnapshotRecorder<Labels>()
        let remoteStore = SnapshotGate<Label>()
        let existing = Label(id: 1, text: "existing")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                [existing]
            } write: { snapshot in
                await writes.record(snapshot)
            },
            remote: .snapshot { Labels() },
            mutations: RemoteEdits<_, Label, Void>(
                edit: .update { current, label in .available(current + [label]) } remote: { _ in
                    _ = await remoteStore.load()
                    throw TestError.failed
                }
            )
        ).tested(as: form)
        await labels.load()

        let mutation = Task {
            try await labels.mutations.edit(Label(id: 2, text: "new"))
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
        if case .available(let snapshot) = labels.value {
            #expect(snapshot == [existing])
        } else { Issue.record("Expected the snapshot restored by rollback") }
    }

    @Test("A failed remote mutation while unloaded only throws to the caller", arguments: BucketForm.allCases)
    func unloadedMutationFailure(form: BucketForm) async {
        let writes = SnapshotRecorder<Int>()
        let count = Bucket(
            Int.self,
            local: LocalSource.optionalFixture { nil } write: { snapshot in
                await writes.record(snapshot)
            },
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { _, value in
                    Issue.record("The local edit should be skipped on an unloaded bucket")
                    return .available(value)
                } remote: { _ in
                    throw TestError.failed
                }
            )
        ).tested(as: form)
        await #expect(throws: TestError.self) {
            try await count.mutations.edit(1)
        }
        #expect(await writes.snapshots.isEmpty)
        #expect(count.value == .unavailable)
        #expect(count.error == nil)
        if case .unavailable = count.value, count.error == nil {} else { Issue.record("Expected the original unavailable outcome") }
    }

    @Test("A failed remote remove rolls back local and memory state", arguments: BucketForm.allCases)
    func remoteRemoveFailure(form: BucketForm) async throws {
        let writes = SnapshotRecorder<Labels>()
        let remoteRemove = SnapshotGate<Void>()
        let existing = Label(id: 1, text: "existing")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                [existing]
            } write: { snapshot in
                await writes.record(snapshot)
            },
            remote: .snapshot { Labels() },
            mutations: RemoteEdits<_, Int, Void>(
                edit: .update { current, id in .available(current.filter { $0.id != id }) } remote: { _ in
                    await remoteRemove.load()
                    throw TestError.failed
                }
            )
        ).tested(as: form)
        await labels.load()

        let mutation = Task {
            try await labels.mutations.edit(existing.id)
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

    @Test("A rejected write restores the publication without another write or a remote call",
          arguments: BucketForm.allCases)
    func rejectedOptimisticWrite(form: BucketForm) async throws {
        let remoteStores = Counter()
        let localWrites = Counter()
        let existing = Label(id: 1, text: "existing")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                [existing]
            } write: { _ in
                await localWrites.increment()
                if await localWrites.value == 1 {
                    throw TestError.failed
                }
            },
            remote: .snapshot { Labels() },
            mutations: RemoteEdits<_, Label, Void>(
                edit: .update { current, label in .available(current + [label]) } remote: { _ in
                    await remoteStores.increment()
                    return .acknowledged
                }
            )
        ).tested(as: form)
        await labels.load()

        await #expect(throws: TestError.self) {
            try await labels.mutations.edit(Label(id: 2, text: "remote"))
        }

        #expect(await remoteStores.value == 0)
        #expect(await localWrites.value == 1)
        #expect(try labels.value.get().elements == [existing])
        #expect(labels.error == nil)
    }

    @Test("Removing a singleton persists an absent snapshot", arguments: BucketForm.allCases)
    func singletonPersistenceRemoval(form: BucketForm) async throws {
        let writes = SnapshotRecorder<Int>()
        let count = Bucket(
            Int.self,
            local: LocalSource.optionalFixture {
                0
            } write: { snapshot in
                await writes.record(snapshot)
            },
            mutations: ValueEdits()
        ).tested(as: form)
        await count.load()

        try await count.mutations.write(.available(3))
        try await count.mutations.write(.unavailable)

        let snapshots = await writes.snapshots
        #expect(snapshots.count == 2)
        #expect(snapshots[0] == 3)
        #expect(snapshots[1] == nil)
        #expect(count.isLoaded == false)
    }

    @Test("Concurrent mutations derive snapshots serially", arguments: BucketForm.allCases)
    func concurrentMutationPersistence(form: BucketForm) async throws {
        let writes = PersistenceGate<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                []
            } write: { snapshot in
                await writes.persist(snapshot)
            },
            mutations: ItemEdits()
        ).tested(as: form)
        await labels.load()

        let first = Task {
            try await labels.mutations.put(Label(id: 1, text: "one"))
        }
        await writes.waitForWrites(1)

        let second = Task {
            try await labels.mutations.put(Label(id: 2, text: "two"))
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

    @Test("Coalesced remote loading writes through once", arguments: BucketForm.allCases)
    func remoteWriteThroughCoalescing(form: BucketForm) async throws {
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                nil
            } write: { snapshot in
                await writes.record(snapshot)
            },
            remote: .snapshot {
                try await Task.sleep(for: .milliseconds(20))
                return [Label(id: 1, text: "remote")]
            }
        ).tested(as: form)

        async let first = labels.load()
        async let second = labels.load()
        _ = await (first, second)

        #expect(await writes.snapshots.count == 1)
        #expect(labels[1].map(\.text) == .available("remote"))
    }

    @Test("A cancelled local read leaves the bucket idle without falling back to remote",
          arguments: BucketForm.allCases)
    func cancelledLocalRead(form: BucketForm) async {
        let bucket = Bucket(
            Int.self,
            local: .read { throw CancellationError() } write: { $0.cacheValue },
            remote: .snapshot {
                Issue.record("A cancelled read is not a cache miss")
                return 1
            }
        ).tested(as: form)

        await confirmation(expectedCount: 0) { changed in
            withObservationTracking { _ = (bucket.value, bucket.error) } onChange: { changed() }
            await bucket.load()
        }
        #expect(!bucket.isLoading)
        #expect(bucket.value == .unavailable)
        #expect(bucket.error == nil)
    }

    @Test("A cancelled fetch or write preserves the snapshot and any previous error",
          arguments: BucketForm.allCases, combinations([false, true], [false, true]))
    func cancelledSnapshotSource(form: BucketForm, pair: (Bool, Bool)) async {
        let (duringWrite, priorFailure) = pair
        let attempts = Counter()
        let bucket = Bucket(
            Int.self,
            local: .read { .available(1) } write: { _ in throw CancellationError() },
            remote: .snapshot {
                await attempts.increment()
                if priorFailure, await attempts.value == 1 { throw TestError.refresh }
                if !duringWrite { throw CancellationError() }
                return 2
            }
        ).tested(as: form)
        await bucket.load(using: .local)
        if priorFailure { await bucket.load(using: .remote) }

        await confirmation(expectedCount: 0) { changed in
            withObservationTracking { _ = (bucket.value, bucket.error) } onChange: { changed() }
            await bucket.load(using: .remote)
        }
        #expect(!bucket.isLoading)
        #expect(bucket.value == .available(1))
        if priorFailure {
            #expect(bucket.error as? TestError == .refresh)
        } else {
            #expect(bucket.error == nil)
        }
        #expect(await attempts.value == (priorFailure ? 2 : 1))
    }

    @Test("A cancelled next-page fetch still throws and preserves the cursor", arguments: BucketForm.allCases)
    func cancelledPageSource(form: BucketForm) async {
        let bucket = Bucket(
            [Int].self,
            remote: .initial { Page(value: [1], next: 2) } next: { _ in throw CancellationError() }
        ).tested(as: form)
        await bucket.load()
        await #expect(throws: CancellationError.self) { try await bucket.loadNext() }
        #expect(bucket.value == .available([1]))
        #expect(bucket.error == nil)
        #expect(bucket.pagination.hasNextPage)
        #expect(!bucket.pagination.isLoadingNextPage)
    }

    @Test("A first load failure emits unavailability with the error", arguments: BucketForm.allCases)
    func remotePersistenceFailure(form: BucketForm) async {
        let response = SnapshotGate<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                nil
            } write: { _ in
                throw TestError.failed
            },
            remote: .snapshot { await response.load() }
        ).tested(as: form)

        let waitingUpdate = Task {
            var updates = labels.makeAsyncIterator()
            return await updates.next()
        }
        let loading = Task { await labels.load() }
        await response.waitForLoads(1)
        await response.complete(load: 1, with: [Label(id: 1, text: "remote")])
        await loading.value

        #expect(labels.isLoaded == false)
        #expect(labels.value == .unavailable)
        #expect(labels.error is TestError)
        let failed = await waitingUpdate.value
        guard case .unavailable? = failed?.value else {
            Issue.record("Expected an unavailable snapshot on the stream")
            return
        }
        #expect(failed?.error is TestError)
    }

    @Test("Initial load and retry failures each publish unavailability with their error",
          arguments: BucketForm.allCases)
    func initialLoadRetryFailure(form: BucketForm) async {
        let attempts = Counter()
        let bucket = Bucket(
            Int.self,
            remote: .snapshot {
                await attempts.increment()
                if await attempts.value == 1 { throw TestError.failed }
                throw TestError.refresh
            }
        ).tested(as: form)

        for expectedError in [TestError.failed, .refresh] {
            await bucket.load()

            #expect(bucket.value == .unavailable)
            #expect(bucket.error as? TestError == expectedError)
        }
    }

    @Test("A remote persistence failure retains an established empty snapshot", arguments: BucketForm.allCases)
    func remotePersistenceFailureWithSnapshot(form: BucketForm) async throws {
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture { Labels() } write: { _ in throw TestError.failed },
            remote: .snapshot { [Label(id: 1, text: "remote")] }
        ).tested(as: form)
        await labels.load()
        #expect((try? labels.value.get())?.isEmpty == true)
        await confirmation(expectedCount: 0) { valueChanged in
            withObservationTracking { _ = labels.value } onChange: { valueChanged() }
            await confirmation { errorChanged in
                withObservationTracking { _ = labels.error } onChange: { errorChanged() }
                await labels.load(using: .remote)
            }
        }
        #expect(labels.isLoaded)
        #expect(labels.error is TestError)
        if case .available(let snapshot) = labels.value {
            #expect(snapshot.isEmpty)
        } else { Issue.record("Expected the empty local snapshot") }
    }

    @Test("Indexed values preserve insertion order", arguments: BucketForm.allCases)
    func insertionOrder(form: BucketForm) async throws {
        let labels = Bucket(Labels.self, local: LocalSource.testStore { [] }, mutations: ItemEdits()).tested(as: form)

        #expect(labels.value == .unavailable)
        #expect(labels.isLoaded == false)

        await labels.load()
        try await labels.mutations.put(Label(id: 3, text: "three"))
        try await labels.mutations.put(Label(id: 1, text: "one"))
        try await labels.mutations.put(Label(id: 2, text: "two"))

        #expect(try labels.value.get().count == 3)
        #expect(try labels.value.get().ids == [3, 1, 2])
        #expect(try labels.value.get().map(\.text) == ["three", "one", "two"])

        try await labels.mutations.put(Label(id: 1, text: "ONE"))

        #expect(try labels.value.get().ids == [3, 1, 2])
        #expect(try labels.value.get().map(\.text) == ["three", "ONE", "two"])

        try await labels.mutations.delete(1)
        try await labels.mutations.put(Label(id: 1, text: "one-again"))

        #expect(try labels.value.get().ids == [3, 2, 1])
        #expect(try labels.value.get().map(\.text) == ["three", "two", "one-again"])
    }

    @Test("Duplicate indices retain first position and last value", arguments: BucketForm.allCases)
    func sourceDuplicateNormalization(form: BucketForm) async throws {
        let labels = Bucket(
            Labels.self,
            local: LocalSource.testStore {
                Labels([
                    Label(id: 1, text: "first"),
                    Label(id: 2, text: "second"),
                    Label(id: 1, text: "replacement"),
                ], uniquingIDsWith: { _, latest in latest })
            }
        ).tested(as: form)

        await labels.load()

        #expect(try labels.value.get().ids == [1, 2])
        #expect(try labels.value.get().map(\.text) == ["replacement", "second"])
    }

    @Test("A successful empty snapshot is loaded, not untouched", arguments: BucketForm.allCases)
    func emptySnapshotState(form: BucketForm) async {
        let labels = Bucket(Labels.self, remote: .snapshot { [] }).tested(as: form)

        #expect(labels.value == .unavailable)
        #expect(labels.isLoaded == false)

        await labels.load()
        let snapshot = try? labels.value.get()

        #expect(snapshot?.isEmpty == true)
        #expect(labels.value == .available([]))
        #expect(labels.isLoaded)
        #expect(labels.isLoading == false)
        #expect(labels.error == nil)
    }

    @Test("A cached empty snapshot resolves from memory", arguments: BucketForm.allCases)
    func cachedEmptySnapshot(form: BucketForm) async {
        let counter = Counter()
        let labels = Bucket(
            Labels.self,
            remote: .snapshot {
                await counter.increment()
                return []
            }
        ).tested(as: form)

        await labels.load()
        await labels.load()

        #expect(await counter.value == 1)
    }

    @Test("An automatic load falls through a local miss to remote", arguments: BucketForm.allCases)
    func remoteFallback(form: BucketForm) async {
        let labels = Bucket(
            Labels.self,
            local: .inMemory(),
            remote: .snapshot { [Label(id: 5, text: "remote")] }
        ).tested(as: form)

        await labels.load()
        let snapshot = try? labels.value.get()

        #expect(snapshot == [Label(id: 5, text: "remote")])
    }

    @Test("A remote load skips established memory and local snapshots", arguments: BucketForm.allCases)
    func remoteLoading(form: BucketForm) async {
        let local = Counter()
        let remote = Counter()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.testStore {
                await local.increment()
                return [Label(id: 3, text: "local")]
            },
            remote: .snapshot {
                await remote.increment()
                return [Label(id: 3, text: await remote.value == 1 ? "memory" : "remote")]
            }
        ).tested(as: form)

        await labels.load(using: .remote)
        await labels.load(using: .remote)
        let snapshot = try? labels.value.get()

        #expect(snapshot?.map(\.text) == ["remote"])
        #expect(await local.value == 0)
        #expect(labels[3].map(\.text) == .available("remote"))
    }

    @Test("Concurrent cached loads share one source flight", arguments: BucketForm.allCases)
    func coalescing(form: BucketForm) async throws {
        let counter = Counter()
        let labels = Bucket(
            Labels.self,
            remote: .snapshot {
                await counter.increment()
                try await Task.sleep(for: .milliseconds(20))
                return [Label(id: 4, text: "four")]
            }
        ).tested(as: form)

        async let first = labels.load()
        async let second = labels.load()
        _ = await (first, second)

        #expect(labels[4].map(\.text) == .available("four"))
        #expect(await counter.value == 1)
    }

    @Test("Concurrent forced refreshes share one fetch and its outcome",
          arguments: BucketForm.allCases, [false, true])
    func repeatedRemoteLoads(form: BucketForm, fails: Bool) async throws {
        let calls = Counter()
        let (blocked, release) = AsyncStream<Void>.makeStream()
        let (started, didStart) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(Int.self, remote: .snapshot {
            await calls.increment()
            for await _ in blocked {}
            if fails { throw TestError.refresh }
            return 7
        }).tested(as: form)

        let first = Task { await bucket.load(using: .remote) }
        await calls.waitUntilIncremented()
        let second = Task {
            didStart.finish()
            await bucket.load(using: .remote)
        }
        for await _ in started {}
        release.finish()
        await first.value
        await second.value
        if fails {
            #expect(bucket.error as? TestError == .refresh)
            #expect(!bucket.isLoaded)
        } else {
            #expect(bucket.value == .available(7))
            #expect(bucket.error == nil)
        }
        #expect(await calls.value == 1)
        #expect(!bucket.isLoading)
    }

    @Test("Superseding a shared fetch discards a late failure for every waiter", arguments: BucketForm.allCases)
    func sharedRefreshSuperseded(form: BucketForm) async throws {
        let remote = SnapshotGate<Result<Int, TestError>>()
        let bucket = Bucket(Int.self, remote: .snapshot { try await remote.load().get() }).tested(as: form)
        let first = Task { await bucket.load(using: .remote) }
        await remote.waitForLoads(1)
        let (started, didStart) = AsyncStream<Void>.makeStream()
        let second = Task {
            didStart.finish()
            await bucket.load(using: .remote)
        }
        for await _ in started {}
        try await bucket.reset()
        await remote.complete(load: 1, with: .failure(.refresh))
        await first.value
        await second.value
        #expect(await remote.loadCount == 1)
        #expect(!bucket.isLoaded)
        #expect(bucket.error == nil)
    }

    @Test("A local read can publish while a remote fetch is pending",
          arguments: BucketForm.allCases, [false, true])
    func localDuringRefresh(form: BucketForm, fails: Bool) async throws {
        let remote = SnapshotGate<Result<Int, TestError>>()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.testStore { 7 },
            remote: .snapshot { try await remote.load().get() }
        ).tested(as: form)
        let refresh = Task { await bucket.load(using: .remote) }
        await remote.waitForLoads(1)
        await bucket.load(using: .local)
        #expect(bucket.isLoading)
        #expect(bucket.value == .available(7))
        await remote.complete(load: 1, with: fails ? .failure(.refresh) : .success(8))
        await refresh.value
        if fails {
            #expect(bucket.value == .available(7))
            #expect(bucket.error as? TestError == .refresh)
        } else {
            #expect(bucket.value == .available(8))
            #expect(bucket.error == nil)
        }
        #expect(!bucket.isLoading)
    }

    @Test("A forced refresh starts during a local read and both can publish in order",
          arguments: BucketForm.allCases)
    func refreshDuringLocalRead(form: BucketForm) async {
        let local = SnapshotGate<Int>()
        let remote = SnapshotGate<Int>()
        let bucket = Bucket(
            Int.self, local: LocalSource.testStore { await local.load() },
            remote: .snapshot { await remote.load() }
        ).tested(as: form)
        let read = Task { await bucket.load(using: .local) }
        await local.waitForLoads(1)
        let refresh = Task { await bucket.load(using: .remote) }
        await remote.waitForLoads(1)

        await local.complete(load: 1, with: 3)
        await read.value
        #expect(bucket.value == .available(3))
        #expect(bucket.isLoading)
        await remote.complete(load: 1, with: 4)
        await refresh.value
        #expect(bucket.value == .available(4))
        #expect(!bucket.isLoading)
    }

    @Test("A late local hit preserves the failure of an overlapping refresh", arguments: BucketForm.allCases)
    func localAfterRefreshFailure(form: BucketForm) async throws {
        let local = SnapshotGate<Int>()
        let bucket = Bucket(
            Int.self, local: LocalSource.testStore { await local.load() },
            remote: .snapshot { throw TestError.refresh }
        ).tested(as: form)
        let read = Task { await bucket.load(using: .local) }
        await local.waitForLoads(1)
        await bucket.load(using: .remote)
        await local.complete(load: 1, with: 3)
        await read.value
        #expect(bucket.value == .available(3))
        #expect(bucket.error as? TestError == .refresh)
    }

    @Test("Local callers share the automatic read and finish before remote validation",
          arguments: BucketForm.allCases)
    func localJoinsAutomaticRead(form: BucketForm) async {
        let calls = Counter()
        let remote = SnapshotGate<Int>()
        let (started, didStart) = AsyncStream<Void>.makeStream()
        let (blocked, release) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.testStore {
                await calls.increment()
                for await _ in blocked {}
                return 3
            },
            remote: .snapshot(staleAfter: .zero) { await remote.load() }
        ).tested(as: form)
        let automatic = Task { await bucket.load() }
        await calls.waitUntilIncremented()
        let local = Task {
            didStart.finish()
            await bucket.load(using: .local)
        }
        for await _ in started {}
        release.finish()
        await local.value
        await remote.waitForLoads(1)
        #expect(await calls.value == 1)
        #expect(bucket.value == .available(3))
        #expect(bucket.isLoading)
        await remote.complete(load: 1, with: 4)
        await automatic.value
        #expect(bucket.value == .available(4))
    }

    @Test("An automatic miss uses the refresh that overlapped the read even if it already failed",
          arguments: BucketForm.allCases)
    func automaticMissSharesFailedRefresh(form: BucketForm) async throws {
        let local = SnapshotGate<Int?>()
        let calls = Counter()
        let bucket = Bucket(
            Int.self, local: LocalSource.testStore { await local.load() },
            remote: .snapshot {
                await calls.increment()
                throw TestError.refresh
            }
        ).tested(as: form)
        let automatic = Task { await bucket.load() }
        await local.waitForLoads(1)
        await bucket.load(using: .remote)
        await local.complete(load: 1, with: nil)
        await automatic.value
        #expect(await calls.value == 1)
        #expect(bucket.error as? TestError == .refresh)
        #expect(!bucket.isLoaded)
    }

    @Test("Reset cancels both an active local read and a remote fetch", arguments: BucketForm.allCases)
    func resetBothLoads(form: BucketForm) async throws {
        let reads = Counter()
        let (blocked, release) = AsyncStream<Void>.makeStream()
        defer { release.finish() }
        let remote = SnapshotGate<Int>()
        let bucket = Bucket(
            Int.self,
            local: LocalSource.testStore {
                await reads.increment()
                if await reads.value == 1 {
                    for await _ in blocked {}
                }
                return 3
            },
            remote: .snapshot { await remote.load() }
        ).tested(as: form)
        let read = Task { await bucket.load(using: .local) }
        await reads.waitUntilIncremented()
        let refresh = Task { await bucket.load(using: .remote) }
        await remote.waitForLoads(1)
        try await bucket.reset()
        await remote.complete(load: 1, with: 7)
        await read.value
        await refresh.value
        #expect(!bucket.isLoaded)
        #expect(!bucket.isLoading)
        #expect(bucket.error == nil)
    }

    @Test("A local read started before pagination cannot change the active page's base",
          arguments: BucketForm.allCases)
    func pageProtectsBase(form: BucketForm) async throws {
        let local = SnapshotGate<[Int]>()
        let next = SnapshotGate<[Int]>()
        let reads = Counter()
        let bucket = Bucket(
            IdentifiedArray<Int, Int>.self,
            local: LocalSource.paginatedFixture {
                await reads.increment()
                if await reads.value == 1 { return indexedInts(await local.load()) }
                return indexedInts([1])
            } write: { _ in },
            remote: .initial { Page(value: indexedInts([1]), next: 2) } next: { (_: Int) in
                Page(value: indexedInts(await next.load()), next: nil)
            }
        ).tested(as: form)
        await bucket.load(using: .remote)
        let read = Task { await bucket.load(using: .local) }
        await local.waitForLoads(1)
        let page = Task { try await bucket.loadNext() }
        await next.waitForLoads(1)
        #expect(bucket.isLoading)
        #expect(bucket.pagination.isLoadingNextPage)
        await local.complete(load: 1, with: [9])
        await read.value
        #expect(try bucket.value.get().elements == [1])
        #expect(!bucket.isLoading)
        #expect(bucket.pagination.isLoadingNextPage)
        await next.complete(load: 1, with: [2])
        try await page.value
        #expect(try bucket.value.get().elements == [1, 2])
    }

    @Test("An automatic load joins an active remote refresh even with fresh memory",
          arguments: BucketForm.allCases)
    func automaticJoinsRefresh(form: BucketForm) async throws {
        let remote = SnapshotGate<Labels>()
        let labels = Bucket(
            Labels.self,
            local: .inMemory(initialValue: .available([Label(id: 1, text: "memory")])),
            remote: .snapshot {
                await remote.load()
            }
        ).tested(as: form)
        await labels.load()

        let refresh = Task {
            await labels.load(using: .remote)
        }
        await remote.waitForLoads(1)

        let (started, didStart) = AsyncStream<Void>.makeStream()
        let automatic = Task {
            didStart.finish()
            await labels.load()
            return try Array(labels.value.get().ids)
        }
        for await _ in started {}
        #expect(labels.isLoading)
        #expect(labels[1].map(\.text) == .available("memory"))

        await remote.complete(
            load: 1,
            with: [Label(id: 2, text: "remote")]
        )
        await refresh.value
        #expect(try await automatic.value == [2])

        #expect(try labels.value.get().ids == [2])
        #expect(labels.isLoading == false)
    }

    @Test("Automatic validation publishes both phases before completing", arguments: BucketForm.allCases)
    func automaticValidation(form: BucketForm) async throws {
        let local = Counter()
        let remote = SnapshotGate<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.testStore {
                await local.increment()
                return [Label(id: 1, text: "cached")]
            },
            remote: .snapshot(staleAfter: .zero) {
                await remote.load()
            }
        ).tested(as: form)

        let refresh = Task {
            await labels.load()
        }
        await remote.waitForLoads(1)

        #expect(labels.isLoaded)
        #expect(labels.isLoading)
        #expect(labels[1].map(\.text) == .available("cached"))

        await remote.complete(
            load: 1,
            with: [Label(id: 2, text: "remote")]
        )

        await refresh.value
        #expect((try? labels.value.get())?.map(\.text) == ["remote"])
        #expect(try labels.value.get().ids == [2])
        #expect(labels.isLoading == false)
        #expect(labels.error == nil)
        #expect(await local.value == 1)
        #expect(await remote.loadCount == 1)
    }

    @Test("A failed remote phase preserves the published cached phase", arguments: BucketForm.allCases)
    func automaticValidationFailure(form: BucketForm) async {
        let labels = Bucket(
            Labels.self,
            local: LocalSource.testStore {
                [Label(id: 1, text: "cached")]
            },
            remote: .snapshot(staleAfter: .zero) { () async throws -> Labels in
                throw TestError.failed
            }
        ).tested(as: form)

        await labels.load()

        #expect(labels[1].map(\.text) == .available("cached"))
        #expect(labels.isLoaded)
        #expect(labels.isLoading == false)
        #expect(labels.error is TestError)
    }

    @Test("A failed refresh preserves the established snapshot", arguments: BucketForm.allCases)
    func failedRefresh(form: BucketForm) async throws {
        let labels = Bucket(
            Labels.self,
            local: LocalSource.testStore { [Label(id: 1, text: "existing")] },
            remote: .snapshot { () async throws -> Labels in
                throw TestError.failed
            }
        ).tested(as: form)
        await labels.load()

        await labels.load(using: .remote)

        #expect(labels.isLoaded)
        #expect(labels.isLoading == false)
        #expect(labels[1].map(\.text) == .available("existing"))
        #expect(labels.error != nil)
    }

    @Test("Paginated remote pages append in order and replace duplicates", arguments: BucketForm.allCases)
    func pagination(form: BucketForm) async throws {
        let nextPages = Counter()
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.paginatedFixture {
                await writes.snapshots.last ?? nil
            } write: { snapshot in
                await writes.record(snapshot)
            },
            remote: .initial {
                Page(
                    value: [
                        Label(id: 1, text: "one"),
                        Label(id: 2, text: "two"),
                    ],
                    next: 2
                )
            } next: { cursor in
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
        ).tested(as: form)

        #expect(labels.pagination.hasNextPage == false)
        #expect(labels.pagination.isLoadingNextPage == false)

        await labels.load()
        let first = try? labels.value.get()

        #expect(first?.map(\.id) == [1, 2])
        #expect(labels.pagination.hasNextPage)
        #expect(labels.error == nil)

        try await labels.loadNext()
        let merged = try labels.value.get()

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
        let exhausted = try labels.value.get()

        #expect(exhausted == merged)
        #expect(await nextPages.value == 1)
    }

    @Test("A paginated remote source can also mutate values", arguments: BucketForm.allCases)
    func paginatedRemoteMutations(form: BucketForm) async throws {
        let calls = StringRecorder()
        let labels = Bucket(
            Labels.self,
            remote: .initial {
                Page(
                    value: [Label(id: 1, text: "one")],
                    next: 2
                )
            } next: { _ in
                Page(
                    value: Labels(),
                    next: Optional<Int>.none
                )
            },
            mutations: SaveAndRemove(
                save: .update { current, _ in .available(current + [Label(id: 2, text: "draft")]) } remote: { _ in
                    await calls.record("store 2")
                    return .updated(.available([Label(id: 1, text: "one"), Label(id: 2, text: "remote")]))
                },
                remove: .update { current, _ in .available(current.filter { $0.id != 1 }) } remote: { _ in
                    await calls.record("remove 1")
                    return .acknowledged
                }
            )
        ).tested(as: form)
        await labels.load()

        try await labels.mutations.save()
        try await labels.mutations.remove()

        #expect(try labels.value.get().ids == [2])
        #expect(labels[2].map(\.text) == .available("remote"))
        #expect(labels.pagination.hasNextPage)
        #expect(await calls.values == ["store 2", "remove 1"])
    }

    @Test("Concurrent next-page loads share one cursor operation", arguments: BucketForm.allCases)
    func paginationCoalescing(form: BucketForm) async throws {
        let nextPage = SnapshotGate<Page<Labels, Int>>()
        let labels = Bucket(
            Labels.self,
            remote: .initial {
                Page(
                    value: [Label(id: 1, text: "one")],
                    next: 2
                )
            } next: { cursor in
                #expect(cursor == 2)
                return await nextPage.load()
            }
        ).tested(as: form)
        await labels.load()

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

    @Test("Page failure and recovery preserve a snapshot error until a successful refresh",
          arguments: BucketForm.allCases)
    func paginationFailure(form: BucketForm) async throws {
        let attempts = Counter()
        let refreshes = Counter()
        let labels = Bucket(
            Labels.self,
            remote: .initial {
                await refreshes.increment()
                if await refreshes.value == 2 { throw TestError.refresh }
                return Page(
                    value: [Label(id: 1, text: "one")],
                    next: "cursor"
                )
            } next: { cursor in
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
        ).tested(as: form)
        await labels.load()
        await labels.load(using: .remote)
        #expect(labels.error as? TestError == .refresh)

        var updates = labels.makeAsyncIterator()
        #expect(await updates.next()?.error as? TestError == .refresh)
        await #expect(throws: TestError.failed) {
            try await labels.loadNext()
        }

        #expect(try labels.value.get().ids == [1])
        #expect(labels.pagination.hasNextPage)
        #expect(labels.pagination.isLoadingNextPage == false)
        #expect(labels.error as? TestError == .refresh)

        await labels.load()
        #expect(labels.pagination.hasNextPage)
        #expect(labels.error as? TestError == .refresh)
        #expect(await refreshes.value == 2)

        try await labels.loadNext()
        let next = try #require(await updates.next())
        #expect(next.error as? TestError == .refresh)
        let recovered = try next.value.get()

        #expect(recovered.map(\.id) == [1, 2])
        #expect(labels.pagination.hasNextPage == false)
        #expect(labels.error as? TestError == .refresh)
        #expect(await attempts.value == 2)

        await labels.load()
        #expect(try labels.value.get().ids == [1, 2])
        #expect(!labels.pagination.hasNextPage)
        #expect(await refreshes.value == 2)

        await labels.load(using: .remote)
        #expect(try labels.value.get().ids == [1])
        #expect(labels.pagination.hasNextPage)
        #expect(await refreshes.value == 3)
        #expect(labels.error == nil)
    }

    @Test("A local read started during pagination cannot replace its snapshot after a page failure",
          arguments: BucketForm.allCases)
    func pageOwnsPublicationDuringRead(form: BucketForm) async throws {
        let local = SnapshotGate<Labels>()
        let next = SnapshotGate<Result<Page<Labels, Int>, TestError>>()
        let first = Label(id: 1, text: "remote")
        let cached = Label(id: 1, text: "local")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.paginatedFixture { await local.load() } write: { _ in },
            remote: .initial { Page(value: [first], next: 2) } next: { _ in
                try await next.load().get()
            }
        ).tested(as: form)
        await labels.load(using: .remote)

        let page = Task { try await labels.loadNext() }
        await next.waitForLoads(1)
        let read = Task { await labels.load(using: .local) }
        await local.waitForLoads(1)

        await next.complete(load: 1, with: .failure(.failed))
        await #expect(throws: TestError.failed) { try await page.value }
        #expect(try labels.value.get().elements == [first])
        #expect(labels.isLoading)
        #expect(labels.error == nil)

        await local.complete(load: 1, with: [cached])
        await read.value
        #expect(try labels.value.get().elements == [first])
        #expect(!labels.isLoading)
        #expect(labels.error == nil)
    }

    @Test("A failed page keeps its cursor without a defensive read or compensating write",
          arguments: BucketForm.allCases, [false, true])
    func pageRetry(form: BucketForm, failDuringPersistence: Bool) async throws {
        let attempts = Counter()
        let writes = SnapshotRecorder<[Int]>()
        let bucket = Bucket(
            [Int].self,
            local: .read {
                Issue.record("A forced load or next page must not read storage")
                return .unavailable
            } write: { write in
                switch write {
                case .initialPage(let page):
                    await writes.record(page)
                    return .available(page)
                case .nextPage(let page):
                    #expect(page == [2])
                    if failDuringPersistence, await attempts.value == 1 { throw TestError.failed }
                    let prior = try #require(await writes.snapshots.last ?? nil)
                    let merged = prior + page
                    await writes.record(merged)
                    return .available(merged)
                case .replace, .reset:
                    Issue.record("A rejected write must not trigger another write")
                    return .unavailable
                }
            },
            remote: .initial { Page(value: [1], next: 2) } next: { cursor in
                #expect(cursor == 2)
                await attempts.increment()
                if !failDuringPersistence, await attempts.value == 1 { throw TestError.failed }
                return Page(value: [cursor], next: nil)
            }
        ).tested(as: form)
        await bucket.load(using: .remote)
        await confirmation(expectedCount: 0) { changed in
            withObservationTracking { _ = (bucket.value, bucket.error) } onChange: { changed() }
            await #expect(throws: TestError.failed) { try await bucket.loadNext() }
        }
        #expect(bucket.value == .available([1]))
        #expect(await writes.snapshots.last == .some([1]))
        #expect(bucket.pagination.hasNextPage)
        #expect(bucket.error == nil)

        try await bucket.loadNext()
        #expect(bucket.value == .available([1, 2]))
        #expect(bucket.error == nil)
        #expect(!bucket.pagination.hasNextPage)
        #expect(await attempts.value == 2)
        #expect(await writes.snapshots == [[1], [1, 2]])
    }

    @Test("A mutation supersedes an active next page and preserves its cursor for retry",
          arguments: BucketForm.allCases)
    func mutationSupersedesNextPage(form: BucketForm) async throws {
        let next = SnapshotGate<Page<[Int], Int>>()
        let bucket = Bucket(
            [Int].self,
            remote: .initial {
                Page(value: [2], next: 1)
            } next: { cursor in
                #expect(cursor == 1)
                return await next.load()
            },
            mutations: TestEdits<_, Int>(
                edit: .update { _, value in .available([value]) }
            )
        ).tested(as: form)
        await bucket.load()
        let pending = Task { try await bucket.loadNext() }
        await next.waitForLoads(1)

        try await bucket.mutations.edit(20)
        #expect(bucket.pagination.hasNextPage)
        #expect(bucket.value == .available([20]))
        await next.complete(load: 1, with: Page(value: [1], next: nil))
        await #expect(throws: CancellationError.self) { try await pending.value }
        #expect(bucket.value == .available([20]))

        let retry = Task { try await bucket.loadNext() }
        await next.waitForLoads(2)
        await next.complete(load: 2, with: Page(value: [1], next: nil))
        try await retry.value
        #expect(bucket.value == .available([20, 1]))
        #expect(!bucket.pagination.hasNextPage)
    }

    @Test("A failed optimistic reset restores its pagination checkpoint", arguments: BucketForm.allCases)
    func resetFailureRestoresPagination(form: BucketForm) async throws {
        let existing = Label(id: 1, text: "existing")
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.paginatedFixture {
                await writes.snapshots.last ?? nil
            } write: { snapshot in
                if snapshot == nil { throw TestError.failed }
                await writes.record(snapshot)
            },
            remote: .initial {
                Page(value: [existing], next: "cursor")
            } next: { (_: String) in
                Page(value: Labels(), next: nil)
            }
        ).tested(as: form)
        await labels.load()

        await #expect(throws: TestError.self) {
            try await labels.reset()
        }

        #expect(await writes.snapshots == [[existing]])
        #expect(try labels.value.get().elements == [existing])
        #expect(labels.pagination.hasNextPage)
        #expect(labels.error == nil)
    }

    @Test("A remote initial page prevents an obsolete next page from publishing", arguments: BucketForm.allCases)
    func paginationSupersession(form: BucketForm) async throws {
        let firstPages = Counter()
        let nextPage = SnapshotGate<Page<Labels, Int>>()
        let labels = Bucket(
            Labels.self,
            remote: .initial {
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
            } next: { _ in
                await nextPage.load()
            }
        ).tested(as: form)
        await labels.load()

        let obsolete = Task {
            try await labels.loadNext()
        }
        await nextPage.waitForLoads(1)

        await labels.load(using: .remote)
        let refreshed = try? labels.value.get()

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

    @Test("Pagination remains independent for each selected partition", arguments: BucketForm.allCases)
    func partitionPagination(form: BucketForm) async throws {
        let pages = PartitionCounter<Purpose>()
        let labels = Partitioned { (purpose: Purpose) in
            Bucket(
                Labels.self,
                remote: .initial {
                    Page(
                        value: [
                            Label(
                                id: purpose == .buy ? 1 : 10,
                                text: "first"
                            ),
                        ],
                        next: 2
                    )
                } next: { _ in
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

        let base: Bucket<IdentifiedArray<Int, Label>, Never, LoadingKind.RemotePaginated> = labels[.buy]
        let buying = base.tested(as: form)
        let selling = labels[.sell].tested(as: form)
        await buying.load()
        await selling.load()
        try await buying.loadNext()

        #expect(try buying.value.get().ids == [1, 2])
        #expect(buying.pagination.hasNextPage == false)
        #expect(try selling.value.get().ids == [10])
        #expect(selling.pagination.hasNextPage)
        #expect(await pages.value(for: .buy) == 1)
        #expect(await pages.value(for: .sell) == 0)
    }

    @Test("A waiting page checks its prerequisite after the initial load fails",
          arguments: BucketForm.allCases, [false, true])
    func pageWaitsForFailedInitialLoad(form: BucketForm, failLocally: Bool) async throws {
        let gate = OperationGate<Void>()
        let bucket = Bucket(
            [Int].self,
            local: .read {
                if failLocally {
                    await gate.wait()
                    throw TestError.failed
                }
                return .unavailable
            } write: { _ in
                Issue.record("A failed initial load should not write")
                return .unavailable
            },
            remote: .initial {
                await gate.wait()
                throw TestError.refresh
            } next: { (_: Int) in
                Issue.record("No cursor was established")
                return Page(value: [], next: nil)
            }
        ).tested(as: form)
        let initial = Task { await bucket.load() }
        await gate.started()
        let (joining, joined) = AsyncStream<Void>.makeStream()
        let page = Task {
            joined.finish()
            try await bucket.loadNext()
        }
        for await _ in joining {}
        await gate.finish(())
        do {
            try await page.value
            Issue.record("Expected an initial-page prerequisite error")
        } catch ContinuumError.initialPageNotLoaded {}
        await initial.value
        #expect(bucket.error as? TestError == (failLocally ? .failed : .refresh))
        #expect(!bucket.isLoaded)
        #expect(!bucket.pagination.isLoadingNextPage)
    }

    @Test("A page waiting for a failed refresh can still use the previous cursor", arguments: BucketForm.allCases)
    func pageAfterFailedRefresh(form: BucketForm) async throws {
        let requests = SnapshotGate<Result<[Int], TestError>>()
        let bucket = Bucket(
            [Int].self,
            remote: .initial {
                Page(value: try await requests.load().get(), next: 2)
            } next: { cursor in
                Page(value: [cursor], next: nil)
            }
        ).tested(as: form)
        let initial = Task { await bucket.load() }
        await requests.waitForLoads(1)
        await requests.complete(load: 1, with: .success([1]))
        await initial.value

        let refresh = Task { await bucket.load(using: .remote) }
        await requests.waitForLoads(2)
        let (joining, joined) = AsyncStream<Void>.makeStream()
        let page = Task {
            joined.finish()
            try await bucket.loadNext()
        }
        for await _ in joining {}
        await requests.complete(load: 2, with: .failure(.refresh))
        await refresh.value
        try await page.value
        #expect(bucket.value == .available([1, 2]))
        #expect(bucket.error as? TestError == .refresh)
        #expect(!bucket.pagination.hasNextPage)
    }

    @Test("A local snapshot does not establish a remote page cursor",
          arguments: BucketForm.allCases, combinations([false, true], [false, true]))
    func paginationPreconditions(form: BucketForm, pair: (Bool, Bool)) async throws {
        let (hasLocalSnapshot, hasLoadError) = pair
        let local: Availability<Labels> = hasLocalSnapshot ? .available([Label(id: 1, text: "local")]) : .unavailable
        let paginated = Bucket(
            Labels.self,
            local: .inMemory(initialValue: local),
            remote: .initial {
                if hasLoadError { throw TestError.failed }
                return Page(
                    value: [Label(id: 1, text: "one")],
                    next: 2
                )
            } next: { _ in
                Page(
                    value: Labels(),
                    next: Optional<Int>.none
                )
            }
        ).tested(as: form)

        if hasLoadError {
            await paginated.load(using: .remote)
        }
        do {
            try await paginated.loadNext()
            Issue.record("Expected an initial-page prerequisite error")
        } catch ContinuumError.initialPageNotLoaded {
            // A call-order error leaves the published state alone.
        }

        #expect(paginated.isLoaded == hasLocalSnapshot)
        #expect(paginated.value == local)
        #expect(paginated.error as? TestError == (hasLoadError ? .failed : nil))
    }

    @Test("Nested indexed pages update overlapping IDs and preserve siblings", arguments: BucketForm.allCases)
    func nestedPagination(form: BucketForm) async throws {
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
        let subscription = Bucket(
            Subscription.self,
            local: .inMemory(appending: \.runs),
            remote: .initial(firstPage, next: page)
        ).tested(as: form)

        await subscription.load()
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

    @Test("Nested arrays preserve duplicates and local edits until refresh", arguments: BucketForm.allCases)
    func nestedArray(form: BucketForm) async throws {
        nonisolated struct Feed: Sendable, Equatable {
            var title: String
            var values: [Int]
        }
        let first = Feed(title: "first", values: [1, 2])
        let bucket = Bucket(
            Feed.self,
            local: .inMemory(appending: \.values),
            remote: .initial { Page(value: first, next: 2) } next: { cursor in
                Page(value: Feed(title: "second", values: [cursor, 3]), next: nil)
            },
            mutations: TestEdits<_, String>(
                edit: .update { feed, title in .available(Feed(title: title, values: feed.values)) }
            )
        ).tested(as: form)
        await bucket.load()
        try await bucket.mutations.edit("edited")
        try await bucket.loadNext()
        #expect(bucket.value == .available(Feed(title: "edited", values: [1, 2, 2, 3])))
        await bucket.load(using: .remote)
        #expect(bucket.value == .available(first))
        #expect(bucket.pagination.hasNextPage)
    }

    @Test("Reset distinguishes untouched state from loaded empty", arguments: BucketForm.allCases)
    func reset(form: BucketForm) async throws {
        let writes = SnapshotRecorder<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                []
            } write: { snapshot in
                await writes.record(snapshot)
            }
        ).tested(as: form)

        await labels.load()
        #expect(await writes.snapshots.isEmpty)

        #expect(labels.value == .available([]))
        #expect(labels.isLoaded)

        try await labels.reset()

        #expect(await writes.snapshots == [nil])
        #expect(labels.value == .unavailable)
        #expect(labels.isLoaded == false)
    }

    @Test("A memory reset prevents pending source work from publishing", arguments: BucketForm.allCases)
    func resetDuringLoad(form: BucketForm) async throws {
        let remote = SnapshotGate<Labels>()
        let labels = Bucket(
            Labels.self,
            remote: .snapshot {
                await remote.load()
            }
        ).tested(as: form)
        let load = Task {
            await labels.load()
        }
        await remote.waitForLoads(1)

        try await labels.reset()
        await remote.complete(
            load: 1,
            with: [Label(id: 1, text: "obsolete")]
        )

        await load.value
        #expect(labels.isLoaded == false)
        #expect(labels.value == .unavailable)
    }

    @Test("A reset removes persistence and memory", arguments: BucketForm.allCases)
    func localInclusiveReset(form: BucketForm) async throws {
        let existing = Label(id: 1, text: "one")
        let writes = PersistenceGate<Labels>()
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                [existing]
            } write: { snapshot in
                await writes.persist(snapshot)
            }
        ).tested(as: form)
        await labels.load()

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

    @Test("A failed reset restores the snapshot and its prior load error", arguments: BucketForm.allCases)
    func localInclusiveResetFailure(form: BucketForm) async throws {
        let existing = Label(id: 1, text: "existing")
        let labels = Bucket(
            Labels.self,
            local: LocalSource.optionalFixture {
                [existing]
            } write: { snapshot in
                guard snapshot != nil else {
                    throw TestError.failed
                }
            },
            remote: .snapshot { throw TestError.refresh }
        ).tested(as: form)
        await labels.load()
        await labels.load(using: .remote)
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

    @Test("An invalidation signal resets the published snapshot and its in-memory source",
          arguments: BucketForm.allCases)
    func invalidationSignal(form: BucketForm) async throws {
        let (events, continuation) = AsyncStream<Void>.makeStream()
        let labels = Bucket(Labels.self, local: .inMemory(initialValue: .available([])) { events }, mutations: ItemEdits())
            .tested(as: form)
        await labels.load()
        try await labels.mutations.put(Label(id: 1, text: "one"))

        continuation.yield()
        while labels.isLoaded {
            await Task.yield()
        }
        continuation.finish()

        await labels.load()
        #expect(labels.value == .unavailable)
    }

    @Test("NotificationCenter can provide invalidation events", arguments: BucketForm.allCases)
    func notificationInvalidation(form: BucketForm) async throws {
        let name = Notification.Name("ContinuumTests.notificationInvalidation")
        let labels = Bucket(
            Labels.self,
            local: .inMemory(initialValue: .available([Label(id: 1, text: "one")])) {
                NotificationCenter.default.notifications(named: name)
            }
        ).tested(as: form)
        await labels.load()

        for _ in 0..<100 where labels.isLoaded {
            NotificationCenter.default.post(name: name, object: nil)
            try await Task.sleep(for: .milliseconds(10))
        }

        #expect(!labels.isLoaded)
        await labels.load()
        #expect(labels.value == .unavailable)
    }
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
