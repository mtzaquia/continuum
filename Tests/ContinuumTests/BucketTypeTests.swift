import Continuum
import Observation
import Testing

@Suite("Bucket types")
struct BucketTypeTests {
    @Test("Getting an available nil succeeds, while getting an unavailable value throws")
    func availabilityGet() throws {
        #expect(try Availability.available(1).get() == 1)

        let presentNil: Int? = try Availability<Int?>.available(nil).get()
        #expect(presentNil == nil)
        #expect(throws: AvailabilityError.unavailable) {
            try Availability<Int?>.unavailable.get()
        }
    }

    @Test("A collection used as a single value preserves duplicates")
    func atomicArray() {
        let values = ValueBucket(local: .inMemory(initialValue: .available([1, 2, 1])))
        #expect(values.value == .available([1, 2, 1]))
    }

    @Test("The same pages preserve duplicates in a value and refresh the index in a collection")
    func paginatedArrays() async throws {
        let source = RemoteSource {
            Page(values: [2, 1], next: 3)
        } page: { Page(values: [1, $0], next: nil) }
        let value = ValueBucket(remote: source)
        let indexed = IndexedBucket(id: \Int.self, remote: source)

        try await value.load()
        try await indexed.load()
        #expect(indexed[3] == .unavailable)
        try await value.loadNext()
        try await indexed.loadNext()
        #expect(value.value == .available([2, 1, 1, 3]))
        #expect(indexed.keys == [2, 1, 3])
        #expect(indexed[3] == .available(3))

        try await indexed.reset()
        try await indexed.load()
        #expect(indexed[3] == .unavailable)
        #expect(indexed.pagination.hasNextPage)
        #expect(!value.pagination.hasNextPage)
    }

    @Test("One remote supports independent indexes and a typed mutation on a custom ID")
    func sharedSource() async throws {
        let source: RemoteSource<[Card], RemoteKind.Snapshot> = RemoteSource {
            [Card(id: 1, code: "a"), Card(id: 2, code: "b")]
        }
        let plan: MutationPlan<IdentifiedArray<String, Card>> = .update(id: "a") { card in
            Card(id: card.id, code: "c")
        }
        let handler: @MainActor @Sendable (String) -> MutationPlan<IdentifiedArray<String, Card>> = { code in
            code == "a" ? plan : .noChange
        }
        let byCode = IndexedBucket(
            id: \Card.code,
            remote: source,
            mutate: handler
        )
        let byID = IndexedBucket(id: \Card.id, remote: source)
        try await byCode.load()
        try await byID.load()
        #expect(byCode.items[id: "a"]?.id == 1)
        try await byCode.mutate("a")
        #expect(byCode.keys == ["c", "b"])
        #expect(byID[1].map(\.code) == .available("a"))
        #expect(byCode.items[id: "c"]?.id == 1)
    }

    @Test("Whole edits honor the bucket key path even if the replacement has another index")
    func replacementKeyPath() async throws {
        enum Edit: Sendable { case replace, reindex }
        let bucket = IndexedBucket(
            id: \Card.id, local: .inMemory(initialValue: .available([])),
            mutate: { (edit: Edit) in
                switch edit {
                case .replace:
                    .update { _ in
                        .available(IdentifiedArray(
                            uniqueElements: [Card(id: 1, code: "a"), Card(id: 1, code: "bb")],
                            id: \Card.code.count
                        ))
                    }
                case .reindex:
                    .update(id: 1) { _ in Card(id: 2, code: "c") }
                }
            }
        )
        try await bucket.mutate(.replace)
        #expect(bucket.items[id: 1]?.code == "bb")
        try await bucket.mutate(.reindex)
        #expect(bucket.keys == [2])
        #expect(bucket.latest.value.map { $0.map(\.code) } == .available(["c"]))
    }

    @Test("Indexed buckets infer the item and ID types from the key path")
    func indexedLookup() async throws {
        let first = Card(id: 1, code: "first")
        let last = Card(id: 1, code: "last")
        let bucket = IndexedBucket(id: \Card.id, local: .inMemory(initialValue: .available([first, last])))
        #expect(bucket.count == 1)
        #expect(bucket[1].map(\.code) == .available("last"))
        try await bucket.reset()
        #expect(!bucket[1].isAvailable)
    }

    @Test("Items distinguish positions from numeric IDs and observe changes after a cached read")
    func identifiedItems() async throws {
        let bucket = IndexedBucket(id: \Card.id, local: .inMemory(initialValue: .available([
            Card(id: 1, code: "first"), Card(id: 0, code: "second"), Card(id: 1, code: "latest"),
        ])))
        var copy = bucket.items
        #expect(Array(copy.ids) == [1, 0])
        #expect(copy[0].code == "latest")
        #expect(copy[id: 0]?.code == "second")
        #expect(copy[id: 2] == nil)
        copy.remove(id: 1)
        #expect(bucket.items.count == 2)

        try await confirmation { changed in
            withObservationTracking {
                _ = bucket.items[id: 0]
            } onChange: {
                changed()
            }
            try await bucket.reset()
        }
        #expect(bucket.items.isEmpty)
        #expect(copy[id: 0]?.code == "second")
    }

    @Test("Buckets with the same name have independent snapshots")
    func namedBuckets() {
        let first = IndexedBucket(id: \Card.id, name: "cards")
        let second = IndexedBucket(
            id: \Card.id, name: "cards",
            local: .inMemory(initialValue: .available([Card(id: 1, code: "standard")]))
        )
        #expect(second[1].isAvailable)
        #expect(!first[1].isAvailable)
        #expect(throws: AvailabilityError.unavailable) { try first[1].get() }
    }

    @Test("An index reflects ID changes and rollback")
    func updatedID() async throws {
        enum Failure: Error { case rejected }
        let gate = OperationGate<Void>()
        let bucket = IndexedBucket(
            id: \Card.id, local: .inMemory(initialValue: .available([Card(id: 1, code: "a")])),
            mutate: { (replacement: Card) in
                .update(id: 1) { _ in replacement } remote: {
                    await gate.wait()
                    throw Failure.rejected
                }
            }
        )
        #expect(bucket[1].isAvailable)
        let edit = Task { try await bucket.mutate(Card(id: 2, code: "b")) }
        await gate.started()
        #expect(!bucket[1].isAvailable)
        #expect(bucket[2].isAvailable)
        await gate.finish(())
        await #expect(throws: Failure.rejected) { try await edit.value }
        #expect(bucket[1].isAvailable)
        #expect(!bucket[2].isAvailable)
    }

    @Test("Repository requirements use bucket aliases and infer snapshot types at construction")
    func repositoryAliases() async throws {
        let repository: any BucketRepository = AliasRepository()
        try await repository.options.load()
        #expect(repository.options.value == .available(true))
        try await repository.optionsByRegion["eu"].load()
        #expect(repository.optionsByRegion["eu"].value == .available(["eu"]))
        try await repository.cards.load()
        #expect(repository.cards[1].map(\.code) == .available("standard"))
        try await repository.cardsByRegion["eu"].load()
        #expect(repository.cardsByRegion["eu"][2].map(\.code) == .available("eu"))
        try await repository.cardsByCode.load()
        #expect(repository.cardsByCode["standard"].map(\.id) == .available(1))
        try await repository.itemsByRegion["eu"].load()
        #expect(repository.itemsByRegion["eu"]["eu"].map(\.code) == .available("eu"))
    }

    @Test("Typed buckets preserve operations in repository requirements and partitions")
    func mutableRepositoryAliases() async throws {
        let repository: any MutableBucketRepository = MutableAliasRepository()
        let indexed: Partitioned<String, IndexedBucket<Int, Card, CardOperation, RemoteKind.Snapshot>> =
            repository.cardsByRegion
        let cards: IndexedBucket<Int, Card, CardOperation, RemoteKind.Snapshot> = repository.cards

        try await cards.load()
        try await indexed["eu"].load()
        try await indexed["us"].load()
        try await repository.option.load()
        try await repository.optionsByRegion["eu"].load()

        try await cards.mutate(.clear)
        try await indexed["eu"].mutate(.clear)
        try await repository.option.mutate(.set(true))
        try await repository.optionsByRegion["eu"].mutate(.set(true))

        #expect(cards.isLoaded)
        #expect(cards.isEmpty)
        #expect(indexed["eu"].isEmpty)
        #expect(indexed["us"][1].map(\.code) == .available("us"))
        #expect(repository.option.value == .available(true))
        #expect(repository.optionsByRegion["eu"].value == .available(true))
    }
}

private nonisolated struct Card: Identifiable, Sendable {
    let id: Int
    let code: String
}

private nonisolated struct Item: Sendable {
    let code: String
}

@MainActor
private protocol BucketRepository {
    var options: ValueBucket<Bool, Never, RemoteKind.Snapshot> { get }
    var optionsByRegion: Partitioned<String, ValueBucket<[String], Never, RemoteKind.Snapshot>> { get }
    var cards: IdentifiedBucket<Card, RemoteKind.Snapshot> { get }
    var cardsByRegion: Partitioned<String, IdentifiedBucket<Card, RemoteKind.Snapshot>> { get }
    var cardsByCode: IndexedBucket<String, Card, Never, RemoteKind.Snapshot> { get }
    var itemsByRegion: Partitioned<String, IndexedBucket<String, Item, Never, RemoteKind.Snapshot>> { get }
}

@MainActor
private struct AliasRepository: BucketRepository {
    let options: ValueBucket<Bool, Never, RemoteKind.Snapshot> = ValueBucket(remote: RemoteSource { true })
    let optionsByRegion: Partitioned<String, ValueBucket<[String], Never, RemoteKind.Snapshot>> = Partitioned { region in
        ValueBucket(
            remote: RemoteSource { [region] }
        )
    }
    let cards: IdentifiedBucket<Card, RemoteKind.Snapshot> = IndexedBucket(
        id: \Card.id,
        remote: RemoteSource { [Card(id: 1, code: "standard")] }
    )
    let cardsByRegion: Partitioned<String, IdentifiedBucket<Card, RemoteKind.Snapshot>> = Partitioned { region in
        IndexedBucket(
            id: \Card.id,
            remote: RemoteSource { [Card(id: 2, code: region)] }
        )
    }
    let cardsByCode: IndexedBucket<String, Card, Never, RemoteKind.Snapshot> = IndexedBucket(
        id: \Card.code,
        remote: RemoteSource { [Card(id: 1, code: "standard")] }
    )
    let itemsByRegion: Partitioned<String, IndexedBucket<String, Item, Never, RemoteKind.Snapshot>> = Partitioned { region in
        IndexedBucket(
            id: \Item.code,
            remote: RemoteSource { [Item(code: region)] }
        )
    }
}

private nonisolated enum CardOperation: Sendable { case clear }
private nonisolated enum OptionOperation: Sendable { case set(Bool) }

@MainActor
private protocol MutableBucketRepository {
    var cards: IndexedBucket<Int, Card, CardOperation, RemoteKind.Snapshot> { get }
    var cardsByRegion: Partitioned<String, IndexedBucket<Int, Card, CardOperation, RemoteKind.Snapshot>> { get }
    var option: ValueBucket<Bool, OptionOperation, RemoteKind.Snapshot> { get }
    var optionsByRegion: Partitioned<String, ValueBucket<Bool, OptionOperation, RemoteKind.Snapshot>> { get }
}

@MainActor
private struct MutableAliasRepository: MutableBucketRepository {
    let cards: MutableIdentifiedBucket<Card, CardOperation, RemoteKind.Snapshot> = IndexedBucket(
        id: \Card.id,
        remote: RemoteSource { [Card(id: 1, code: "standard")] },
        mutate: { (_: CardOperation) in .update { _ in .available([]) } }
    )
    let cardsByRegion: Partitioned<String, MutableIdentifiedBucket<Card, CardOperation, RemoteKind.Snapshot>> = Partitioned { region in
        IndexedBucket(
            id: \Card.id,
            remote: RemoteSource { [Card(id: 1, code: region)] },
            mutate: { (_: CardOperation) in .update { _ in .available([]) } }
        )
    }
    let option: ValueBucket<Bool, OptionOperation, RemoteKind.Snapshot> = ValueBucket(
        remote: RemoteSource { false },
        mutate: { (operation: OptionOperation) in
            switch operation {
            case let .set(value): return .update { _ in .available(value) }
            }
        }
    )
    let optionsByRegion: Partitioned<String, ValueBucket<Bool, OptionOperation, RemoteKind.Snapshot>> = Partitioned { _ in
        ValueBucket(
            remote: RemoteSource { false },
            mutate: { (operation: OptionOperation) in
                switch operation {
                case let .set(value): return .update { _ in .available(value) }
                }
            }
        )
    }
}
