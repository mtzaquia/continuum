import Continuum
import Testing

@Suite("Keys")
struct KeyTests {
    @Test("An optional value projection preserves the outer availability layer")
    func optionalAvailabilityProjection() {
        #expect(Availability.available(1).optionalValue == 1)
        #expect(Availability<Int>.unavailable.optionalValue == nil)

        let presentNil: Int?? = Availability<Int?>.available(nil).optionalValue
        let absent: Int?? = Availability<Int?>.unavailable.optionalValue
        #expect(presentNil == .some(nil))
        #expect(absent == nil)
    }

    @Test("Singleton keys use namespace and version identity")
    func singletonIdentity() {
        let first = Key<Int>("settings.launch-count")
        let same = Key<Int>("settings.launch-count")
        let migrated = Key<Int>("settings.launch-count", version: 2)

        #expect(first == same)
        #expect(first != migrated)
    }

    @Test("Indexed keys retain their typed index and value contract")
    func indexedIdentity() {
        nonisolated struct Post: Sendable {
            let id: Int
        }

        let first = IndexedKey<Int, Post>("posts", indexedBy: \.id)
        let same = IndexedKey<Int, Post>("posts", indexedBy: \.id)
        let other = IndexedKey<Int, Post>("comments", indexedBy: \.id)

        #expect(first == same)
        #expect(first != other)
    }

    @Test("Identifiable values use their id by default")
    func identifiableIndex() {
        nonisolated struct Post: Identifiable, Sendable {
            let id: Int
        }

        let posts = IndexedKey<Post.ID, Post>("posts", version: 2)
        let post = Post(id: 42)

        #expect(posts.namespace == "posts")
        #expect(posts.version == 2)
        #expect(posts.input(for: post) == post.id)
        #expect(posts.value(for: post.id, in: [post]).map(\.id) == .available(post.id))
    }

    @Test("Repository requirements use bucket aliases and infer key types at construction")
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

    @Test("Typed bucket aliases preserve operations in repository requirements and partitions")
    func mutableRepositoryAliases() async throws {
        let repository: any MutableBucketRepository = MutableAliasRepository()
        let indexed: PartitionedMutableIndexedBucket<String, Int, Card, CardOperation, RemoteKind.Snapshot> =
            repository.cardsByRegion
        let cards: Bucket<IndexedKey<Int, Card>, CardOperation, RemoteKind.Snapshot> = repository.cards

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
    var options: ValueBucket<Bool, RemoteKind.Snapshot> { get }
    var optionsByRegion: PartitionedValueBucket<String, [String], RemoteKind.Snapshot> { get }
    var cards: IdentifiedBucket<Card, RemoteKind.Snapshot> { get }
    var cardsByRegion: PartitionedIdentifiedBucket<String, Card, RemoteKind.Snapshot> { get }
    var cardsByCode: IndexedBucket<String, Card, RemoteKind.Snapshot> { get }
    var itemsByRegion: PartitionedIndexedBucket<String, String, Item, RemoteKind.Snapshot> { get }
}

@MainActor
private struct AliasRepository: BucketRepository {
    let options: ValueBucket<Bool, RemoteKind.Snapshot> = Bucket(Key("options"), remote: RemoteSource { true })
    let optionsByRegion: PartitionedValueBucket<String, [String], RemoteKind.Snapshot> = PartitionedBucket(
        Key("options-by-region"),
        partitionedBy: String.self,
        remote: { region in RemoteSource { [region] } }
    )
    let cards: IdentifiedBucket<Card, RemoteKind.Snapshot> = Bucket(
        IndexedKey("cards"),
        remote: RemoteSource { [Card(id: 1, code: "standard")] }
    )
    let cardsByRegion: PartitionedIdentifiedBucket<String, Card, RemoteKind.Snapshot> = PartitionedBucket(
        IndexedKey("cards-by-region"),
        partitionedBy: String.self,
        remote: { region in RemoteSource { [Card(id: 2, code: region)] } }
    )
    let cardsByCode: IndexedBucket<String, Card, RemoteKind.Snapshot> = Bucket(
        IndexedKey("cards-by-code", indexedBy: \.code),
        remote: RemoteSource { [Card(id: 1, code: "standard")] }
    )
    let itemsByRegion: PartitionedIndexedBucket<String, String, Item, RemoteKind.Snapshot> = PartitionedBucket(
        IndexedKey("items-by-region", indexedBy: { $0.code }),
        partitionedBy: String.self,
        remote: { region in RemoteSource { [Item(code: region)] } }
    )
}

private nonisolated enum CardOperation: Sendable { case clear }
private nonisolated enum OptionOperation: Sendable { case set(Bool) }

@MainActor
private protocol MutableBucketRepository {
    var cards: MutableIndexedBucket<Int, Card, CardOperation, RemoteKind.Snapshot> { get }
    var cardsByRegion: PartitionedBucket<String, IndexedKey<Int, Card>, CardOperation, RemoteKind.Snapshot> { get }
    var option: MutableValueBucket<Bool, OptionOperation, RemoteKind.Snapshot> { get }
    var optionsByRegion: PartitionedMutableValueBucket<String, Bool, OptionOperation, RemoteKind.Snapshot> { get }
}

@MainActor
private struct MutableAliasRepository: MutableBucketRepository {
    let cards: MutableIdentifiedBucket<Card, CardOperation, RemoteKind.Snapshot> = Bucket(
        IndexedKey("cards"),
        remote: RemoteSource { [Card(id: 1, code: "standard")] },
        mutate: Mutate { (_: CardOperation) in .update { _ in .available([]) } }
    )
    let cardsByRegion: PartitionedMutableIdentifiedBucket<String, Card, CardOperation, RemoteKind.Snapshot> = PartitionedBucket(
        IndexedKey("cards-by-region"),
        partitionedBy: String.self,
        remote: { region in RemoteSource { [Card(id: 1, code: region)] } },
        mutate: { _ in Mutate { (_: CardOperation) in .update { _ in .available([]) } } }
    )
    let option: MutableValueBucket<Bool, OptionOperation, RemoteKind.Snapshot> = Bucket(
        Key("option"),
        remote: RemoteSource { false },
        mutate: Mutate { (operation: OptionOperation) in
            switch operation {
            case let .set(value): return .update { _ in .available(value) }
            }
        }
    )
    let optionsByRegion: PartitionedMutableValueBucket<String, Bool, OptionOperation, RemoteKind.Snapshot> = PartitionedBucket(
        Key("options-by-region"),
        partitionedBy: String.self,
        remote: { _ in RemoteSource { false } },
        mutate: { _ in
            Mutate { (operation: OptionOperation) in
                switch operation {
                case let .set(value): return .update { _ in .available(value) }
                }
            }
        }
    )
}
