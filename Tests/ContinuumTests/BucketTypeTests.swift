import Continuum
import Observation
import Testing

@Suite("Bucket types")
struct BucketTypeTests {
    @Test("Each capability is Sendable without requiring a second protocol")
    func sendableCapabilities() {
        // A combined existential can stay Sendable even if one of its protocols loses it.
        func requireSendable<T: Sendable>(_: T.Type) {}
        requireSendable((any Source<Int>).self)
        requireSendable((any LocalLoading).self)
        requireSendable((any RemoteLoading).self)
        requireSendable((any Paginating).self)
        requireSendable((any Mutating<OptionOperation>).self)
        requireSendable((any Resetting).self)
    }

    @Test("A refresh can send standalone and combined capabilities to child tasks")
    func concurrentRefresh() async {
        let feeds = Partitioned<Int, any Source<[Int]> & RemoteLoading> { id in
            Bucket(remote: .snapshot { [id] })
        }
        let first = feeds[1]
        let second: any RemoteLoading = feeds[2]
        async let firstLoad: Void = first.load(using: .remote)
        async let secondLoad: Void = second.load(using: .remote)
        _ = await (firstLoad, secondLoad)

        #expect(first.value == .available([1]))
        #expect(feeds[2].value == .available([2]))
    }

    @Test("Views can use the same source for editable buckets and composed results")
    func sourceCapabilities() async throws {
        typealias Cards = IdentifiedArrayOf<Card>
        let bucket = Bucket(
            Cards.self,
            remote: .initial {
                Page(value: [Card(id: 1, code: "a")], next: 2)
            } next: { id in
                Page(value: [Card(id: id, code: "b")], next: nil)
            },
            mutate: { (cards: Cards) in .update { _ in .available(cards) } }
        )
        let pages: any Source<Cards> & Paginating & Mutating<Cards> & RemoteLoading = bucket
        let child = Composition { Input(pages) } transform: { $0 }
        let sources: [any Source<Cards>] = [pages, child]
        for source in sources {
            await source.load()
            #expect(source.isLoaded)
            #expect(!source.isLoading)
            #expect(source.error == nil)
            #expect(source[1].map(\.code) == .available("a"))
            for try await update in source {
                #expect(try update.value.get().ids == [1])
                break
            }
        }
        try await pages.loadNext()
        #expect(!pages.pagination.hasNextPage)
        #expect(pages[2].map(\.code) == .available("b"))
        try await pages.mutate([Card(id: 3, code: "c")])
        #expect(pages[3].map(\.code) == .available("c"))
        await pages.load(using: .remote)
        #expect(try pages.value.get().ids == [1])
        #expect(pages.pagination.hasNextPage)
    }

    @Test("Partitions expose only the requested capabilities and share one bucket per key")
    func partitionCapabilities() async throws {
        typealias Options = any Source<Bool> & RemoteLoading & Mutating<OptionOperation> & Resetting
        let options = Partitioned<String, Options> { _ in
            Bucket(remote: .snapshot { false }, mutate: { (edit: OptionOperation) in
                switch edit {
                case .set(let flag): .update { _ in .available(flag) }
                }
            })
        }

        let loader: any RemoteLoading = options["A"]
        let editor: any Mutating<OptionOperation> = options["A"]
        await loader.load(using: .remote)
        #expect(options["A"].value == .available(false))
        try await editor.mutate(.set(true))
        await loader.load(using: .local)
        #expect(options["A"].value == .available(true))
        #expect(options["B"].value == .unavailable)

        let resetter: any Resetting = options["A"]
        try await resetter.reset()
        #expect(options["A"].value == .unavailable)
        await loader.load(using: .remote)
        #expect(options["A"].value == .available(false))
    }

    @Test("A custom Source receives load() unless its input explicitly forwards the policy",
          arguments: [CompositionLoadPolicy.automatic, .local, .remoteWhenAvailable])
    func customSourcePolicy(policy: CompositionLoadPolicy) async {
        let source = CustomSource()
        let direct = Composition { Input(source) } transform: { $0 }
        await direct.load(using: policy)
        #expect(source.automaticCalls == 1)
        #expect(source.policies.isEmpty)
        #expect(direct.value == .available(1))

        let adapted = Composition {
            Input(id: source, update: { Update(value: source.value, error: source.error) }) { requested in
                await source.load(using: requested)
            }
        } transform: { $0 }
        await adapted.load(using: policy)
        #expect(source.automaticCalls == 1)
        #expect(source.policies == [policy])
        #expect(adapted.value == .available(policy == .remoteWhenAvailable ? 2 : 1))
    }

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
        let values = Bucket(local: .inMemory(initialValue: .available([1, 2, 1])))
        #expect(values.value == .available([1, 2, 1]))
    }

    @Test("Array pages append and identified pages update existing entries")
    func paginatedArrays() async throws {
        let source = RemoteSource.initial {
            Page(value: [2, 1], next: 3)
        } next: { Page(value: [1, $0], next: nil) }
        let value = Bucket(remote: source)
        let indexed = Bucket(remote: .initial {
            Page(value: indexedInts([2, 1]), next: 3)
        } next: { Page(value: indexedInts([1, $0]), next: nil) })

        await value.load()
        await indexed.load()
        #expect(indexed[3] == .unavailable)
        try await value.loadNext()
        try await indexed.loadNext()
        #expect(value.value == .available([2, 1, 1, 3]))
        #expect(try indexed.value.get().ids == [2, 1, 3])
        #expect(indexed[3] == .available(3))

        try await indexed.reset()
        await indexed.load()
        #expect(indexed[3] == .unavailable)
        #expect(indexed.pagination.hasNextPage)
        #expect(!value.pagination.hasNextPage)
    }

    @Test("Paginated buckets infer a custom index with and without a mutation handler")
    func paginatedConstruction() async throws {
        let source = RemoteSource.initial {
            Page(value: IdentifiedArray(uniqueElements: [Item(code: "a")], id: \.code), next: "b")
        } next: { cursor in
            Page(value: IdentifiedArray(uniqueElements: [Item(code: cursor)], id: \.code), next: nil)
        }
        let readOnly = Bucket(remote: source)
        let editable = Bucket(remote: source, mutate: { (code: String) in
            .update(id: "a") { _ in Item(code: code) }
        })
        let _: Bucket<IdentifiedArray<String, Item>, Never, LoadingKind.RemotePaginated> = readOnly
        let _: Bucket<IdentifiedArray<String, Item>, String, LoadingKind.RemotePaginated> = editable

        await readOnly.load()
        await editable.load()
        try await editable.mutate("edited")
        try await readOnly.loadNext()
        try await editable.loadNext()
        #expect(try readOnly.value.get().ids == ["a", "b"])
        #expect(try editable.value.get().ids == ["edited", "b"])
    }

    @Test("Sources choose independent indexes and support typed mutation on a custom ID")
    func sharedSource() async throws {
        let cards = [Card(id: 1, code: "a"), Card(id: 2, code: "b")]
        let plan: MutationPlan<IdentifiedArray<String, Card>> = .update(id: "a") { card in
            Card(id: card.id, code: "c")
        }
        let handler: @MainActor @Sendable (String) -> MutationPlan<IdentifiedArray<String, Card>> = { code in
            code == "a" ? plan : .noChange
        }
        let byCode = Bucket(
            IdentifiedArray<String, Card>.self,
            remote: .snapshot { IdentifiedArray(uniqueElements: cards, id: \.code) },
            mutate: handler
        )
        let byID = Bucket(remote: .snapshot { IdentifiedArrayOf<Card>(uniqueElements: cards) })
        await byCode.load()
        await byID.load()
        #expect(try byCode["a"].get().id == 1)
        try await byCode.mutate("a")
        #expect(try byCode.value.get().ids == ["c", "b"])
        #expect(byID[1].map(\.code) == .available("a"))
        #expect(try byCode["c"].get().id == 1)
    }

    @Test("Whole edits preserve the replacement collection's index and all its entries")
    func replacementKeyPath() async throws {
        let replacement = IdentifiedArray(
            uniqueElements: [Card(id: 1, code: "a"), Card(id: 1, code: "bb")],
            id: \Card.code.count
        )
        let bucket = Bucket(
            IdentifiedArrayOf<Card>.self,
            local: .inMemory(initialValue: .available([])),
            mutate: { (cards: IdentifiedArrayOf<Card>) in .update { _ in .available(cards) } }
        )
        try await bucket.mutate(replacement)
        #expect(try bucket.value.get().ids == [1, 2])
        #expect(try bucket[1].get().code == "a")
        #expect(try bucket[2].get().code == "bb")
    }

    @Test("An identified snapshot determines the item and ID types")
    func indexedLookup() async throws {
        let first = Card(id: 1, code: "first")
        let last = Card(id: 1, code: "last")
        let seed = IdentifiedArrayOf([first, last], uniquingIDsWith: { _, latest in latest })
        let bucket = Bucket(local: .inMemory(initialValue: .available(seed)))
        #expect(try bucket.value.get().count == 1)
        #expect(bucket[1].map(\.code) == .available("last"))
        try await bucket.reset()
        #expect(!bucket[1].isAvailable)
    }

    @Test("Items distinguish positions from numeric IDs and observe changes after a read")
    func identifiedItems() async throws {
        let bucket = Bucket(IdentifiedArrayOf<Card>.self, local: .inMemory(initialValue: .available([
            Card(id: 1, code: "latest"), Card(id: 0, code: "second"),
        ])))
        var copy = try bucket.value.get()
        #expect(Array(copy.ids) == [1, 0])
        #expect(copy[0].code == "latest")
        #expect(copy[id: 0]?.code == "second")
        #expect(copy[id: 2] == nil)
        copy.remove(id: 1)
        #expect(try bucket.value.get().count == 2)

        try await confirmation { changed in
            withObservationTracking {
                _ = bucket[0]
            } onChange: {
                changed()
            }
            try await bucket.reset()
        }
        #expect(!bucket.isLoaded)
        #expect(copy[id: 0]?.code == "second")
    }

    @Test("Buckets with the same name have independent snapshots")
    func namedBuckets() {
        let first = Bucket(IdentifiedArrayOf<Card>.self, name: "cards")
        let second = Bucket(
            IdentifiedArrayOf<Card>.self, name: "cards",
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
        let bucket = Bucket(
            IdentifiedArrayOf<Card>.self, local: .inMemory(initialValue: .available([Card(id: 1, code: "a")])),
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

    @Test("Repository properties infer bucket types from their sources")
    func repositorySnapshots() async {
        let repository: any BucketRepository = TestRepository()
        await repository.options.load()
        #expect(repository.options.value == .available(true))
        await repository.optionsByRegion["eu"].load()
        #expect(repository.optionsByRegion["eu"].value == .available(["eu"]))
        await repository.cards.load()
        #expect(repository.cards[1].map(\.code) == .available("standard"))
        await repository.cardsByRegion["eu"].load()
        #expect(repository.cardsByRegion["eu"][2].map(\.code) == .available("eu"))
        await repository.cardsByCode.load()
        #expect(repository.cardsByCode["standard"].map(\.id) == .available(1))
        await repository.itemsByRegion["eu"].load()
        #expect(repository.itemsByRegion["eu"]["eu"].map(\.code) == .available("eu"))
    }

    @Test("Typed buckets preserve operations in repository requirements and partitions")
    func mutableRepositorySnapshots() async throws {
        let repository: any MutableBucketRepository = MutableTestRepository()
        let indexed: Partitioned<String, Bucket<IdentifiedArrayOf<Card>, CardOperation, LoadingKind.Remote>> =
            repository.cardsByRegion
        let cards: Bucket<IdentifiedArrayOf<Card>, CardOperation, LoadingKind.Remote> = repository.cards

        await cards.load()
        await indexed["eu"].load()
        await indexed["us"].load()
        await repository.option.load()
        await repository.optionsByRegion["eu"].load()

        try await cards.mutate(.clear)
        try await indexed["eu"].mutate(.clear)
        try await repository.option.mutate(.set(true))
        try await repository.optionsByRegion["eu"].mutate(.set(true))

        #expect(cards.isLoaded)
        #expect(try cards.value.get().isEmpty)
        #expect(try indexed["eu"].value.get().isEmpty)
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
    var options: Bucket<Bool, Never, LoadingKind.Remote> { get }
    var optionsByRegion: Partitioned<String, Bucket<[String], Never, LoadingKind.Remote>> { get }
    var cards: Bucket<IdentifiedArrayOf<Card>, Never, LoadingKind.Remote> { get }
    var cardsByRegion: Partitioned<String, Bucket<IdentifiedArrayOf<Card>, Never, LoadingKind.Remote>> { get }
    var cardsByCode: Bucket<IdentifiedArray<String, Card>, Never, LoadingKind.Remote> { get }
    var itemsByRegion: Partitioned<String, Bucket<IdentifiedArray<String, Item>, Never, LoadingKind.Remote>> { get }
}

@MainActor
private struct TestRepository: BucketRepository {
    let options = Bucket(remote: .snapshot { true })
    let optionsByRegion = Partitioned { (region: String) in
        Bucket(
            remote: .snapshot { [region] }
        )
    }
    let cards = Bucket(
        IdentifiedArrayOf<Card>.self,
        remote: .snapshot { [Card(id: 1, code: "standard")] }
    )
    let cardsByRegion = Partitioned { (region: String) in
        Bucket(
            IdentifiedArrayOf<Card>.self,
            remote: .snapshot { [Card(id: 2, code: region)] }
        )
    }
    let cardsByCode = Bucket(
        remote: .snapshot { IdentifiedArray(uniqueElements: [Card(id: 1, code: "standard")], id: \.code) }
    )
    let itemsByRegion = Partitioned { (region: String) in
        Bucket(
            remote: .snapshot { IdentifiedArray(uniqueElements: [Item(code: region)], id: \.code) }
        )
    }
}

private nonisolated enum CardOperation: Sendable { case clear }
private nonisolated enum OptionOperation: Sendable { case set(Bool) }

@MainActor
private protocol MutableBucketRepository {
    var cards: Bucket<IdentifiedArrayOf<Card>, CardOperation, LoadingKind.Remote> { get }
    var cardsByRegion: Partitioned<String, Bucket<IdentifiedArrayOf<Card>, CardOperation, LoadingKind.Remote>> { get }
    var option: Bucket<Bool, OptionOperation, LoadingKind.Remote> { get }
    var optionsByRegion: Partitioned<String, Bucket<Bool, OptionOperation, LoadingKind.Remote>> { get }
}

@MainActor
private struct MutableTestRepository: MutableBucketRepository {
    let cards = Bucket(
        IdentifiedArrayOf<Card>.self,
        remote: .snapshot { [Card(id: 1, code: "standard")] },
        mutate: { (_: CardOperation) in .update { _ in .available([]) } }
    )
    let cardsByRegion = Partitioned { (region: String) in
        Bucket(
            IdentifiedArrayOf<Card>.self,
            remote: .snapshot { [Card(id: 1, code: region)] },
            mutate: { (_: CardOperation) in .update { _ in .available([]) } }
        )
    }
    let option = Bucket(
        remote: .snapshot { false },
        mutate: { (operation: OptionOperation) in
            switch operation {
            case let .set(value): return .update { _ in .available(value) }
            }
        }
    )
    let optionsByRegion = Partitioned { (_: String) in
        Bucket(
            remote: .snapshot { false },
            mutate: { (operation: OptionOperation) in
                switch operation {
                case let .set(value): return .update { _ in .available(value) }
                }
            }
        )
    }
}

private nonisolated struct Post: Sendable, Identifiable, Equatable {
    let id: Int
    let authorID: Int
    let title: String
}

private typealias Posts = IdentifiedArrayOf<Post>

extension BucketTypeTests {
    @Test("A remote snapshot supplies its own index before and after reset")
    func remoteIndex() async throws {
        let post = Post(id: 1, authorID: 11, title: "First")
        let changed = Post(id: 2, authorID: 11, title: "New")
        let seed = Posts(uniqueElements: [post], id: \.authorID)
        let bucket = Bucket(
            local: .inMemory(initialValue: .available(seed)),
            remote: .snapshot { Posts(uniqueElements: [post, changed]) }
        )
        #expect(bucket[11] == .available(post))
        await bucket.load(using: .remote)
        #expect(try bucket.value.get().ids == [1, 2])
        #expect(!bucket[11].isAvailable)
        try await bucket.reset()
        await bucket.load()
        #expect(bucket[1] == .available(post))
        #expect(bucket[2] == .available(changed))
    }

    @Test("Local reads and committed writes keep the index supplied by the store")
    func storeIndex() async throws {
        let post = Post(id: 1, authorID: 11, title: "First")
        let changed = Post(id: 2, authorID: 11, title: "Updated")
        let byAuthor = Posts(uniqueElements: [post], id: \.authorID)
        let reads = AsyncStream<Posts>.makeStream()
        reads.continuation.yield(byAuthor)
        reads.continuation.yield([changed])
        reads.continuation.finish()
        let bucket = Bucket(
            local: .read {
                for await posts in reads.stream { return .available(posts) }
                return .unavailable
            } write: { proposed in
                #expect((try? proposed.cacheValue.get())?[id: 1] == post)
                return .available(byAuthor)
            },
            remote: .snapshot { Posts(uniqueElements: [post]) },
            mutate: { (posts: Posts) in .update { _ in .available(posts) } }
        )
        await bucket.load()
        #expect(bucket[11] == .available(post))
        await bucket.load(using: .local)
        #expect(bucket[2] == .available(changed))
        await bucket.load(using: .remote)
        #expect(bucket[11] == .available(post))
        try await bucket.mutate([post])
        #expect(bucket[11] == .available(post))
        #expect(!bucket[1].isAvailable)
    }

    @Test("Indexed pages retain their snapshot type through iteration and relationships")
    func indexedPages() async throws {
        let first: @Sendable () -> Page<Posts, Int> = {
            Page(value: [Post(id: 7, authorID: 3, title: "A"), Post(id: 0, authorID: 3, title: "B")], next: 1)
        }
        let next: @Sendable (Int) -> Page<Posts, Int> = { _ in
            Page(value: [Post(id: 7, authorID: 3, title: "C"), Post(id: 2, authorID: 5, title: "D")], next: nil)
        }
        let source = RemoteSource.initial(first, next: next)
        let bucket = Bucket(remote: source)
        let rows = Composition {
            Input(bucket).resolving(\.authorID) { id in String(id) }
        } transform: { pair in pair.root }
        await rows.load()
        let initial: Posts = try rows.value.get()
        #expect(initial[0].id == 7)
        #expect(initial[id: 0]?.title == "B")
        try await bucket.loadNext()
        var updates = bucket.makeAsyncIterator()
        let event: Update<Posts>? = await updates.next()
        #expect(try event?.value.get().map(\.title) == ["C", "B", "D"])
        await rows.load()
        #expect(try rows.value.get().ids == [7, 0, 2])
        #expect(try rows.value.get()[id: 7]?.title == "C")
    }
}

/// A consumer-defined wrapper with its own policy-aware overload.
@MainActor
@Observable
private final class CustomSource: Source {
    typealias Snapshot = Int
    typealias Element = Update<Int>

    private let bucket = Bucket(
        Int.self,
        local: .inMemory(initialValue: .available(1)),
        remote: .snapshot { 2 }
    )
    private(set) var automaticCalls = 0
    private(set) var policies: [CompositionLoadPolicy] = []

    var value: Availability<Int> { bucket.value }
    var error: (any Error)? { bucket.error }
    var isLoading: Bool { bucket.isLoading }

    func load() async {
        automaticCalls += 1
        await bucket.load()
    }

    func load(using policy: CompositionLoadPolicy) async {
        policies.append(policy)
        switch policy {
        case .automatic: await bucket.load()
        case .local: await bucket.load(using: .local)
        case .remoteWhenAvailable: await bucket.load(using: .remote)
        }
    }

    nonisolated func makeAsyncIterator() -> AsyncStream<Element>.Iterator {
        bucket.makeAsyncIterator()
    }
}
