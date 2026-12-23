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
        requireSendable((any Mutating<OptionMutations>).self)
        requireSendable((any Resetting).self)
    }

    @Test("A read-only bucket keeps its local capabilities after mapping")
    func readOnlyCapabilities() async {
        let bucket = Bucket(Bool.self, local: .inMemory(initialValue: .available(true)))
        let mapped = Mapped(bucket) { $0 ? "On" : "Off" }
        for source: any LocalLoading in [bucket, mapped] {
            #expect(!(source is any Mutating))
            #expect(!(source is any RemoteLoading))
            await source.load(using: .local)
        }
        #expect(mapped.value == .available("On"))
    }

    @Test("Named calls bind through concrete, generic and mapped interfaces")
    func directLookup() async throws {
        func enable<Editor: Mutating<OptionMutations>>(_ editor: Editor) async throws {
            try await editor.set(true)
        }

        let repository = MutableTestRepository()
        let bucket = repository.optionsByRegion["eu"]
        let mapped = Mapped(bucket) { $0 ? "On" : "Off" }
        await mapped.load(using: .remote)
        let set: BoundMutation<Bool, Void> = mapped.set
        try await bucket.set(true)
        #expect(mapped.value == .available("On"))
        try await set(false)
        #expect(bucket.value == .available(false))
        try await enable(mapped)
        #expect(mapped.value == .available("On"))
        #expect(repository.optionsByRegion["us"].value == .unavailable)
    }

    @Test("A custom editor forwards a plain mutation key path synchronously", arguments: BucketForm.allCases)
    func forwardedMutation(form: BucketForm) async throws {
        struct Editor: Mutating {
            typealias Operations = OptionMutations
            let source: any Mutating<Operations>

            nonisolated subscript<Input, Output>(
                dynamicMember key: KeyPath<Operations, Operations.Mutation<Input, Output>>
            ) -> BoundMutation<Input, Output> {
                source[dynamicMember: key]
            }
        }

        let bucket = Bucket(
            Bool.self, local: .inMemory(initialValue: .available(false)), mutations: OptionMutations()
        ).tested(as: form)
        let editor = Editor(source: bucket)
        let set = editor.set
        #expect(bucket.value == .available(false))
        try await set(true)
        #expect(bucket.value == .available(true))
    }

    @Test("A visible reset method takes precedence over a mutation with the same name",
          arguments: BucketForm.allCases)
    func mutationNameCollision(form: BucketForm) async throws {
        struct Edits: MutationSet {
            typealias Snapshot = Int
            let reset: Mutation<Void, Void> = .update { value, _ in .available(value + 1) }
        }
        let source = Bucket(
            Int.self, local: .inMemory(initialValue: .available(0)), mutations: Edits()
        ).tested(as: form)
        let editor: any Mutating<Edits> = source

        try await editor.reset()
        #expect(source.value == .available(1))
        try await source[dynamicMember: \.reset]()
        #expect(source.value == .available(2))
        try await source.reset()
        #expect(source.value == .unavailable)
    }

    @Test("A refresh can send standalone and combined capabilities to child tasks", arguments: BucketForm.allCases)
    func concurrentRefresh(form: BucketForm) async {
        let feeds = Partitioned<Int, any Source<[Int]> & RemoteLoading> { id in
            Bucket(remote: .snapshot { [id] }).tested(as: form)
        }
        let first = feeds[1]
        let second: any RemoteLoading = feeds[2]
        async let firstLoad: Void = first.load(using: .remote)
        async let secondLoad: Void = second.load(using: .remote)
        _ = await (firstLoad, secondLoad)

        #expect(first.value == .available([1]))
        #expect(feeds[2].value == .available([2]))
    }

    @Test("Views can use the same source for editable buckets and composed results",
          arguments: BucketForm.allCases)
    func sourceCapabilities(form: BucketForm) async throws {
        typealias Cards = IdentifiedArrayOf<Card>
        let bucket = Bucket(
            Cards.self,
            remote: .initial {
                Page(value: [Card(id: 1, code: "a")], next: 2)
            } next: { id in
                Page(value: [Card(id: id, code: "b")], next: nil)
            },
            mutations: Replacement<Cards>()
        ).tested(as: form)
        let pages: any Source<Cards> & Paginating & Mutating<Replacement<Cards>> & RemoteLoading = bucket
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
        try await pages.replace([Card(id: 3, code: "c")])
        #expect(pages[3].map(\.code) == .available("c"))
        await pages.load(using: .remote)
        #expect(try pages.value.get().ids == [1])
        #expect(pages.pagination.hasNextPage)
    }

    @Test("One key closure works with local storage and remote partitions", arguments: BucketForm.allCases)
    func sharedInvalidationKey(form: BucketForm) async {
        nonisolated struct Key: Equatable { let generation: Int }
        let session = TestSession()
        let key = { @MainActor in Key(generation: session.generation) }
        let local = Bucket(
            Int.self, invalidationKey: key, local: .inMemory(initialValue: .available(9))
        ).tested(as: form)
        let feeds = Partitioned<Int, any Source<[Int]> & RemoteLoading & Paginating> { id in
            Bucket(
                name: "posts", invalidationKey: key,
                remote: .initial { Page(value: [id], next: 2) } next: { Page(value: [$0], next: nil) }
            ).tested(as: form)
        }
        #expect(!(local is any RemoteLoading))
        await local.load(using: .local)
        await feeds[1].load(using: .remote)
        await feeds[2].load()
        #expect(feeds[1].pagination.hasNextPage)
        session.generation += 1
        #expect(!feeds[1].pagination.hasNextPage)
        #expect(feeds[2].value == .unavailable)
        #expect(local.value == .unavailable)
        await feeds[1].load()
        #expect(feeds[1].value == .available([1]))
        #expect(feeds[2].value == .unavailable)
    }

    @Test("Partitions expose only the requested capabilities and share one bucket per key",
          arguments: BucketForm.allCases)
    func partitionCapabilities(form: BucketForm) async throws {
        typealias Options = any Source<Bool> & RemoteLoading & Mutating<OptionMutations> & Resetting
        let options = Partitioned<String, Options> { _ in
            Bucket(remote: .snapshot { false }, mutations: OptionMutations()).tested(as: form)
        }

        let loader: any RemoteLoading = options["A"]
        let editor: any Mutating<OptionMutations> = options["A"]
        await loader.load(using: .remote)
        #expect(options["A"].value == .available(false))
        try await editor.set(true)
        await loader.load(using: .local)
        #expect(options["A"].value == .available(true))
        #expect(options["B"].value == .unavailable)

        loader.markStale()
        #expect(options["A"].value == .available(true))
        await options["A"].load()
        #expect(options["A"].value == .available(false))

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

    @Test("Load forwarding applies to a custom source through the public source protocol",
          arguments: [LoadForwarding.always, .ifUnavailable, .skip])
    func customSourceForwarding(forwarding: LoadForwarding) async {
        let source = CustomSource()
        let input: any Source<Int> = source
        let screen = Composition {
            Input(input, loadForwarding: forwarding)
        } transform: { $0 }
        await screen.load(using: .remoteWhenAvailable)
        #expect(source.automaticCalls == (forwarding == .always ? 1 : 0))
        #expect(screen.value == .available(1))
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

    @Test("A collection used as a single value preserves duplicates", arguments: BucketForm.allCases)
    func atomicArray(form: BucketForm) {
        let values = Bucket(local: .inMemory(initialValue: .available([1, 2, 1]))).tested(as: form)
        #expect(values.value == .available([1, 2, 1]))
    }

    @Test("Array pages append and identified pages update existing entries", arguments: BucketForm.allCases)
    func paginatedArrays(form: BucketForm) async throws {
        let source = RemoteSource.initial {
            Page(value: [2, 1], next: 3)
        } next: { Page(value: [1, $0], next: nil) }
        let value = Bucket(remote: source).tested(as: form)
        let indexed = Bucket(remote: .initial {
            Page(value: indexedInts([2, 1]), next: 3)
        } next: { Page(value: indexedInts([1, $0]), next: nil) }).tested(as: form)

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

    @Test("Paginated buckets infer a custom index with and without mutations",
          arguments: BucketForm.allCases)
    func paginatedConstruction(form: BucketForm) async throws {
        let source = RemoteSource.initial {
            Page(value: IdentifiedArray(uniqueElements: [Item(code: "a")], id: \.code), next: "b")
        } next: { cursor in
            Page(value: IdentifiedArray(uniqueElements: [Item(code: cursor)], id: \.code), next: nil)
        }
        let readOnlyBase = Bucket(remote: source)
        typealias Edits = TestEdits<IdentifiedArray<String, Item>, String>
        let editableBase = Bucket(remote: source, mutations: Edits(
            edit: .update(id: \.self) { _, _ in Item(code: "edited") }
        ))
        let _: Bucket<IdentifiedArray<String, Item>, Never, LoadingKind.RemotePaginated> = readOnlyBase
        let _: Bucket<IdentifiedArray<String, Item>, Edits, LoadingKind.RemotePaginated> = editableBase

        let readOnly = readOnlyBase.tested(as: form)
        let editable = editableBase.tested(as: form)
        await readOnly.load()
        await editable.load()
        try await editable.edit("a")
        try await readOnly.loadNext()
        try await editable.loadNext()
        #expect(try readOnly.value.get().ids == ["a", "b"])
        #expect(try editable.value.get().ids == ["edited", "b"])
    }

    @Test("Sources choose independent indexes and support typed mutation on a custom ID",
          arguments: BucketForm.allCases)
    func sharedSource(form: BucketForm) async throws {
        let cards = [Card(id: 1, code: "a"), Card(id: 2, code: "b")]
        let edits = TestEdits<IdentifiedArray<String, Card>, String>(
            edit: .update(id: \.self) { card, _ in Card(id: card.id, code: "c") }
        )
        let byCode = Bucket(
            IdentifiedArray<String, Card>.self,
            remote: .snapshot { IdentifiedArray(uniqueElements: cards, id: \.code) },
            mutations: edits
        ).tested(as: form)
        let byID = Bucket(remote: .snapshot { IdentifiedArrayOf<Card>(uniqueElements: cards) }).tested(as: form)
        await byCode.load()
        await byID.load()
        #expect(try byCode["a"].get().id == 1)
        try await byCode.edit("a")
        #expect(try byCode.value.get().ids == ["c", "b"])
        #expect(byID[1].map(\.code) == .available("a"))
        #expect(try byCode["c"].get().id == 1)
    }

    @Test("Whole edits preserve the replacement collection's index and all its entries",
          arguments: BucketForm.allCases)
    func replacementKeyPath(form: BucketForm) async throws {
        let replacement = IdentifiedArray(
            uniqueElements: [Card(id: 1, code: "a"), Card(id: 1, code: "bb")],
            id: \Card.code.count
        )
        let bucket = Bucket(
            IdentifiedArrayOf<Card>.self,
            local: .inMemory(initialValue: .available([])),
            mutations: Replacement<IdentifiedArrayOf<Card>>()
        ).tested(as: form)
        try await bucket.replace(replacement)
        #expect(try bucket.value.get().ids == [1, 2])
        #expect(try bucket[1].get().code == "a")
        #expect(try bucket[2].get().code == "bb")
    }

    @Test("An identified snapshot determines the item and ID types", arguments: BucketForm.allCases)
    func indexedLookup(form: BucketForm) async throws {
        let first = Card(id: 1, code: "first")
        let last = Card(id: 1, code: "last")
        let seed = IdentifiedArrayOf([first, last], uniquingIDsWith: { _, latest in latest })
        let bucket = Bucket(local: .inMemory(initialValue: .available(seed))).tested(as: form)
        #expect(try bucket.value.get().count == 1)
        #expect(bucket[1].map(\.code) == .available("last"))
        try await bucket.reset()
        #expect(!bucket[1].isAvailable)
    }

    @Test("Items distinguish positions from numeric IDs and observe changes after a read",
          arguments: BucketForm.allCases)
    func identifiedItems(form: BucketForm) async throws {
        let bucket = Bucket(IdentifiedArrayOf<Card>.self, local: .inMemory(initialValue: .available([
            Card(id: 1, code: "latest"), Card(id: 0, code: "second"),
        ]))).tested(as: form)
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

    @Test("Buckets with the same name have independent snapshots", arguments: BucketForm.allCases)
    func namedBuckets(form: BucketForm) {
        let first = Bucket(IdentifiedArrayOf<Card>.self, name: "cards").tested(as: form)
        let second = Bucket(
            IdentifiedArrayOf<Card>.self, name: "cards",
            local: .inMemory(initialValue: .available([Card(id: 1, code: "standard")]))
        ).tested(as: form)
        #expect(second[1].isAvailable)
        #expect(!first[1].isAvailable)
        #expect(throws: AvailabilityError.unavailable) { try first[1].get() }
    }

    @Test("An index reflects ID changes and rollback", arguments: BucketForm.allCases)
    func updatedID(form: BucketForm) async throws {
        enum Failure: Error { case rejected }
        let gate = OperationGate<Void>()
        let bucket = Bucket(
            IdentifiedArrayOf<Card>.self, local: .inMemory(initialValue: .available([Card(id: 1, code: "a")])),
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<IdentifiedArrayOf<Card>, Int, Void>(
                edit: .update(id: \.self) { _, _ in Card(id: 2, code: "b") } remote: { _ in
                    await gate.wait()
                    throw Failure.rejected
                }
            )
        ).tested(as: form)
        #expect(bucket[1].isAvailable)
        let edit = Task { try await bucket.edit(1) }
        await gate.started()
        #expect(!bucket[1].isAvailable)
        #expect(bucket[2].isAvailable)
        await gate.finish(())
        await #expect(throws: Failure.rejected) { try await edit.value }
        #expect(bucket[1].isAvailable)
        #expect(!bucket[2].isAvailable)
    }

    @Test("Repository properties infer bucket types from their sources",
          arguments: BucketForm.allCases)
    func repositorySnapshots(form: BucketForm) async {
        let repository: any BucketRepository = TestRepository()
        let regionalOptions = repository.optionsByRegion["eu"].tested(as: form)
        let options = repository.options.tested(as: form)
        let byCode = repository.cardsByCode.tested(as: form)
        let regionalCards = repository.cardsByRegion["eu"].tested(as: form)
        let cards = repository.cards.tested(as: form)
        let regionalItems = repository.itemsByRegion["eu"].tested(as: form)

        await options.load()
        #expect(options.value == .available(true))
        await regionalOptions.load()
        #expect(regionalOptions.value == .available(["eu"]))
        await cards.load()
        #expect(cards[1].map(\.code) == .available("standard"))
        await regionalCards.load()
        #expect(regionalCards[2].map(\.code) == .available("eu"))
        await byCode.load()
        #expect(byCode["standard"].map(\.id) == .available(1))
        await regionalItems.load()
        #expect(regionalItems["eu"].map(\.code) == .available("eu"))
    }

    @Test("Typed buckets preserve operations in repository requirements and partitions",
          arguments: BucketForm.allCases)
    func mutableRepositorySnapshots(form: BucketForm) async throws {
        let repository: any MutableBucketRepository = MutableTestRepository()
        let indexed: Partitioned<String, Bucket<IdentifiedArrayOf<Card>, CardMutations, LoadingKind.Remote>> =
            repository.cardsByRegion
        let base: Bucket<IdentifiedArrayOf<Card>, CardMutations, LoadingKind.Remote> = repository.cards
        let cards = base.tested(as: form)
        let eu = indexed["eu"].tested(as: form)
        let us = indexed["us"].tested(as: form)
        let option = repository.option.tested(as: form)
        let regionalOption = repository.optionsByRegion["eu"].tested(as: form)

        await cards.load()
        await eu.load()
        await us.load()
        await option.load()
        await regionalOption.load()

        try await cards.clear()
        try await eu.clear()
        try await option.set(true)
        try await regionalOption.set(true)

        #expect(cards.isLoaded)
        #expect(try cards.value.get().isEmpty)
        #expect(try eu.value.get().isEmpty)
        #expect(us[1].map(\.code) == .available("us"))
        #expect(option.value == .available(true))
        #expect(regionalOption.value == .available(true))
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

private struct CardMutations: MutationSet {
    typealias Snapshot = IdentifiedArrayOf<Card>
    let clear: Mutation<Void, Void> = .update { _, _ in .available([]) }
}
private struct OptionMutations: MutationSet {
    typealias Snapshot = Bool
    let set: Mutation<Bool, Void> = .update { _, value in .available(value) }
}

@MainActor
private protocol MutableBucketRepository {
    var cards: Bucket<IdentifiedArrayOf<Card>, CardMutations, LoadingKind.Remote> { get }
    var cardsByRegion: Partitioned<String, Bucket<IdentifiedArrayOf<Card>, CardMutations, LoadingKind.Remote>> { get }
    var option: Bucket<Bool, OptionMutations, LoadingKind.Remote> { get }
    var optionsByRegion: Partitioned<String, Bucket<Bool, OptionMutations, LoadingKind.Remote>> { get }
}

@MainActor
private struct MutableTestRepository: MutableBucketRepository {
    let cards = Bucket(
        IdentifiedArrayOf<Card>.self,
        remote: .snapshot { [Card(id: 1, code: "standard")] },
        mutations: CardMutations()
    )
    let cardsByRegion = Partitioned { (region: String) in
        Bucket(
            IdentifiedArrayOf<Card>.self,
            remote: .snapshot { [Card(id: 1, code: region)] },
            mutations: CardMutations()
        )
    }
    let option = Bucket(
        remote: .snapshot { false },
        mutations: OptionMutations()
    )
    let optionsByRegion = Partitioned { (_: String) in
        Bucket(
            remote: .snapshot { false },
            mutations: OptionMutations()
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
    @Test("A remote snapshot supplies its own index before and after reset", arguments: BucketForm.allCases)
    func remoteIndex(form: BucketForm) async throws {
        let post = Post(id: 1, authorID: 11, title: "First")
        let changed = Post(id: 2, authorID: 11, title: "New")
        let seed = Posts(uniqueElements: [post], id: \.authorID)
        let bucket = Bucket(
            local: .inMemory(initialValue: .available(seed)),
            remote: .snapshot { Posts(uniqueElements: [post, changed]) }
        ).tested(as: form)
        #expect(bucket[11] == .available(post))
        await bucket.load(using: .remote)
        #expect(try bucket.value.get().ids == [1, 2])
        #expect(!bucket[11].isAvailable)
        try await bucket.reset()
        await bucket.load()
        #expect(bucket[1] == .available(post))
        #expect(bucket[2] == .available(changed))
    }

    @Test("Local reads and committed writes keep the index supplied by the store", arguments: BucketForm.allCases)
    func storeIndex(form: BucketForm) async throws {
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
            mutations: Replacement<Posts>()
        ).tested(as: form)
        await bucket.load()
        #expect(bucket[11] == .available(post))
        await bucket.load(using: .local)
        #expect(bucket[2] == .available(changed))
        await bucket.load(using: .remote)
        #expect(bucket[11] == .available(post))
        try await bucket.replace([post])
        #expect(bucket[11] == .available(post))
        #expect(!bucket[1].isAvailable)
    }

    @Test("Indexed pages retain their snapshot type through iteration and relationships",
          arguments: BucketForm.allCases)
    func indexedPages(form: BucketForm) async throws {
        let first: @Sendable () -> Page<Posts, Int> = {
            Page(value: [Post(id: 7, authorID: 3, title: "A"), Post(id: 0, authorID: 3, title: "B")], next: 1)
        }
        let next: @Sendable (Int) -> Page<Posts, Int> = { _ in
            Page(value: [Post(id: 7, authorID: 3, title: "C"), Post(id: 2, authorID: 5, title: "D")], next: nil)
        }
        let source = RemoteSource.initial(first, next: next)
        let bucket = Bucket(remote: source).tested(as: form)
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

private struct PostMutations: RemoteMutationSet {
    typealias Snapshot = Posts
    let create: Mutation<String, Post>
    let delete: Mutation<Post.ID, Void>
}

extension BucketTypeTests {
    @Test("A partition binds named calls to its own snapshot and returns the created post",
          arguments: BucketForm.allCases)
    func boundMutations(form: BucketForm) async throws {
        typealias Feed = any Source<Posts> & Mutating<PostMutations> & RemoteLoading & Resetting
        actor FeedStore {
            var posts = Posts()

            func save(_ post: Post) {
                posts.updateOrAppend(post)
            }
        }
        let feeds = Partitioned<Int, Feed> { authorID in
            let store = FeedStore()
            return Bucket(
                Posts.self,
                local: .inMemory(initialValue: .available([])),
                remote: .snapshot { await store.posts },
                mutations: PostMutations(
                    create: .remote { title in
                        let post = Post(id: 42, authorID: authorID, title: title)
                        await store.save(post)
                        return post
                    },
                    delete: .update { posts, id in .available(posts.filter { $0.id != id }) }
                )
            ).tested(as: form)
        }
        let first = feeds[1]
        let second = feeds[2]
        let create = first.create
        await first.load(using: .local)
        let post = try await create("First")
        #expect(post == Post(id: 42, authorID: 1, title: "First"))
        #expect(try first[post.id].get() == post)
        #expect(!second[post.id].isAvailable)

        try await first.delete(post.id)
        #expect(try first.value.get().isEmpty)
        try await first.reset()
        let result: Post = try await create("Unloaded")
        #expect(result == Post(id: 42, authorID: 1, title: "Unloaded"))
        #expect(try first[result.id].get() == result)
    }

    @Test("An optimistic create returns the server ID independently of the committed collection",
          arguments: BucketForm.allCases)
    func optimisticCreation(form: BucketForm) async throws {
        struct Edits: RemoteMutationSet {
            typealias Snapshot = Posts
            let create: Mutation<String, Post.ID>
        }

        let temporary = Post(id: -1, authorID: 1, title: "Pending")
        let created = Post(id: 42, authorID: 1, title: "From server")
        let stored = Post(id: 42, authorID: 1, title: "From storage")
        let posts = Bucket(
            Posts.self,
            local: .read { .available([]) } write: { write in
                if case .replace(.available(let posts)) = write, posts[id: 42] != nil {
                    return .available([stored])
                }
                return write.cacheValue
            },
            remote: .unexpectedRefresh,
            mutations: Edits(
                create: .update { _, _ in .available([temporary]) } remote: { _ in
                    .updated(.available([created]), returning: created.id)
                }
            )
        ).tested(as: form)
        await posts.load()
        let editor: any Mutating<Edits> = posts
        let id = try await editor.create("Draft")
        #expect(id == created.id)
        #expect(try posts.value.get().elements == [stored])
    }

    @Test("Endpoint fakes supply plain outputs and remain callable from child tasks",
          arguments: BucketForm.allCases)
    func endpointOutputs(form: BucketForm) async throws {
        let editor: any Mutating<PostMutations> = Bucket(
            Posts.self,
            remote: .snapshot { [] },
            mutations: PostMutations(
                create: .remote { Post(id: $0.count, authorID: 1, title: $0) },
                delete: .remote { _ in }
            )
        ).tested(as: form)
        async let first = editor.create("one")
        async let second = editor.create("second")
        let outputs = try await [first.id, second.id]
        #expect(outputs == [3, 6])
        try await editor.delete(3)
    }

    @Test("A normalized local write changes the snapshot without changing the endpoint output",
          arguments: BucketForm.allCases)
    func outputBeforeLocalNormalization(form: BucketForm) async throws {
        let response = Post(id: 17, authorID: 1, title: "From server")
        let stored = Post(id: 17, authorID: 1, title: "From storage")
        let posts = Bucket(
            Posts.self,
            local: .read { .available([]) } write: { _ in .available([stored]) },
            remote: .snapshot { [response] },
            mutations: PostMutations(
                create: .remote { _ in response },
                delete: .noChange
            )
        ).tested(as: form)
        await posts.load()
        let output = try await posts.create("Draft")
        #expect(output == response)
        #expect(try posts[output.id].get() == stored)
    }

    @Test("A failed refresh write preserves the endpoint response and reports a load error",
          arguments: BucketForm.allCases)
    func outputAfterFailedSave(form: BucketForm) async throws {
        enum Failure: Error { case save, endpoint }
        let posts = Bucket(
            Posts.self,
            local: .read { .available([]) } write: { _ in throw Failure.save },
            remote: .snapshot { [Post(id: 17, authorID: 1, title: "Reloaded")] },
            mutations: PostMutations(
                create: .remote { title in
                    if title.isEmpty { throw Failure.endpoint }
                    return Post(id: 17, authorID: 1, title: title)
                },
                delete: .noChange
            )
        ).tested(as: form)
        await posts.load(using: .local)
        await #expect(throws: Failure.endpoint) { try await posts.create("") }
        #expect(posts.error == nil)
        let post = try await posts.create("Saved remotely")
        #expect(post == Post(id: 17, authorID: 1, title: "Saved remotely"))
        #expect(try posts.value.get().isEmpty)
        #expect(posts.error as? Failure == .save)
    }
}

extension BucketTypeTests {
    @Test("Mapped local buckets keep local loading, edits and reset")
    func mappedLocalCapabilities() async throws {
        let bucket = Bucket(Bool.self, local: .inMemory(initialValue: .available(false)), mutations: OptionMutations())
        let mapped = Mapped(bucket) { $0 ? "On" : "Off" }
        let options: any Source<String> & LocalLoading & Mutating<OptionMutations> & Resetting = mapped
        #expect(!((mapped as Any) is any RemoteLoading))
        await options.load(using: .local)
        #expect(options.value == .available("Off"))
        try await options.set(true)
        #expect(bucket.value == .available(true))
        #expect(options.value == .available("On"))
        try await options.reset()
        #expect(bucket.value == .unavailable)
        #expect(options.value == .unavailable)
    }

    @Test("Mapped partitions retain one source per key and forward remote and paging policies")
    func mappedPartitionCapabilities() async throws {
        var created: [Int] = []
        let feeds = Partitioned { (key: Int) in
            created.append(key)
            return Bucket(
                [Int].self,
                remote: .initial { Page(value: [key], next: key + 1) }
                    next: { Page(value: [$0], next: nil) },
                mutations: Replacement<[Int]>()
            )
        }
        let mapped = Mapped(feeds) { ids in
            IdentifiedArrayOf(uniqueElements: ids.map { Card(id: $0, code: String($0)) })
        }
        #expect(created.isEmpty)
        typealias Feed = any Source<IdentifiedArrayOf<Card>> & RemoteLoading & Paginating & Mutating<Replacement<[Int]>>
        let first: Feed = mapped[1]
        #expect(first === mapped[1])
        #expect(created == [1])
        await first.load(using: .local)
        #expect(!first.isLoaded)
        await first.load(using: .remote)
        #expect(first.pagination.hasNextPage)
        try await first.loadNext()
        #expect(first[2].map(\.code) == .available("2"))
        #expect(feeds[1].value == .available([1, 2]))
        #expect(!first.pagination.hasNextPage)
        try await first.replace([3])
        #expect(first[3].isAvailable)
        first.markStale()
        #expect(first[3].isAvailable)
        await first.load()
        #expect(try first.value.get().ids == [1])
        #expect(!mapped[2].isLoaded)
        #expect(created == [1, 2])
    }
}
