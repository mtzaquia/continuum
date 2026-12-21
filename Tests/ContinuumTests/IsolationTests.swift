import Continuum
import Foundation
import Testing

@Suite("Isolation")
nonisolated struct IsolationTests {
    @MainActor
    @Test("Relationship lookups run off the main actor and the composition transforms on it",
          arguments: BucketForm.allCases)
    func relationshipLookups(form: BucketForm) async {
        let posts = Bucket([Int].self, local: .inMemory(initialValue: .available([2, 1, 2])))
            .tested(as: form)
        let rows = Composition {
            Input(posts).resolving(\.self) { id in
                expectOffMainThread()
                return String(id)
            }
        } transform: { pair in
            MainActor.preconditionIsolated()
            return pair.root.compactMap { pair.related[$0] }
        }

        await rows.load()
        #expect(rows.value == .available(["2", "1", "2"]))
    }

    @MainActor
    @Test("Local snapshot reads and writes run off the main actor", arguments: BucketForm.allCases)
    func localStorage(form: BucketForm) async throws {
        let bucket = Bucket(
            Int.self,
            local: .read {
                expectOffMainThread()
                return .available(1)
            } write: { request in
                expectOffMainThread()
                return request.cacheValue
            },
            mutations: Replacement<Int>()
        ).tested(as: form)
        await bucket.load()
        #expect(bucket.value == .available(1))
        try await bucket.replace(2)
        #expect(bucket.value == .available(2))
    }

    @MainActor
    @Test("Both local page queries run off the main actor", arguments: BucketForm.allCases)
    func localPages(form: BucketForm) async throws {
        let bucket = Bucket(
            [Int].self,
            local: .initial {
                expectOffMainThread()
                return Page(value: [1], next: 2)
            } next: { cursor in
                expectOffMainThread()
                return Page(value: [cursor], next: nil)
            }
        ).tested(as: form)
        await bucket.load()
        try await bucket.loadNext()
        #expect(bucket.value == .available([1, 2]))
    }

    @MainActor
    @Test("Remote endpoints and their snapshot refresh run off the main actor", arguments: BucketForm.allCases)
    func remoteMutation(form: BucketForm) async throws {
        let bucket = Bucket(
            Int.self,
            remote: .snapshot {
                expectOffMainThread()
                return 42
            },
            mutations: RemoteEdits<Int, Int, Int>(edit: .remote { input in
                expectOffMainThread()
                return input
            })
        ).tested(as: form)

        let output = try await bucket.edit(7)
        #expect(output == 7)
        #expect(bucket.value == .available(42))
    }

    @MainActor
    @Test("Optimistic edits stay on the main actor while both confirmation endpoints run off it",
          arguments: BucketForm.allCases)
    func optimisticEndpoints(form: BucketForm) async throws {
        struct Edits: RemoteMutationSet {
            typealias Snapshot = IdentifiedArray<Int, Int>
            let replace: Mutation<Void, Void>
            let update: Mutation<Int, Void>
        }
        let bucket = Bucket(
            Edits.Snapshot.self,
            local: .inMemory(initialValue: .available(indexedInts([1]))),
            remote: .unexpectedRefresh,
            mutations: Edits(
                replace: .update { _, _ in
                    MainActor.preconditionIsolated()
                    return .available(indexedInts([2]))
                } remote: { _ in
                    expectOffMainThread()
                    return .acknowledged
                },
                update: .update(id: \.self) { item, _ in
                    MainActor.preconditionIsolated()
                    return item
                } remote: { _ in
                    expectOffMainThread()
                    return .updated(3)
                }
            )
        ).tested(as: form)
        try await bucket.replace()
        #expect(bucket.value == .available(indexedInts([2])))
        try await bucket.update(2)
        #expect(bucket.value == .available(indexedInts([3])))
    }

    @MainActor
    @Test("Remote page fetches and their local store run off the main actor", arguments: BucketForm.allCases)
    func remotePages(form: BucketForm) async throws {
        let bucket = Bucket(
            [Int].self,
            local: .read {
                expectOffMainThread()
                return .unavailable
            } write: { request in
                expectOffMainThread()
                switch request {
                case .initialPage(let page), .nextPage(let page): return .available(page)
                case .replace(let value): return value
                case .reset: return .unavailable
                }
            },
            remote: .initial {
                expectOffMainThread()
                return Page(value: [1], next: 2)
            } next: { cursor in
                expectOffMainThread()
                return Page(value: [cursor], next: nil)
            }
        ).tested(as: form)
        await bucket.load()
        #expect(bucket.value == .available([1]))
        try await bucket.loadNext()
        #expect(bucket.value == .available([2]))
    }

    @MainActor
    @Test("Detached callers bind mutations synchronously and execute edits on the main actor")
    func detachedMutationLookup() async throws {
        let bucket = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(0)),
            mutations: TestEdits<Int, Int>(edit: .update { value, delta in
                MainActor.preconditionIsolated()
                return .available(value + delta)
            })
        )
        let mapped = Mapped(bucket) { String($0) }
        let editor: any Mutating<TestEdits<Int, Int>> = mapped

        try await Task.detached {
            let direct = bucket.edit
            let throughMapping = mapped.edit
            let throughProtocol = editor.edit
            try await direct(1)
            try await throughMapping(2)
            try await throughProtocol(4)
        }.value

        #expect(bucket.value == .available(7))
        #expect(mapped.value == .available("7"))
    }

    @Test("Value and source APIs remain usable away from the main actor", arguments: BucketForm.allCases)
    func nonisolatedValues(form: BucketForm) async {
        let source = LocalSource<Int>.inMemory(initialValue: .available(42))
        let (isLoading, isLoaded, pagination) = await MainActor.run {
            let bucket = Bucket(
                [Int].self,
                remote: .initial {
                    Page(value: [1], next: 2)
                } next: { cursor in
                    Page(value: [cursor], next: nil)
                }
            ).tested(as: form)
            return (bucket.isLoading, bucket.isLoaded, bucket.pagination)
        }

        #expect([source].count == 1)
        #expect(isLoading == false)
        #expect(isLoaded == false)
        #expect(!pagination.isLoadingNextPage)
        #expect(pagination.hasNextPage == false)
    }
}

// Check the synchronous part of each callback before it can suspend.
private nonisolated func expectOffMainThread(sourceLocation: SourceLocation = #_sourceLocation) {
    #expect(!Thread.isMainThread, sourceLocation: sourceLocation)
}
