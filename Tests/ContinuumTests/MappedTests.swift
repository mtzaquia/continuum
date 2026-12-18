import Continuum
import Observation
import Testing

@Suite("Mapped buckets", .timeLimit(.minutes(1)))
struct MappedTests {
    private enum Failure: Error { case refresh, rejected }

    @Test("Reads and iterators share one lazy transform, including available nil")
    func cache() async throws {
        let base = Bucket(Int?.self, local: .inMemory(initialValue: .available(nil)), mutations: Replacement<Int?>())
        var calls = 0
        let mapped = Mapped(base) { value -> String? in
            calls += 1
            return value.map { String($0) }
        }
        #expect(calls == 0)
        #expect(mapped.value == .available(nil))
        #expect(mapped.isLoaded)
        var iterator = mapped.makeAsyncIterator()
        #expect(await iterator.next()?.value == .available(nil))
        #expect(calls == 1)

        try await base.mutations.replace(2)
        #expect(mapped.value == .available("2"))
        #expect(await iterator.next()?.value == .available("2"))
        #expect(mapped.value == .available("2"))
        #expect(calls == 2)

        try await base.reset()
        #expect(mapped.value == .unavailable)
        #expect(await iterator.next()?.value == .unavailable)
        #expect(calls == 2)
    }

    @Test("Observers see changes through both cold and warm caches", arguments: [false, true])
    func observation(warm: Bool) async throws {
        let base = Bucket(Int.self, local: .inMemory(initialValue: .available(1)), mutations: Replacement<Int>())
        let mapped = Mapped(base) { $0 * 2 }
        if warm { _ = mapped.value }
        let (changes, signal) = AsyncStream<Void>.makeStream()
        var iterator = changes.makeAsyncIterator()
        let first = withObservationTracking { mapped.value } onChange: { signal.yield(()) }
        #expect(first == .available(2))
        try await base.mutations.replace(4)
        #expect(mapped.value == .available(8))
        #expect(await iterator.next() != nil)
    }

    @Test("Each partition caches its own result and releases it after reset without another read")
    func partitionCacheLifetime() async throws {
        final class Payload: Sendable { }
        let sources = Partitioned { (key: Int) in
            Bucket(Int.self, local: .inMemory(initialValue: .available(key)))
        }
        var calls: [Int] = []
        let mapped = Mapped(sources) { id in
            calls.append(id)
            return Payload()
        }
        let first = mapped[1]
        #expect(calls.isEmpty)
        weak var retained: Payload?
        retained = try first.value.get()
        #expect(retained != nil)
        #expect(try mapped[1].value.get() === retained)
        let second = try mapped[2].value.get()
        try await sources[1].reset()
        for _ in 0..<20 where retained != nil { await Task.yield() }
        #expect(retained == nil)
        #expect(try mapped[2].value.get() === second)
        #expect(calls == [1, 2])
    }

    @Test("A failed page leaves the cache and cursor intact until the whole merged snapshot is available")
    func pagination() async throws {
        @MainActor final class Pages {
            var attempts = 0
            func next(_ id: Int) throws -> Page<[Int], Int> {
                attempts += 1
                if attempts == 1 { throw Failure.refresh }
                return Page(value: [id], next: nil)
            }
        }
        let pages = Pages()
        let base = Bucket(
            [Int].self,
            remote: .initial { Page(value: [1], next: 2) } next: { try await pages.next($0) }
        )
        var calls = 0
        let count = Mapped(base) { ids in
            calls += 1
            return ids.count
        }
        await count.load()
        #expect(count.value == .available(1))
        await #expect(throws: Failure.refresh) { try await count.loadNext() }
        #expect(count.error == nil)
        #expect(count.pagination.hasNextPage)
        #expect(count.value == .available(1))
        #expect(calls == 1)
        try await count.loadNext()
        #expect(count.value == .available(2))
        #expect(calls == 2)
    }

    @Test("A failed load preserves the cached value and forwards progress and error")
    func failedLoad() async throws {
        let gate = OperationGate<Void>()
        let base = Bucket(Int.self, local: .inMemory(initialValue: .available(1)), remote: .snapshot {
            await gate.wait()
            throw Failure.refresh
        })
        var calls = 0
        let mapped = Mapped(base) { value in
            calls += 1
            return String(value)
        }
        var updates = mapped.makeAsyncIterator()
        #expect(await updates.next()?.value == .available("1"))
        let loading = Task { await base.load(using: .remote) }
        await gate.started()
        #expect(mapped.isLoading)
        #expect(mapped.value == .available("1"))
        await gate.finish(())
        await loading.value
        let update = await updates.next()
        #expect(update?.value == .available("1"))
        #expect(update?.error as? Failure == .refresh)
        #expect(mapped.error as? Failure == .refresh)
        #expect(!mapped.isLoading)
        #expect(calls == 1)
    }

    @Test("Reading during willSet cannot cache the previous snapshot as the next one")
    func reentrantRead() async throws {
        let base = Bucket(Int.self, local: .inMemory(initialValue: .available(0)), mutations: Replacement<Int>())
        let mapped = Mapped(base) { $0 * 10 }
        for value in 1...10 {
            _ = withObservationTracking { mapped.value } onChange: {
                MainActor.assumeIsolated { _ = mapped.value }
            }
            try await base.mutations.replace(value)
            #expect(mapped.value == .available(value * 10))
        }
    }

    @Test("Direct and mapped inputs share a policy-aware load and reset together")
    func composition() async throws {
        @MainActor final class Counter {
            var count = 0
            func next() -> Int {
                count += 1
                return count
            }
        }
        let counter = Counter()
        let base = Bucket(remote: .snapshot(staleAfter: .zero) { await counter.next() })
        let mapped = Mapped(base) { $0 * 10 }
        let sum = Composition {
            Input(mapped)
            Input(base)
        } transform: { $0 + $1 }
        await sum.load(using: .local)
        #expect(counter.count == 0)
        #expect(!sum.isLoaded)
        await sum.load(using: .remoteWhenAvailable)
        #expect(counter.count == 1)
        #expect(sum.value == .available(11))
        var updates = sum.makeAsyncIterator()
        #expect(await updates.next()?.value == .available(11))
        try await mapped.reset()
        await sum.load()
        #expect(await updates.next()?.value == .unavailable)
        #expect(await updates.next()?.value == .available(22))
        #expect(counter.count == 2)
    }

    @Test("Adapters transform arguments and endpoint outputs independently of the stored value")
    func adaptMutation() async throws {
        struct Draft: Sendable { let title: String }
        struct Profile: Sendable, Equatable {
            let name: String
            init(_ name: String) { self.name = name }
        }
        let bucket = Bucket(
            String.self,
            remote: .snapshot { "Stored" },
            mutations: RemoteEdits<String, String, String>(edit: .remote { $0.uppercased() })
        )
        let mapped = Mapped(bucket, transform: Profile.init)
        let save = mapped.mutations.edit.mapInput { (draft: Draft) in draft.title }.mapOutput(Profile.init)
        let profile: Profile = try await save(Draft(title: "Sam"))
        #expect(profile == Profile("SAM"))
        #expect(mapped.value == .available(Profile("Stored")))
        #expect(bucket.value == .available("Stored"))
    }

    @Test("A rejected optimistic mutation rolls back both views and skips output conversion")
    func rollback() async throws {
        let gate = OperationGate<Void>()
        let base = Bucket(
            Int.self, local: .inMemory(initialValue: .available(1)), remote: .unexpectedRefresh,
            mutations: RemoteEdits<Int, Int, Int>(
                edit: .update { _, input in .available(input) } remote: { _ in
                    await gate.wait()
                    throw Failure.rejected
                }
            )
        )
        let mapped = Mapped(base) { $0 * 10 }
        #expect(mapped.value == .available(10))
        let edit = mapped.mutations.edit.mapInput { (value: String) in value.count }.mapOutput { value in
            Issue.record("A failed call has no output")
            return value
        }
        let task = Task { try await edit("AB") }
        await gate.started()
        #expect(mapped.value == .available(20))
        #expect(base.value == .available(2))
        await gate.finish(())
        await #expect(throws: Failure.rejected) { try await task.value }
        #expect(mapped.value == .available(10))
        #expect(base.value == .available(1))
    }

    @Test("A saved adapter accepts Void input and retains the original owner across resets")
    func savedAdapter() async throws {
        let base = Bucket(Int.self, remote: .snapshot { 1 }, mutations: RemoteEdits<Int, Int, Void>(
            edit: .remote { input in #expect(input == 42) }
        ))
        let submit = base.mutations.edit.mapInput { (_: Void) in 42 }.mapOutput { "Done" }
        try await base.reset()
        #expect(try await submit() == "Done")
        #expect(base.value == .available(1))
    }
}
