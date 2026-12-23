import Continuum
import Observation
import Testing

@MainActor @Observable
final class TestSession {
    var generation = 0
}

@Suite("Invalidation key", .timeLimit(.minutes(1)))
struct InvalidationKeyTests {
    @Test("An observer reading during invalidation cannot see the previous snapshot")
    func reentrantReset() {
        let key = PlainKey()
        let bucket = Bucket(
            Int.self, invalidationKey: { key.value }, local: .inMemory(initialValue: .available(5))
        )
        let mapped = Mapped(bucket) { $0 * 2 }
        let rows = Composition { Input(mapped) } transform: { $0 }
        _ = withObservationTracking { rows.value } onChange: {
            MainActor.assumeIsolated { #expect(rows.value == .unavailable) }
        }
        _ = withObservationTracking { bucket.value } onChange: {
            MainActor.assumeIsolated {
                #expect(bucket.value == .unavailable)
                #expect(mapped.value == .unavailable)
                #expect(rows.value == .unavailable)
            }
        }
        key.value += 1
        #expect(bucket.value == .unavailable)
        #expect(rows.value == .unavailable)
    }

    @Test("An optional root cannot reuse a previous session’s resolved IDs")
    func optionalRoot() async {
        let key = PlainKey()
        let bucket = Bucket(
            [Int].self, invalidationKey: { key.value }, local: .inMemory(initialValue: .available([1]))
        )
        let root = Composition { Input(bucket).optional() } transform: { $0 ?? [1] }
        let rows = Composition {
            Input(root).resolving(\.self) { _ in await key.value }
        } transform: { $0.related[1] }
        await rows.load()
        #expect(rows.value == .available(0))
        key.value += 1
        #expect(rows.value == .unavailable)
        await rows.load()
        #expect(rows.value == .available(1))
    }

    @Test("Equal keys preserve a warm mapping and do not replay a bucket update")
    func equivalentKeys() async throws {
        let session = TestSession()
        let bucket = Bucket(
            Int.self, invalidationKey: { session.generation / 2 }, local: .inMemory(initialValue: .available(5)),
            mutations: Replacement<Int>()
        )
        var calls = 0
        let mapped = Mapped(bucket) { value in calls += 1; return value }
        var updates = mapped.makeAsyncIterator()
        #expect(await updates.next()?.value == .available(5))
        session.generation = 1
        await mapped.load()
        try await bucket.replace(6)
        #expect(await updates.next()?.value == .available(6))
        #expect(calls == 2)
    }

    @Test("A key change during publication prevents an obsolete response from replacing the reset")
    func reentrantPublication() async {
        let key = PlainKey()
        let bucket = Bucket(Int.self, invalidationKey: { key.value }, remote: .snapshot { 7 })
        _ = withObservationTracking { bucket.value } onChange: {
            MainActor.assumeIsolated {
                key.value += 1
                _ = bucket.value
            }
        }
        await bucket.load()
        #expect(bucket.value == .unavailable)
    }

    @Test("Invalidating an optimistic publication prevents its storage write")
    func reentrantEdit() async {
        let key = PlainKey()
        let bucket = Bucket(
            Int.self, invalidationKey: { key.value },
            local: .read { .available(1) } write: { request in
                if case .replace = request { Issue.record("Persisted an obsolete edit") }
                return request.cacheValue
            },
            mutations: Replacement<Int>()
        )
        await bucket.load()
        _ = withObservationTracking { bucket.value } onChange: {
            MainActor.assumeIsolated { key.value += 1 }
        }
        await #expect(throws: CancellationError.self) { try await bucket.replace(2) }
        #expect(bucket.value == .unavailable)
        await bucket.load()
        #expect(bucket.value == .available(1))
    }

    @Test("A key change during a loading notification stops the fetch before dispatch")
    func reentrantLoading() async {
        let key = PlainKey()
        let bucket = Bucket(Int.self, invalidationKey: { key.value }, remote: .unexpectedRefresh)
        _ = withObservationTracking { bucket.isLoading } onChange: {
            MainActor.assumeIsolated {
                key.value += 1
                #expect(!bucket.isLoading)
            }
        }
        await bucket.load()
        #expect(!bucket.isLoading)
        #expect(bucket.value == .unavailable)
    }

    @Test("A queued lookup validates the root key before calling the resolver")
    func queuedLookup() async {
        let key = PlainKey()
        let bucket = Bucket(
            [Int].self, invalidationKey: { key.value }, local: .inMemory(initialValue: .available([1]))
        )
        let rows = Composition {
            Input(bucket).resolving(\.self) { id in
                Issue.record("Resolved an ID from a previous session")
                return id
            }
        } transform: { $0.root }
        key.value += 1
        await rows.load()
        #expect(rows.value == .unavailable)
    }

    @Test("Observation resets idle storage without a bucket read and rearms for later changes")
    func proactiveReset() async {
        let session = TestSession()
        let (writes, reset) = AsyncStream<Void>.makeStream()
        defer { reset.finish() }
        var events = writes.makeAsyncIterator()
        let bucket = Bucket(
            Int.self,
            invalidationKey: { session.generation },
            local: .read { .available(1) } write: { request in
                if case .reset = request { reset.yield() }
                return request.cacheValue
            }
        )
        for _ in 0..<2 {
            await bucket.load()
            session.generation += 1
            _ = await events.next()
            #expect(bucket.value == .unavailable)
        }
    }

    @Test("A non-observable key is validated before accepting a remote result", arguments: BucketForm.allCases)
    func lateResult(form: BucketForm) async {
        let key = PlainKey()
        let remote = OperationGate<Int>()
        let reset = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            invalidationKey: { key.value },
            local: .read { .unavailable } write: { request in
                if case .reset = request { await reset.wait() }
                else { Issue.record("An old result must not reserve a write") }
                return request.cacheValue
            },
            remote: .snapshot { await remote.wait() }
        ).tested(as: form)
        let load = Task { await bucket.load(using: .remote) }
        await remote.started()
        key.value += 1
        await remote.finish(2)
        await load.value
        await reset.started()
        #expect(bucket.value == .unavailable)
        #expect(!bucket.isLoading)
        await reset.finish(())
    }

    @Test("A load observes the new key before consulting storage and resets exactly once",
          arguments: BucketForm.allCases)
    func immediateLoad(form: BucketForm) async throws {
        let session = TestSession()
        let (calls, log) = AsyncStream<String>.makeStream()
        let bucket = Bucket(
            Int.self,
            invalidationKey: { session.generation },
            local: .read {
                log.yield("read")
                return .available(1)
            } write: { request in
                if case .reset = request { log.yield("reset") }
                return request.cacheValue
            }
        ).tested(as: form)
        await bucket.load()
        session.generation += 1
        await bucket.load()
        #expect(bucket.value == .available(1))
        session.generation += 1
        try await bucket.reset()
        await bucket.load()
        log.finish()
        var received: [String] = []
        for await call in calls { received.append(call) }
        #expect(received == ["read", "reset", "read", "reset", "read"])
    }

    @Test("Equal keys preserve the seed and an optional key can become nil", arguments: BucketForm.allCases)
    func optionalKey(form: BucketForm) async {
        let session = TestSession()
        let bucket = Bucket(
            Int.self,
            invalidationKey: { session.generation < 2 ? Optional(1) : nil },
            local: .inMemory(initialValue: .available(5))
        ).tested(as: form)
        session.generation = 1
        await bucket.load()
        #expect(bucket.value == .available(5))
        session.generation = 2
        #expect(bucket.value == .unavailable)
    }

    @Test("Validation of a non-observable key protects an edit and its delayed confirmation",
          arguments: BucketForm.allCases)
    func delayedEdit(form: BucketForm) async throws {
        let key = PlainKey()
        let endpoint = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            invalidationKey: { key.value },
            local: .inMemory(initialValue: .available(1)),
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Void, Int>(
                edit: .update { _, _ in .available(2) } remote: { _ in
                    await endpoint.wait()
                    return .updated(.available(3), returning: 3)
                }
            )
        ).tested(as: form)
        let edit = Task { try await bucket.edit() }
        await endpoint.started()
        #expect(bucket.value == .available(2))
        key.value += 1
        await endpoint.finish(())
        #expect(try await edit.value == 3)
        #expect(bucket.value == .unavailable)
    }

    @Test("A changed key revokes queued edits and prevents an old endpoint from refreshing",
          arguments: BucketForm.allCases)
    func queuedMutation(form: BucketForm) async throws {
        let session = TestSession()
        let endpoint = OperationGate<Void>()
        let (queued, requested) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            Int.self,
            invalidationKey: { session.generation },
            local: .inMemory(initialValue: .available(1)),
            remote: .unexpectedRefresh,
            mutations: RemoteEdits<_, Int, Int>(edit: .remote { value in
                if value == 1 { await endpoint.wait() }
                else { Issue.record("An old queued endpoint ran") }
                return value
            })
        ).tested(as: form)

        let running = Task { try await bucket.edit(1) }
        await endpoint.started()
        let pending = Task {
            requested.finish()
            return try await bucket.edit(2)
        }
        for await _ in queued {}
        session.generation += 1
        #expect(bucket.value == .unavailable)
        await #expect(throws: CancellationError.self) { try await pending.value }
        await endpoint.finish(())
        #expect(try await running.value == 1)
        #expect(bucket.value == .unavailable)
    }

    @Test("Reading error or loading state validates a key without waiting for Observation",
          arguments: BucketForm.allCases)
    func statusReads(form: BucketForm) async {
        enum Failure: Error { case rejected }
        let key = PlainKey()
        let remote = OperationGate<Void>()
        let bucket = Bucket(
            Int.self,
            invalidationKey: { key.value },
            remote: .snapshot {
                if await remote.isFinished { throw Failure.rejected }
                await remote.wait()
                return 1
            }
        ).tested(as: form)
        let load = Task { await bucket.load() }
        await remote.started()
        key.value += 1
        #expect(!bucket.isLoading)
        await load.value
        await remote.finish(())
        await bucket.load()
        #expect(bucket.error is Failure)
        key.value += 1
        #expect(bucket.error == nil)
    }

    @Test("Nested and optional inputs check their key before returning cached output", arguments: BucketForm.allCases)
    func composedRead(form: BucketForm) {
        let session = TestSession()
        let bucket = Bucket(
            Int.self,
            invalidationKey: { session.generation },
            local: .inMemory(initialValue: .available(5))
        ).tested(as: form)
        let child = Composition { Input(bucket, loadForwarding: .skip) } transform: { $0 * 2 }
        let parent = Composition { Input(child).optional() } transform: { $0 ?? -1 }
        #expect(parent.value == .available(10))
        session.generation += 1
        #expect(parent.value == .available(-1))
        #expect(child.value == .unavailable)
    }

    @Test("A resolved input drops the cached pair when its root key changes", arguments: BucketForm.allCases)
    func relationshipRead(form: BucketForm) async {
        let key = PlainKey()
        let bucket = Bucket(
            [Int].self,
            invalidationKey: { key.value },
            local: .inMemory(initialValue: .available([1]))
        ).tested(as: form)
        let rows = Composition {
            Input(bucket).resolving(\.self) { $0 }
        } transform: { $0.root }
        await rows.load()
        #expect(rows.value == .available([1]))
        key.value += 1
        #expect(rows.value == .unavailable)
    }

    @Test("A bucket releases the observed key and its owner")
    func lifetime() {
        weak var owner: TestSession?
        do {
            let session = TestSession()
            owner = session
            let bucket = Bucket(Int.self, invalidationKey: { session.generation })
            session.generation += 1
            withExtendedLifetime(bucket) {}
        }
        #expect(owner == nil)
    }

    private final class PlainKey {
        var value = 0
    }
}
