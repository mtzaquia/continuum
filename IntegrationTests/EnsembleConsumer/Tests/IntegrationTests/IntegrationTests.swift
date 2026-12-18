import Continuum
import Ensemble
import Observation
import Testing

@MainActor @Observable
final class External {
    var update: Update<Int> = .init(value: .unavailable)
}

private struct CounterMutations: RemoteMutationSet {
    typealias Snapshot = Int
    let set: Mutation<Int, Void>
}

enum Failure: Error { case test, edit }

@Suite(.timeLimit(.minutes(1)))
struct IntegrationTests {
    @MainActor @Test(arguments: [false, true])
    func directBucketBinding(mapped: Bool) async throws {
        let remote = FirstSnapshot()
        let (failureGate, allowFailure) = AsyncStream<Void>.makeStream()
        let bucket = Bucket(
            Int.self, remote: .snapshot { try await remote.load() },
            mutations: CounterMutations(
                set: .update { _, value in .available(value) } remote: { _ in
                    for await _ in failureGate {}
                    throw Failure.edit
                }
            )
        )
        if mapped {
            try await checkBinding(Mapped(bucket) { $0 }, allowFailure: allowFailure)
        } else {
            try await checkBinding(bucket, allowFailure: allowFailure)
        }
    }

    @MainActor
    private func checkBinding<S: Source<Int> & RemoteLoading & Mutating<CounterMutations> & Resetting>(
        _ bucket: S, allowFailure: AsyncStream<Void>.Continuation
    ) async throws {
        let model = Consumer(bucket) { await bucket.load(using: .remote) }
        let data = model.data
        var received = model.updates.makeAsyncIterator()
        data.connect()
        for _ in 0..<10 { await Task.yield() }
        #expect(data.phase.kind == .empty)
        await bucket.load()
        if case .available(7)? = (await received.next())?.value {} else {
            Issue.record("The initial snapshot must be the first update")
        }
        if case .available(7) = data.latestValue {} else { Issue.record("Expected direct bucket value") }

        await data.reload()
        if case .available(7)? = (await received.next())?.value {} else {
            Issue.record("A failed refresh must deliver the retained value to Ensemble")
        }
        #expect(bucket.error is Failure)
        if case .success = data.phase {} else { Issue.record("The refresh must leave ViewData successful") }
        await bucket.load()
        #expect(bucket.value == .available(7))
        #expect(bucket.error is Failure)

        let edit = Task {
            try await bucket.mutations.set(8)
        }
        if case .available(8)? = (await received.next())?.value {} else {
            Issue.record("Expected Ensemble to receive the optimistic value")
        }
        allowFailure.finish()
        await #expect(throws: Failure.edit) { try await edit.value }
        if case .available(7)? = (await received.next())?.value {} else {
            Issue.record("Expected Ensemble to receive the restored value")
        }
        if case .available(7) = data.latestValue {} else { Issue.record("Expected the restored presentation") }
        if case .success = data.phase {} else { Issue.record("Expected the binding to remain successful") }
        #expect(bucket.error as? Failure == .test)

        let lateModel = Consumer(bucket)
        let lateData = lateModel.data
        var lateUpdates = lateModel.updates.makeAsyncIterator()
        lateData.connect()
        if case .available(7)? = (await lateUpdates.next())?.value {} else {
            Issue.record("A late binding must receive the retained value")
        }
        if case .available(7) = lateData.latestValue {} else { Issue.record("Expected late ViewData to show data") }

        try await bucket.reset()
        guard let update = await received.next(), case .unavailable = update.value, update.error == nil else {
            Issue.record("Expected reset from direct bucket iteration")
            return
        }
        if case .unavailable = data.latestValue {} else { Issue.record("Expected reset to clear data") }
        await data.reload()
        if let update = await received.next(), case .unavailable = update.value, update.error != nil {} else {
            Issue.record("A refresh with no snapshot must still deliver failure")
        }
        if case .failure = data.phase {} else { Issue.record("Expected failure without a snapshot") }
    }

    @MainActor @Test(arguments: [false, true])
    func retainedBucketInComposition(mapped: Bool) async throws {
        let base = Bucket(
            Int.self,
            local: .inMemory(initialValue: .available(7)),
            remote: .snapshot { throw Failure.test }
        )
        let bucket: any Source<Int> = mapped ? Mapped(base) { $0 } : base
        await bucket.load()
        let sibling = External()
        sibling.update = .init(value: .available(1))
        let composition = Composition {
            Input(bucket)
            Input(update: { sibling.update })
        } transform: { $0 + $1 }
        let model = Consumer(composition) { await composition.load(using: .remoteWhenAvailable) }
        let data = model.data
        var received = model.updates.makeAsyncIterator()
        data.connect()
        _ = await received.next()
        await data.reload()
        #expect(bucket.error is Failure)
        let aggregate = composition.error as? CompositionError
        #expect(aggregate?.errors.count == 1)
        #expect(aggregate?.errors.first is Failure)
        sibling.update = .init(value: .available(2))
        while let update = await received.next() {
            guard case .available(let value) = update.value else {
                Issue.record("The composed binding must stay successful after the refresh")
                return
            }
            if value == 9 { break }
        }
        if case .available(9) = data.latestValue {} else { Issue.record("Expected the updated composition") }
    }

    @MainActor @Test(arguments: [false, true])
    func relationshipResetFailureAndRetry(mapped: Bool) async throws {
        let service = RelationshipService()
        let base = Bucket([Int].self, remote: .snapshot { [1] })
        let posts: any Source<[Int]> & Resetting = mapped ? Mapped(base) { $0 } : base
        let child = Composition {
            Input(posts).resolving(\.self) { try await service.name($0) }
        } transform: { $0.related[1] ?? "" }
        let composition = Composition { Input(child) } transform: { $0 }
        let model = Consumer(composition)
        let data = model.data
        var received = model.updates.makeAsyncIterator()
        data.connect()

        await composition.load()
        while let update = await received.next() {
            if case .available("name-1") = update.value { break }
        }
        if case .available("name-1") = data.latestValue {} else { Issue.record("Expected resolved name") }

        try await posts.reset()
        while let update = await received.next() {
            if case .unavailable = update.value, update.error == nil { break }
        }
        if case .unavailable = data.latestValue {} else { Issue.record("Reset relationships must clear retained data") }

        await service.setFailure(true)
        await composition.load()
        while let update = await received.next() {
            if case .unavailable = update.value, update.error != nil { break }
        }
        if case .failure = data.phase {} else { Issue.record("Expected failure phase") }

        await service.setFailure(false)
        await composition.load()
        while let update = await received.next() {
            if case .available("name-1") = update.value { break }
        }
        if case .available("name-1") = data.latestValue {} else { Issue.record("Relationship retry must recover") }
    }

    @MainActor @Test func bindingResetFailureAndRetry() async {
        let a = External()
        let b = External()
        let inner = Composition {
            Input(update: { a.update })
            Input(update: { b.update })
        } transform: { $0 + $1 }
        let middle = Composition {
            Input(inner)
        } transform: { $0 + 0 }
        let composition = Composition {
            Input(middle)
        } transform: { $0 + 0 }
        let model = Consumer(composition) {
            a.update = .init(value: .available(10))
            b.update = .init(value: .available(20))
        }
        let data = model.data
        var received = model.updates.makeAsyncIterator()
        data.connect()
        for _ in 0..<20 { await Task.yield() }
        #expect(data.phase.kind == .empty)
        await composition.load()
        #expect(data.phase.kind == .empty)
        await data.reload()
        // Wait for the observed values to reach the binding.
        while let update = await received.next() {
            if case .available(30) = update.value { break }
        }
        if case .available(30) = data.latestValue {} else { Issue.record("Expected loaded data") }
        a.update = .init(value: .unavailable)
        b.update = .init(value: .unavailable, error: Failure.test)
        while let update = await received.next() {
            if case .unavailable = update.value, update.error == nil { break }
        }
        while let update = await received.next() {
            if case .unavailable = update.value, update.error != nil { break }
        }
        if case .unavailable = data.latestValue {} else { Issue.record("Failure must not retain reset data") }
        if case .failure = data.phase {} else { Issue.record("Expected failure phase") }
        await data.reload()
        while let update = await received.next() {
            if case .available(30) = update.value { break }
        }
        if case .available(30) = data.latestValue {} else { Issue.record("Retry must recover") }
    }
}

@MainActor
private final class Consumer<Source: AsyncSequence, Value: Sendable> where Source.Element == Update<Value> {
    let source: Source
    let refresh: @MainActor () async -> Void
    let updates: AsyncStream<Update<Value>>
    private let observed: AsyncStream<Update<Value>>.Continuation

    @ViewDataSource(
        make: { (model: Self) in model.source },
        refresh: { model, _ in await model.refresh() },
        receive: { model, update, sink in
            switch update.value {
            case .available(let value):
                sink.receive(Result<Value, any Error>.success(value))
            case .unavailable:
                if let error = update.error {
                    sink.receive(Result<Value, any Error>.failure(error))
                } else {
                    sink.reset()
                }
            }
            model.observed.yield(update)
        }
    )
    var data: ViewData<Value>

    init(_ source: Source, refresh: @escaping @MainActor () async -> Void = {}) {
        self.source = source
        self.refresh = refresh
        (updates, observed) = AsyncStream.makeStream()
    }
}

private actor RelationshipService {
    private var fails = false
    func setFailure(_ fails: Bool) { self.fails = fails }
    func name(_ id: Int) throws -> String {
        if fails { throw Failure.test }
        return "name-\(id)"
    }
}


extension IntegrationTests {
    @MainActor @Test(arguments: [false, true])
    func partitionRetryKeepsViewDataLoading(mapped: Bool) async throws {
        let remote = RetryRemote()
        let buckets = Partitioned { (_: String) in
            Bucket(Int.self, remote: .snapshot { try await remote.load() })
        }
        let partition: any Source<Int> & Resetting = mapped ? Mapped(buckets) { $0 }["selected"] : buckets["selected"]
        let composition = Composition { Input(partition) } transform: { $0 }

        await composition.load(using: .remoteWhenAvailable)
        let model = Consumer(composition) { await composition.load(using: .remoteWhenAvailable) }
        let data = model.data
        var received = model.updates.makeAsyncIterator()
        data.connect()
        guard let first = await received.next(), case .unavailable = first.value, first.error != nil else {
            Issue.record("Expected the initial partition failure")
            return
        }
        #expect(data.phase.kind == .failure)

        let reload = Task { await data.reload() }
        await remote.waitForRetry()
        #expect(partition.isLoading)
        #expect(data.phase.kind == .loading)

        await remote.completeRetry()
        await reload.value
        guard case .available(9)? = (await received.next())?.value else {
            Issue.record("Expected success without a reset or repeated failure during the retry")
            return
        }
        #expect(data.phase.kind == .success)
        #expect(composition.error == nil)

        try await partition.reset()
        var update: Update<Int>?
        repeat { update = await received.next() } while isSuccess(update)
        guard let update = update, case .unavailable = update.value, update.error == nil else {
            Issue.record("Expected a reset after clearing the partition")
            return
        }
        #expect(data.phase.kind == .empty)
    }

    private func isSuccess(_ update: Update<Int>?) -> Bool {
        if case .available? = update?.value { return true }
        return false
    }
}

private actor FirstSnapshot {
    private var snapshot: Int? = 7

    func load() throws -> Int {
        guard let snapshot else { throw Failure.test }
        self.snapshot = nil
        return snapshot
    }
}

private actor RetryRemote {
    private var firstLoad = true
    private var retry: CheckedContinuation<Int, Never>?
    private var started: CheckedContinuation<Void, Never>?

    func load() async throws -> Int {
        if firstLoad {
            firstLoad = false
            throw Failure.test
        }
        return await withCheckedContinuation { continuation in
            retry = continuation
            started?.resume()
            started = nil
        }
    }

    func waitForRetry() async {
        if retry != nil { return }
        await withCheckedContinuation { started = $0 }
    }

    func completeRetry() {
        retry?.resume(returning: 9)
        retry = nil
    }
}
