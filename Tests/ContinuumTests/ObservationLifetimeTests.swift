import Continuum
import Observation
import Testing

@Suite("Observation lifetime", .timeLimit(.minutes(1)))
struct ObservationLifetimeTests {
    @Test("Accessed partitions live until their owning bucket is released")
    func partitionRetention() {
        var bucket: Partitioned<Int, Bucket<Int, Never, LoadingKind.Local>>? = Partitioned { _ in
            Bucket(Int.self)
        }
        weak var selected = bucket?[42]
        #expect(selected != nil)
        #expect(selected === bucket?[42])
        bucket = nil
        #expect(selected == nil)
    }

    @Test("A bound mutation retains its bucket until the caller releases it")
    func boundMutationLifetime() async throws {
        var bucket: Bucket<Int, Replacement<Int>, LoadingKind.Local>? = Bucket(
            Int.self, local: .inMemory(initialValue: .available(1)), mutations: Replacement()
        )
        weak var owner: Bucket<Int, Replacement<Int>, LoadingKind.Local>?
        owner = bucket
        var replace = bucket?.mutations.replace
        bucket = nil
        try await replace?(2)
        #expect(owner?.value == .available(2))
        replace = nil
        #expect(owner == nil)
    }

    @Test("Concurrent requests create one bucket per key on first access")
    func concurrentPartitionLookup() async {
        var creations: [Int] = []
        let partitions = Partitioned { (key: Int) in
            creations.append(key)
            return Bucket(Int.self)
        }
        #expect(creations.isEmpty)
        await withTaskGroup(of: Bucket<Int, Never, LoadingKind.Local>.self) { group in
            for _ in 0..<32 {
                group.addTask { await partitions[1] }
            }
            for await bucket in group {
                #expect(bucket === partitions[1])
            }
        }
        #expect(creations == [1])
        #expect(partitions[1] !== partitions[2])
        #expect(creations == [1, 2])
    }

    @Test("Cancelling iteration releases the observed source")
    func cancellationReleasesSource() async {
        let (released, release) = AsyncStream<Void>.makeStream()
        let (started, start) = AsyncStream<Void>.makeStream()
        let consumer = Task {
            let composition = Composition {
                Input(update: { [source = LifetimeSource(release: release)] in Update(value: source.value) })
            } transform: { $0 }
            for await _ in composition { start.yield(()) }
        }
        var starts = started.makeAsyncIterator()
        _ = await starts.next()
        consumer.cancel()
        await consumer.value
        var releases = released.makeAsyncIterator()
        #expect(await releases.next() != nil)
    }

    @Test("Dropping an iterator releases its buffer while the source stays live", arguments: [false, true])
    func releasesBuffer(composed: Bool) async throws {
        final class Payload: Sendable {}
        let bucket = Bucket(
            Payload.self,
            local: .inMemory(initialValue: .available(Payload())),
            mutations: ValueEdits()
        )
        let composition = Composition { Input(bucket) } transform: { $0 }
        var iterator = Optional(composed ? composition.makeAsyncIterator() : bucket.makeAsyncIterator())
        #expect(await iterator?.next() != nil)

        weak var buffered: Payload?
        do {
            let value = Payload()
            buffered = value
            try await bucket.mutations.write(.available(value))
            await composition.load()
        }
        try await bucket.mutations.write(.available(Payload()))
        await composition.load()
        #expect(buffered != nil)
        iterator = nil
        for _ in 0..<20 { await Task.yield() }
        #expect(buffered == nil)
        #expect(composition.value.isAvailable)
    }

    @Test("A slow consumer retains each result already emitted by observation")
    func slowConsumerBuffersResults() async throws {
        let bucket = Bucket(Int.self, local: LocalSource.testStore { 1 }, mutations: ValueEdits())
        await bucket.load()
        let (evaluated, acknowledgement) = AsyncStream<Int>.makeStream()
        let composition = Composition { Input(bucket) } transform: { value in
            acknowledgement.yield(value)
            return value
        }
        var updates = composition.makeAsyncIterator()
        if case .available(1)? = (await updates.next())?.value {} else {
            Issue.record("Expected the initial snapshot")
        }
        var acknowledgements = evaluated.makeAsyncIterator()
        #expect(await acknowledgements.next() == 1)
        try await bucket.mutations.write(.available(2))
        #expect(await acknowledgements.next() == 2)
        try await bucket.mutations.write(.available(3))
        #expect(await acknowledgements.next() == 3)

        for expected in [2, 3] {
            guard case .available(let value)? = (await updates.next())?.value else {
                Issue.record("Expected a buffered snapshot")
                return
            }
            #expect(value == expected)
        }
    }
}

@MainActor
@Observable
private final class LifetimeSource {
    let release: AsyncStream<Void>.Continuation
    let value: Availability<Int> = .available(1)
    let error: (any Error)? = nil

    init(release: AsyncStream<Void>.Continuation) { self.release = release }

    deinit {
        release.yield(())
        release.finish()
    }
}
