//
//  Copyright (c) 2026 @mtzaquia
//
//  Permission is hereby granted, free of charge, to any person obtaining a copy
//  of this software and associated documentation files (the "Software"), to deal
//  in the Software without restriction, including without limitation the rights
//  to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
//  copies of the Software, and to permit persons to whom the Software is
//  furnished to do so, subject to the following conditions:
//
//  The above copyright notice and this permission notice shall be included in all
//  copies or substantial portions of the Software.
//
//  THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
//  IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
//  FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
//  AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
//  LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
//  OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
//  SOFTWARE.
//

/// A source seen through a transform, with the loading capabilities of the source it maps.
///
/// Use it to expose a bucket under another snapshot type, for example a
/// transport model as a domain model, without a second cache. The mapped
/// source holds no snapshot of its own. Loads, pages, stale marks and resets
/// reach the upstream source, and each new upstream value runs the transform once.
///
/// ```swift
/// let profile: any Source<Profile> & RemoteLoading = MappedSource(api.profile) { Profile($0) }
/// ```
///
/// Updates follow the upstream asynchronously. A load, page, reset or mutation
/// made through the mapped source publishes its result before it returns.
@MainActor
public final class MappedSource<Upstream: Source, Snapshot: Sendable, Operations: Sendable>: Source {
    /// An independent subscription to mapped outcomes.
    public typealias AsyncIterator = AsyncStream<Update<Snapshot>>.Iterator

    private let upstream: Upstream
    private let mapped: Composition<Snapshot>
    private let definitions: Operations?

    private init(
        _ upstream: Upstream,
        definitions: Operations?,
        transform: @escaping @MainActor (Upstream.Snapshot) throws -> Snapshot
    ) {
        self.upstream = upstream
        self.definitions = definitions
        mapped = Composition {
            Input(upstream)
        } mapFailures: { errors in
            errors.count == 1 ? errors[0] : CompositionError(errors)
        } transform: {
            try transform($0)
        }
    }

    /// The transformed upstream snapshot, unavailable when the upstream is or the transform throws.
    public var value: Availability<Snapshot> { mapped.value }

    /// The upstream error unchanged, a thrown transform error, or a ``CompositionError`` holding both.
    public var error: (any Error)? { mapped.error }

    /// Whether the upstream source is running a full load.
    public var isLoading: Bool { upstream.isLoading }

    /// Loads the upstream source automatically and publishes the transformed result.
    public func load() async {
        await mapped.load()
    }

    /// Creates an independent subscription with unbounded buffering.
    nonisolated public func makeAsyncIterator() -> AsyncIterator {
        mapped.makeAsyncIterator()
    }

    private func settle<Value>(_ operation: () async throws -> Value) async rethrows -> Value {
        defer { mapped.settle() }
        return try await operation()
    }
}

public extension MappedSource where Operations == Never {
    /// Maps a source without mutations.
    ///
    /// - Parameters:
    ///   - upstream: The source that owns the snapshot and every load.
    ///   - transform: Runs when the upstream publishes a value. Throwing makes
    ///     the mapped value unavailable and reports the error. Keep it free of side effects.
    convenience init(
        _ upstream: Upstream,
        transform: @escaping @MainActor (Upstream.Snapshot) throws -> Snapshot
    ) {
        self.init(upstream, definitions: nil, transform: transform)
    }
}

public extension MappedSource
where Operations: RemoteMutationSet, Operations.Snapshot == Snapshot, Upstream: RemoteLoading {
    /// Maps a source and gives it a mutation set for the mapped snapshot.
    ///
    /// The mapped source cannot write the upstream snapshot, so it skips every
    /// local edit, as an unloaded bucket does, and still calls the endpoint.
    /// A `.remote` declaration refreshes the upstream after its endpoint. Use
    /// `.forward` to call an upstream mutation, which already edits or reloads
    /// its own bucket. Calls start immediately. Upstream mutations keep their bucket's order.
    ///
    /// - Parameters:
    ///   - upstream: The source that owns the snapshot and every load.
    ///   - mutations: The operations callers reach through ``mutations``.
    ///   - transform: Runs when the upstream publishes a value. Throwing makes
    ///     the mapped value unavailable and reports the error. Keep it free of side effects.
    convenience init(
        _ upstream: Upstream,
        mutations: Operations,
        transform: @escaping @MainActor (Upstream.Snapshot) throws -> Snapshot
    ) {
        self.init(upstream, definitions: mutations, transform: transform)
    }
}

extension MappedSource: CompositionSource {
    var inputRevision: InputRevision { mapped.inputRevision }

    func load(in context: SourceLoadContext) async {
        await mapped.load(in: context)
    }
}

extension MappedSource: LocalLoading where Upstream: LocalLoading {
    /// Loads the upstream source with a local policy and publishes the transformed result.
    public func load(using policy: LocalLoadPolicy) async {
        await settle { await upstream.load(using: policy) }
    }
}

extension MappedSource: RemoteLoading where Upstream: RemoteLoading {
    /// Loads the upstream source with an explicit policy and publishes the transformed result.
    public func load(using policy: LoadPolicy) async {
        await settle { await upstream.load(using: policy) }
    }

    /// Marks the upstream source stale without loading it.
    public func markStale() {
        upstream.markStale()
    }
}

extension MappedSource: Paginating where Upstream: Paginating {
    /// The upstream cursor availability and next-page progress.
    public var pagination: PaginationState { upstream.pagination }

    /// Loads the upstream source's next page and publishes the transformed result.
    ///
    /// - Throws: The upstream's page failure or cancellation.
    public func loadNext() async throws {
        try await settle { try await upstream.loadNext() }
    }
}

extension MappedSource: Resetting where Upstream: Resetting {
    /// Resets the upstream source and publishes the cleared result.
    ///
    /// - Throws: The upstream's reset failure or cancellation.
    public func reset() async throws {
        try await settle { try await upstream.reset() }
    }
}

extension MappedSource: Mutating, MutationOwner
where Operations: RemoteMutationSet, Operations.Snapshot == Snapshot, Upstream: RemoteLoading {
    /// The named mutations, which run against the upstream source.
    public var mutations: BoundMutations<Operations> {
        // Only the read-only initializer (Operations == Never) omits the definitions.
        guard let definitions else { preconditionFailure("Missing mutation set") }
        return BoundMutations(definitions: definitions, owner: self)
    }

    func submit<Input, Output>(
        _ definition: MutationDefinition<Operations, Input, Output>, input: Input, kind: BucketMutationKind
    ) async throws -> Output {
        let execution = MutationExecution<Snapshot>(
            read: { .unavailable },
            beforeEdit: {},
            ownsState: { true },
            publish: { _ in },
            step: { _ in },
            remoteStarted: {},
            reload: { [upstream] in await upstream.load(using: .remote) }
        )
        return try await settle {
            let output = try await definition.execute(execution, input)
            try Task.checkCancellation()
            return output
        }
    }
}
