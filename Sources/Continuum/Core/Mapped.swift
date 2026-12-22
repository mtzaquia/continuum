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

/// Presents a bucket's available snapshots as values of another type.
///
/// Keep the result to share its cache. The original bucket owns storage,
/// loading, pagination and mutations. Map it before restricting its capabilities.
///
/// - Parameter transform: A pure, nonthrowing conversion on the main actor.
///   Use a ``Composition`` for additional observable inputs or a throwing transform.
///
/// ```swift
/// let profile = Mapped(repository.profile, transform: Profile.init)
/// await profile.load()
/// ```
@MainActor
public func Mapped<Original, Operations, Loading, Value>(
    _ bucket: Bucket<Original, Operations, Loading>,
    transform: @escaping @MainActor (Original) -> Value
) -> MappedBucket<Original, Operations, Loading, Value> {
    MappedBucket(bucket, transform: transform)
}

/// Maps an existing partition lazily, retaining one mapped bucket and cache per accessed key.
///
/// The original partition supplies the bucket for each key. Accessing a key starts no load.
///
/// ```swift
/// let profiles = Mapped(repository.profiles, transform: Profile.init)
/// await profiles[userID].load()
/// ```
@MainActor
public func Mapped<Key, Original, Operations, Loading, Value>(
    _ buckets: Partitioned<Key, Bucket<Original, Operations, Loading>>,
    transform: @escaping @MainActor (Original) -> Value
) -> Partitioned<Key, MappedBucket<Original, Operations, Loading, Value>> {
    Partitioned { key in Mapped(buckets[key], transform: transform) }
}

/// A cached view of a bucket that forwards its loading and editing capabilities.
///
/// Create it with `Mapped(bucket, transform:)`. Reading the value and iterating
/// updates share the same transformation. The original bucket supplies the
/// error and loading state, including work started outside this view.
@MainActor
public final class MappedBucket<Original: Sendable, Operations: Sendable, Loading: BucketLoadingKind, Value: Sendable>:
    Source, CompositionSource {
    private let bucket: Bucket<Original, Operations, Loading>
    private let transform: @MainActor (Original) -> Value
    private let subscribers = UpdateSubscribers<Value>()
    private let observation = ObservationSubscription()
    private var cached: (version: UInt, value: Availability<Value>)?

    fileprivate init(_ bucket: Bucket<Original, Operations, Loading>, transform: @escaping @MainActor (Original) -> Value) {
        self.bucket = bucket
        self.transform = transform
    }

    /// The transformed snapshot, computed on first read after the bucket publishes a value.
    /// The original bucket checks its invalidation key before a cached result
    /// can be reused. An unavailable bucket skips the transform.
    public var value: Availability<Value> {
        // A read can clear the bucket, so validate before comparing versions.
        let snapshot = bucket.value
        if let cached, cached.version == bucket.snapshotVersion { return cached.value }
        observation.track {
            bucket.trackPublication(includingError: false)
        } onChange: { [weak self] in
            self?.cached = nil
        }
        let version = bucket.snapshotVersion
        let result = snapshot.map(transform)
        cached = (version, result)
        return result
    }

    /// The bucket's current load error, including failures alongside a retained value.
    public var error: (any Error)? { bucket.error }

    /// Whether the bucket is loading a full snapshot.
    public var isLoading: Bool { bucket.isLoading }

    /// Requests an automatic load on the original bucket.
    public func load() async { await bucket.load() }

    /// Observes mapped values and load errors without starting a load.
    public nonisolated func makeAsyncIterator() -> AsyncStream<Update<Value>>.Iterator {
        subscribers.makeIterator(for: self) { $0.bucket.trackPublication(includingError: true) }
    }

    var inputRevision: InputRevision { bucket.inputRevision }
    var invalidationKeys: [InvalidationKey] { bucket.invalidationKeys }

    func load(in context: SourceLoadContext) async {
        // Use the original identity so sibling inputs share a single load.
        await context.load(SourceLoad(bucket) { [bucket] in await bucket.load(in: $0) })
    }
}

extension MappedBucket: LocalLoading where Loading: LocalLoadingKind {
    /// Requests an automatic or local load on the bucket.
    public func load(using policy: LocalLoadPolicy) async { await bucket.load(using: policy) }
}

extension MappedBucket: RemoteLoading where Loading: RemoteLoadingKind {
    /// Forwards the selected load policy to the bucket.
    public func load(using policy: LoadPolicy) async { await bucket.load(using: policy) }

    /// Marks the original bucket stale without clearing the mapped value.
    public func markStale() { bucket.markStale() }
}

extension MappedBucket: Paginating where Loading: PaginatedLoadingKind {
    /// The bucket's cursor availability and page progress.
    public var pagination: PaginationState { bucket.pagination }

    /// Loads the next page, propagating page failures to the caller.
    /// The transform receives the complete merged snapshot.
    public func loadNext() async throws { try await bucket.loadNext() }
}

extension MappedBucket: Mutating where Operations: MutationSet, Operations.Snapshot == Original {
    /// Binds the original operation from any isolation context, preserving its input and output types.
    /// Use ``BoundMutation/mapInput(_:)`` and ``BoundMutation/mapOutput(_:)`` to adapt individual calls.
    public nonisolated subscript<Input, Output>(
        dynamicMember key: KeyPath<Operations, Operations.Mutation<Input, Output>>
    ) -> BoundMutation<Input, Output> {
        bucket[dynamicMember: key]
    }
}

extension MappedBucket: Resetting {
    /// Resets the original bucket for all observers and propagates reset failures.
    public func reset() async throws { try await bucket.reset() }
}
