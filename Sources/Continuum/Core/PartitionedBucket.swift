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

/// Selects an independently loaded bucket for each partition key.
///
/// Select and configure buckets on the main actor. Each bucket owns its
/// snapshot, errors, and pagination.
@MainActor
public final class PartitionedBucket<
    Partition: Hashable & Sendable,
    Space: ContinuumKeySpace,
    Operation: Sendable,
    Remote: RemoteSourceKind
> {
    /// The key space shared by the selected buckets.
    public let keySpace: Space
    private let makeBucket: @MainActor @Sendable (Partition) -> Bucket<Space, Operation, Remote>
    private var buckets: [Partition: Bucket<Space, Operation, Remote>] = [:]

    /// Creates local partitions that accept closure-based mutations.
    ///
    /// The local factory receives the partition key when each bucket is first accessed.
    public convenience init(
        _ keySpace: Space,
        partitionedBy: Partition.Type,
        local: @escaping @MainActor @Sendable (Partition) -> LocalSource<Space> = { _ in .inMemory() }
    ) where Remote == RemoteKind.None, Operation == MutationAction<Space> {
        self.init(
            keySpace,
            partitionedBy: partitionedBy,
            local: local,
            mutate: { _ in nil }
        )
    }

    /// Creates local partitions that accept typed mutations.
    ///
    /// Each factory receives the partition key when its bucket is first accessed.
    public convenience init(
        _ keySpace: Space,
        partitionedBy _: Partition.Type,
        local: @escaping @MainActor @Sendable (Partition) -> LocalSource<Space> = { _ in .inMemory() },
        mutate: @escaping @MainActor @Sendable (Partition) -> Mutate<Operation, Space>?
    ) where Remote == RemoteKind.None {
        self.init(keySpace) { partition in
            Bucket(keySpace, local: local(partition), mutate: mutate(partition))
        }
    }

    /// Creates remote-backed partitions that accept closure-based mutations.
    ///
    /// Each source factory receives the partition key when that bucket is
    /// first accessed.
    ///
    /// - Parameters:
    ///   - keySpace: The key space shared by the selected buckets.
    ///   - partitionedBy: The identity type used to select a bucket.
    ///   - staleAfter: The freshness interval tracked independently by each
    ///     bucket. Pass `nil` for unlimited reuse, or a nonnegative duration.
    ///   - local: Creates the local source for a partition. Defaults to an
    ///     independent in-memory store.
    ///   - remote: Creates a remote source of the same kind for each partition.
    public convenience init(
        _ keySpace: Space,
        partitionedBy: Partition.Type,
        staleAfter: Duration? = nil,
        local: @escaping @MainActor @Sendable (Partition) -> LocalSource<Space> = { _ in .inMemory() },
        remote: @escaping @MainActor @Sendable (Partition) -> RemoteSource<Space, Remote>
    ) where Remote: RemoteLoadingKind, Operation == MutationAction<Space> {
        self.init(
            keySpace,
            partitionedBy: partitionedBy,
            staleAfter: staleAfter,
            local: local,
            remote: remote,
            mutate: { _ in nil }
        )
    }

    /// Creates remote-backed partitions that accept typed mutations.
    ///
    /// The factories receive the partition key when each bucket is first accessed.
    ///
    /// - Parameters:
    ///   - keySpace: The key space shared by the selected buckets.
    ///   - partitionedBy: The identity type used to select a bucket.
    ///   - staleAfter: The freshness interval for each bucket.
    ///     Pass `nil` for unlimited reuse, or a nonnegative duration.
    ///   - local: Creates the local source for a partition. Defaults to an
    ///     independent in-memory store.
    ///   - remote: Creates a remote source of the same kind for each partition.
    ///   - mutate: Creates the optional typed mutation handler for a partition.
    public convenience init(
        _ keySpace: Space,
        partitionedBy _: Partition.Type,
        staleAfter: Duration? = nil,
        local: @escaping @MainActor @Sendable (Partition) -> LocalSource<Space> = { _ in .inMemory() },
        remote: @escaping @MainActor @Sendable (Partition) -> RemoteSource<Space, Remote>,
        mutate: @escaping @MainActor @Sendable (Partition) -> Mutate<Operation, Space>?
    ) where Remote: RemoteLoadingKind {
        precondition(staleAfter.map { $0 >= .zero } ?? true, "staleAfter must be nonnegative.")
        self.init(keySpace) { partition in
            Bucket(
                keySpace,
                staleAfter: staleAfter,
                local: local(partition),
                remote: remote(partition),
                mutate: mutate(partition)
            )
        }
    }

    private init(
        _ keySpace: Space,
        makeBucket: @escaping @MainActor @Sendable (Partition) -> Bucket<Space, Operation, Remote>
    ) {
        self.keySpace = keySpace
        self.makeBucket = makeBucket
    }

    /// Returns the bucket for this key, creating it on first access.
    ///
    /// Equal keys share the same bucket. The container retains every selected
    /// bucket until it is released.
    public subscript(partition: Partition) -> Bucket<Space, Operation, Remote> {
        if let bucket = buckets[partition] { return bucket }
        let bucket = makeBucket(partition)
        buckets[partition] = bucket
        return bucket
    }
}

/// An unpartitioned bucket whose snapshot is one value.
public typealias ValueBucket<Value: Sendable, Remote: RemoteSourceKind> =
    Bucket<Key<Value>, MutationAction<Key<Value>>, Remote>

/// A bucket whose partitions each own one value.
public typealias PartitionedValueBucket<
    Partition: Hashable & Sendable,
    Value: Sendable,
    Remote: RemoteSourceKind
> = PartitionedBucket<Partition, Key<Value>, MutationAction<Key<Value>>, Remote>

/// An unpartitioned collection bucket whose index type is `Value.ID`.
public typealias IdentifiedBucket<Value: Identifiable & Sendable, Remote: RemoteSourceKind> =
    IndexedBucket<Value.ID, Value, Remote> where Value.ID: Hashable & Sendable

/// A bucket whose partitions each own a collection with index type `Value.ID`.
public typealias PartitionedIdentifiedBucket<
    Partition: Hashable & Sendable,
    Value: Identifiable & Sendable,
    Remote: RemoteSourceKind
> = PartitionedIndexedBucket<Partition, Value.ID, Value, Remote> where Value.ID: Hashable & Sendable

/// An unpartitioned single-value bucket with a typed mutation operation.
public typealias MutableValueBucket<Value: Sendable, Operation: Sendable, Remote: RemoteSourceKind> =
    Bucket<Key<Value>, Operation, Remote>

/// A bucket whose partitions each own one value and accept a typed mutation operation.
public typealias PartitionedMutableValueBucket<
    Partition: Hashable & Sendable,
    Value: Sendable,
    Operation: Sendable,
    Remote: RemoteSourceKind
> = PartitionedBucket<Partition, Key<Value>, Operation, Remote>

/// An unpartitioned collection bucket with a typed mutation operation and `Value.ID` as its index.
public typealias MutableIdentifiedBucket<
    Value: Identifiable & Sendable,
    Operation: Sendable,
    Remote: RemoteSourceKind
> = MutableIndexedBucket<Value.ID, Value, Operation, Remote> where Value.ID: Hashable & Sendable

/// A bucket whose partitions each own an identified collection and accept a typed mutation operation.
public typealias PartitionedMutableIdentifiedBucket<
    Partition: Hashable & Sendable,
    Value: Identifiable & Sendable,
    Operation: Sendable,
    Remote: RemoteSourceKind
> = PartitionedMutableIndexedBucket<Partition, Value.ID, Value, Operation, Remote> where Value.ID: Hashable & Sendable
