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

// Indexed mutation signatures expose this type even when a client infers the bucket type.
@_exported import struct IdentifiedCollections.IdentifiedArray

/// Owns an ordered array indexed by a stable ID.
///
/// Repeated IDs keep the first position and the latest item.
/// Local and remote sources exchange ordinary arrays. Whole-collection mutations
/// edit an `IdentifiedArray` using the same key path as ``items``.
///
/// ```swift
/// let posts = IndexedBucket(id: \Post.id, remote: RemoteSource { try await client.posts() })
/// ```
@MainActor
public final class IndexedBucket<
    ID: Hashable & Sendable,
    Item: Sendable,
    Operation: Sendable,
    Remote: RemoteSourceKind
>: _CoreBucket<[Item], Operation, Remote> {
    // Reads and mutations share one lazy index for the current publication.
    @MainActor
    private final class ItemCache {
        let id: KeyPath<Item, ID> & Sendable
        var cached: IdentifiedArray<ID, Item>?

        init(id: KeyPath<Item, ID> & Sendable) { self.id = id }

        func items(_ values: [Item]) -> IdentifiedArray<ID, Item> {
            if let cached { return cached }
            let items = IdentifiedArray(uniqueElements: values, id: id)
            cached = items
            return items
        }
    }

    private let itemCache: ItemCache

    /// Creates an indexed bucket backed by local data.
    ///
    /// Duplicate IDs retain their first position and take the latest item.
    /// The optional name labels errors and diagnostics.
    /// Omitting `mutate:` sets the operation type to `Never`.
    public convenience init(
        id: KeyPath<Item, ID> & Sendable,
        name: String? = nil,
        local: LocalSource<[Item]> = .inMemory()
    ) where Remote == RemoteKind.None, Operation == Never {
        self.init(id: id, name: name, local: local, mutate: { (never: Never) in never })
    }

    /// Creates the bucket with a typed mutation handler.
    ///
    /// The handler returns one ``MutationPlan`` per operation, in queue order.
    public convenience init(
        id: KeyPath<Item, ID> & Sendable,
        name: String? = nil,
        local: LocalSource<[Item]> = .inMemory(),
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<IdentifiedArray<ID, Item>>
    ) where Remote == RemoteKind.None {
        self.init(id: id, name: name, staleAfter: nil, local: local, fetch: nil, mutate: mutate)
    }

    /// Creates an indexed bucket with a remote source.
    ///
    /// Duplicate IDs retain their first position and take the latest item.
    /// Set `staleAfter` to a nonnegative duration for automatic validation.
    /// The optional name labels errors and diagnostics.
    /// Omitting `mutate:` sets the operation type to `Never`.
    public convenience init(
        id: KeyPath<Item, ID> & Sendable,
        name: String? = nil,
        staleAfter: Duration? = nil,
        local: LocalSource<[Item]> = .inMemory(),
        remote: RemoteSource<[Item], Remote>
    ) where Remote: RemoteLoadingKind, Operation == Never {
        self.init(id: id, name: name, staleAfter: staleAfter, local: local, remote: remote, mutate: { (never: Never) in never })
    }

    /// Creates the bucket with a typed mutation handler.
    ///
    /// The handler returns one ``MutationPlan`` per operation, in queue order.
    public convenience init(
        id: KeyPath<Item, ID> & Sendable,
        name: String? = nil,
        staleAfter: Duration? = nil,
        local: LocalSource<[Item]> = .inMemory(),
        remote: RemoteSource<[Item], Remote>,
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<IdentifiedArray<ID, Item>>
    ) where Remote: RemoteLoadingKind {
        self.init(
            id: id, name: name, staleAfter: staleAfter, local: local,
            fetch: remote.operation, mutate: mutate
        )
    }

    private init(
        id: KeyPath<Item, ID> & Sendable,
        name: String?,
        staleAfter: Duration?,
        local: LocalSource<[Item]>,
        fetch: RemotePageLinks<[Item]>.Fetch?,
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<IdentifiedArray<ID, Item>>
    ) {
        itemCache = ItemCache(id: id)
        super.init(
            editing: itemCache.items,
            storing: { items in
                // A whole-snapshot replacement can use another key path with the same ID type.
                items.id == id ? items.elements : orderedUniqueValues(items.elements, indexedBy: id)
            },
            normalize: { orderedUniqueValues($0, indexedBy: id) }, count: { $0.count },
            name: name, local: local, remote: fetch, mutate: mutate, staleAfter: staleAfter
        )
    }

    override func snapshotDidChange() {
        itemCache.cached = nil
    }
}

public extension IndexedBucket {
    /// The published items in order, or an empty collection before a snapshot is available.
    ///
    /// Use `items[position]` for positional access and `items[id: key]` for ID lookup.
    /// The first access builds the index. Subsequent reads share it until publication.
    /// Changing a local copy leaves the bucket untouched. Use `mutate(_:)` to publish edits.
    var items: IdentifiedArray<ID, Item> {
        // Read availability even on a cache hit so Observation tracks this snapshot.
        guard case .available(let values) = availability else { return IdentifiedArray(id: itemCache.id) }
        return itemCache.items(values)
    }

    /// Returns a published item without starting a load.
    func value(for id: ID) -> Availability<Item> {
        guard let item = items[id: id] else { return .unavailable }
        return .available(item)
    }

    /// The item with the requested ID, if present.
    subscript(id: ID) -> Availability<Item> { value(for: id) }

    /// The IDs in storage order.
    var keys: [ID] { Array(items.ids) }

    /// The published items in storage order.
    var values: [Item] {
        guard case .available(let items) = availability else { return [] }
        return items
    }

    /// The published ID and item pairs in storage order.
    var elements: [(key: ID, value: Item)] {
        let items = items
        return Array(zip(items.ids, items))
    }

    /// The number of entries in the current snapshot.
    var count: Int {
        values.count
    }

    /// Whether the bucket currently exposes no entries.
    ///
    /// Use ``isLoaded`` to distinguish a successful empty snapshot from a
    /// bucket that has not established a snapshot.
    var isEmpty: Bool {
        values.isEmpty
    }
}

/// A collection bucket whose index type is `Value.ID`.
public typealias IdentifiedBucket<Value: Identifiable & Sendable, Remote: RemoteSourceKind> =
    IndexedBucket<Value.ID, Value, Never, Remote> where Value.ID: Hashable & Sendable

/// A collection bucket with a typed mutation operation and `Value.ID` as its index.
public typealias MutableIdentifiedBucket<
    Value: Identifiable & Sendable,
    Operation: Sendable,
    Remote: RemoteSourceKind
> = IndexedBucket<Value.ID, Value, Operation, Remote> where Value.ID: Hashable & Sendable
