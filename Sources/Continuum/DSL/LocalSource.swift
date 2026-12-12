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

/// The backing store for one atomic snapshot in a ``Bucket``.
///
/// Omit the source for an independent in-memory store per bucket or partition.
/// A custom source supplies reads and writes for the whole snapshot. The
/// published snapshot supplies synchronous observation and local mutation input.
/// Local operations are serialized per bucket across suspension points.
/// Make each write atomic. If it throws, including on cancellation, the
/// stored snapshot must be unchanged. After committing, return the result.
public struct LocalSource<Snapshot: Sendable>: Sendable {
    struct Access: Sendable {
        let read: @Sendable () async throws -> Availability<Snapshot>
        let write: @Sendable (LocalWrite<Snapshot>) async throws -> Availability<Snapshot>
    }

    let access: Access?
    let appendPage: (@Sendable (Snapshot, Snapshot) -> Snapshot)?
    let initialValue: Availability<Snapshot>
    let invalidationSignal: InvalidationSignal?

    fileprivate init(access: Access) {
        self.access = access
        initialValue = .unavailable
        invalidationSignal = nil
        appendPage = nil
    }

    fileprivate init(
        initialValue: Availability<Snapshot>,
        invalidationSignal: InvalidationSignal?,
        appendPage: (@Sendable (Snapshot, Snapshot) -> Snapshot)? = nil
    ) {
        self.initialValue = initialValue
        self.invalidationSignal = invalidationSignal
        self.appendPage = appendPage
        access = nil
    }

    /// Creates a store that returns the snapshot it committed.
    ///
    /// The bucket uses the write result for publication. A store can sort, filter,
    /// or otherwise transform the proposed snapshot. Return the value a subsequent
    /// read would see, ideally from the same transaction. An empty collection and
    /// an optional `nil` payload are both available snapshots. If the store
    /// saves the input unchanged, return the input after the write succeeds.
    ///
    /// - Parameters:
    ///   - operation: Reads the currently stored snapshot.
    ///   - write: Replaces the snapshot and returns the stored value. A clear
    ///     must return `.unavailable`. All other writes must return `.available`.
    public static func read(
        _ operation: @escaping @Sendable () async throws -> Availability<Snapshot>,
        write: @escaping @Sendable (Availability<Snapshot>) async throws -> Availability<Snapshot>
    ) -> Self {
        Self(access: Access(read: operation) { try await write($0.payload) })
    }

    /// Uses each bucket’s published snapshot as its local store.
    ///
    /// Reset clears the value without reapplying the seed.
    ///
    /// - Parameter initialValue: The snapshot to publish at construction.
    public static func inMemory(initialValue: Availability<Snapshot> = .unavailable) -> Self {
        Self(initialValue: initialValue, invalidationSignal: nil)
    }

    /// Creates a memory store that resets the bucket on each event.
    ///
    /// - Parameters:
    ///   - initialValue: The snapshot to publish at construction.
    ///   - invalidationSignal: Creates a sequence for each bucket's lifetime.
    public static func inMemory<Events: AsyncSequence & Sendable>(
        initialValue: Availability<Snapshot> = .unavailable,
        invalidationSignal: @escaping @Sendable () -> Events
    ) -> Self {
        Self(initialValue: initialValue, invalidationSignal: InvalidationSignal(invalidationSignal))
    }
}

/// A write to a paginated local source. Remote payloads contain just one page.
nonisolated public enum LocalWrite<Snapshot: Sendable>: Sendable {
    /// The first page of a new remote load, including a refresh.
    case initialPage(Snapshot)
    /// The incoming page for the current cursor.
    case nextPage(Snapshot)
    /// A complete snapshot from a mutation or rollback.
    case replace(Snapshot)
    /// A reset, mutation or rollback that removes the snapshot.
    case clear

    init(_ snapshot: Availability<Snapshot>) {
        switch snapshot {
        case .available(let value): self = .replace(value)
        case .unavailable: self = .clear
        }
    }

    var payload: Availability<Snapshot> {
        switch self {
        case .initialPage(let value), .nextPage(let value), .replace(let value): .available(value)
        case .clear: .unavailable
        }
    }
}

/// Storage for a bucket with a paginated remote.
///
/// Use `.read { … } write: { … }` for custom storage. In memory, the initial
/// page replaces the snapshot. Later pages append to the selected collection.
public struct PaginatedLocalSource<Snapshot: Sendable>: Sendable {
    let base: LocalSource<Snapshot>

    /// Creates a store that receives each remote page before publication.
    ///
    /// - Parameters:
    ///   - operation: Reads the complete stored snapshot.
    ///   - write: Applies a write and returns the complete committed snapshot.
    ///     A clear must return `.unavailable`. All other writes must return
    ///     `.available`. A thrown error must leave storage unchanged.
    public static func read(
        _ operation: @escaping @Sendable () async throws -> Availability<Snapshot>,
        write: @escaping @Sendable (LocalWrite<Snapshot>) async throws -> Availability<Snapshot>
    ) -> Self {
        let access = LocalSource<Snapshot>.Access(read: operation, write: write)
        return Self(base: LocalSource(access: access))
    }

    /// Appends all elements, including duplicates.
    public static func inMemory<Element>(
        initialValue: Availability<Snapshot> = .unavailable,
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)? = nil
    ) -> Self where Snapshot == [Element] {
        inMemory(initialValue: initialValue, appending: \.self, invalidationSignal: invalidationSignal)
    }

    /// Appends new IDs and updates existing IDs in place.
    public static func inMemory<ID: SendableMetatype, Item>(
        initialValue: Availability<Snapshot> = .unavailable,
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)? = nil
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        inMemory(initialValue: initialValue, appending: \.self, invalidationSignal: invalidationSignal)
    }

    /// Appends all elements of a nested array and preserves its sibling fields.
    public static func inMemory<Element: Sendable>(
        initialValue: Availability<Snapshot> = .unavailable,
        appending collection: WritableKeyPath<Snapshot, [Element]> & Sendable,
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)? = nil
    ) -> Self {
        inMemory(initialValue, appending: collection, invalidationSignal: invalidationSignal) { items, page in
            items.append(contentsOf: page)
        }
    }

    /// Appends new IDs to a nested collection and updates overlapping IDs in
    /// place. Fields outside the collection retain their current values.
    public static func inMemory<ID: SendableMetatype, Item>(
        initialValue: Availability<Snapshot> = .unavailable,
        appending collection: WritableKeyPath<Snapshot, IdentifiedArray<ID, Item>> & Sendable,
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)? = nil
    ) -> Self {
        inMemory(initialValue, appending: collection, invalidationSignal: invalidationSignal) { items, page in
            for item in page { items.updateOrAppend(item) }
        }
    }

    private static func inMemory<Items>(
        _ initialValue: Availability<Snapshot>,
        appending collection: WritableKeyPath<Snapshot, Items> & Sendable,
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)?,
        append: @escaping @Sendable (inout Items, Items) -> Void
    ) -> Self {
        let signal = invalidationSignal.map(InvalidationSignal.init)
        let local = LocalSource(initialValue: initialValue, invalidationSignal: signal) { current, page in
            var result = current
            append(&result[keyPath: collection], page[keyPath: collection])
            return result
        }
        return Self(base: local)
    }
}
