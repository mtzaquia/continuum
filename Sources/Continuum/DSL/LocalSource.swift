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
        let write: @Sendable (PaginatedLocalWrite<Snapshot>) async throws -> Availability<Snapshot>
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
    ///   - write: Return the stored snapshot with the requested availability.
    ///     For `.reset`, choose whether to discard stored data and return `.unavailable`.
    public static func read(
        _ operation: @escaping @Sendable () async throws -> Availability<Snapshot>,
        write: @escaping @Sendable (LocalWrite<Snapshot>) async throws -> Availability<Snapshot>
    ) -> Self {
        Self(access: Access(read: operation) { request in
            switch request {
            case .reset: try await write(.reset)
            case .replace(let value): try await write(.replace(value))
            case .initialPage, .nextPage: preconditionFailure("A snapshot store cannot receive pages.")
            }
        })
    }

    /// Uses each bucket’s published snapshot as its local store.
    ///
    /// Reset clears the value without reapplying the seed.
    ///
    /// - Parameters:
    ///   - initialValue: The snapshot to publish at construction.
    ///   - invalidationSignal: Creates a sequence for each bucket's lifetime.
    ///     Each event resets the bucket.
    public static func inMemory(
        initialValue: Availability<Snapshot> = .unavailable,
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)? = nil
    ) -> Self {
        Self(initialValue: initialValue, invalidationSignal: invalidationSignal.map(InvalidationSignal.init))
    }
}

/// A storage request for a whole snapshot.
nonisolated public enum LocalWrite<Snapshot: Sendable>: Sendable {
    /// Store the supplied value or remove it for `.unavailable`.
    case replace(Availability<Snapshot>)
    /// Reset the bucket. The store can retain or clear its data. Return `.unavailable`.
    case reset
}

/// A storage request for a snapshot that also accepts incoming pages.
nonisolated public enum PaginatedLocalWrite<Snapshot: Sendable>: Sendable {
    /// Store a complete replacement or remove it for `.unavailable`.
    case replace(Availability<Snapshot>)
    /// Reset the bucket. The store can retain or clear its data. Return `.unavailable`.
    case reset
    /// The first page of a new load, including a refresh.
    case initialPage(Snapshot)
    /// The incoming page for the current cursor.
    case nextPage(Snapshot)

    var payload: Availability<Snapshot> {
        switch self {
        case .replace(let snapshot): snapshot
        case .reset: .unavailable
        case .initialPage(let page), .nextPage(let page): .available(page)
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
    ///     Pages must return an available snapshot. Replacements preserve availability.
    ///     Return `.unavailable` for `.reset` even if the store keeps its data.
    ///     A thrown error must leave storage unchanged.
    public static func read(
        _ operation: @escaping @Sendable () async throws -> Availability<Snapshot>,
        write: @escaping @Sendable (PaginatedLocalWrite<Snapshot>) async throws -> Availability<Snapshot>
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
