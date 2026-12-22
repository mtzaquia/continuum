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

/// Reads and stores a whole snapshot for a ``Bucket``.
///
/// Use ``PaginatedLocalSource`` to store incoming remote pages. Use
/// ``LocalPageSource`` to read a local collection one page at a time.
///
/// Omit the source for an independent in-memory store per bucket or partition.
/// A custom source supplies reads and writes for the whole snapshot. The
/// published snapshot supplies synchronous observation and local mutation input.
/// Custom reads and writes run off the main actor. Each bucket serializes
/// them across suspension points.
/// Make each write atomic. If it throws, including on cancellation, the
/// stored snapshot must be unchanged. After committing, return the result.
public struct LocalSource<Snapshot: Sendable>: Sendable {
    struct Access: Sendable {
        let read: @Sendable @concurrent () async throws -> Availability<Snapshot>
        let write: @Sendable @concurrent (PaginatedLocalWrite<Snapshot>) async throws -> Availability<Snapshot>
    }

    let access: Access?
    let appendPage: (@Sendable (Snapshot, Snapshot) -> Snapshot)?
    let initialValue: Availability<Snapshot>
    let invalidationSignal: InvalidationSignal?

    fileprivate init(access: Access, invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)?) {
        self.access = access
        initialValue = .unavailable
        self.invalidationSignal = invalidationSignal.map(InvalidationSignal.init)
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
    /// Both callbacks run off the main actor, one at a time per bucket.
    /// The bucket uses the write result for publication. A store can sort, filter,
    /// or otherwise transform the proposed snapshot. Return the value a subsequent
    /// read would see, ideally from the same transaction. An empty collection and
    /// an optional `nil` payload are both available snapshots. If the store
    /// saves the input unchanged, return the input after the write succeeds.
    ///
    /// - Parameters:
    ///   - invalidationSignal: Creates a sequence for each bucket's lifetime.
    ///     When the bucket handles an event on the main actor, it cancels
    ///     loads and clears memory before sending `.reset` to the store.
    ///     A failed reset leaves memory empty. The next load can read retained data.
    ///   - operation: Reads the currently stored snapshot.
    ///   - write: Return the stored snapshot with the requested availability.
    ///     For `.reset`, choose whether to discard stored data and return `.unavailable`.
    public static func read(
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)? = nil,
        _ operation: @escaping @Sendable @concurrent () async throws -> Availability<Snapshot>,
        write: @escaping @Sendable @concurrent (LocalWrite<Snapshot>) async throws -> Availability<Snapshot>
    ) -> Self {
        let access = Access(read: operation) { request in
            switch request {
            case .reset: try await write(.reset)
            case .replace(let value): try await write(.replace(value))
            case .initialPage, .nextPage: preconditionFailure("A snapshot store cannot receive pages.")
            }
        }
        return Self(access: access, invalidationSignal: invalidationSignal)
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

/// Stores pages supplied by a paginated remote.
///
/// The remote provides the cursor. Writes receive the page payload and
/// return the complete snapshot. For a database that supplies its own
/// pages and cursor, use ``LocalPageSource``.
///
/// Use `.read { … } write: { … }` for custom storage. In memory, the initial
/// page replaces the snapshot. Later pages append to the selected collection.
public struct PaginatedLocalSource<Snapshot: Sendable>: Sendable {
    let base: LocalSource<Snapshot>

    /// Creates a store that receives each remote page before publication.
    ///
    /// Both callbacks run off the main actor, one at a time per bucket.
    ///
    /// - Parameters:
    ///   - invalidationSignal: Creates a sequence for each bucket's lifetime.
    ///     When the bucket handles an event on the main actor, it cancels loads
    ///     and clears the snapshot and cursor before sending `.reset` to the store.
    ///     A failed reset leaves memory empty. The next load can read retained data.
    ///   - operation: Reads the complete stored snapshot.
    ///   - write: Applies a write and returns the complete committed snapshot.
    ///     Pages must return an available snapshot. Replacements preserve availability.
    ///     Return `.unavailable` for `.reset` even if the store keeps its data.
    ///     A thrown error must leave storage unchanged.
    public static func read(
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)? = nil,
        _ operation: @escaping @Sendable @concurrent () async throws -> Availability<Snapshot>,
        write: @escaping @Sendable @concurrent (PaginatedLocalWrite<Snapshot>) async throws -> Availability<Snapshot>
    ) -> Self {
        let access = LocalSource<Snapshot>.Access(read: operation, write: write)
        return Self(base: LocalSource(access: access, invalidationSignal: invalidationSignal))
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

/// Reads pages from a local collection, such as a database query.
///
/// Both page queries run off the main actor. Each bucket keeps the loaded
/// rows and its cursor in memory. An explicit
/// `load(using: .local)` reads a new first page. Reset and invalidation
/// discard the loaded rows and cursor without modifying the database.
/// Local edits change the loaded snapshot. Write to the database separately
/// and reload with `.local`. This bucket cannot accept a ``RemoteMutationSet``.
/// To store pages fetched from a remote instead, use ``PaginatedLocalSource``.
public struct LocalPageSource<Snapshot: Sendable>: Sendable {
    let storage: LocalSource<Snapshot>
    let loader: SnapshotLoader<Snapshot>

    private init<Cursor: Sendable>(
        storage: PaginatedLocalSource<Snapshot>,
        initial: @escaping @Sendable @concurrent () async throws -> Page<Snapshot, Cursor>,
        next: @escaping @Sendable @concurrent (Cursor) async throws -> Page<Snapshot, Cursor>
    ) {
        self.storage = storage.base
        loader = SnapshotLoader(staleAfter: nil) {
            loadedPage(from: try await initial(), load: next)
        }
    }

    /// Appends all elements, including duplicates.
    ///
    /// - Parameters:
    ///   - invalidationSignal: Each event discards the loaded pages and cursor.
    ///   - firstPage: Reads the first page on an initial load or explicit local reload.
    ///   - next: Reads a page using the last committed cursor.
    public static func initial<Cursor: Sendable, Element: Sendable>(
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)? = nil,
        _ firstPage: @escaping @Sendable @concurrent () async throws -> Page<Snapshot, Cursor>,
        next: @escaping @Sendable @concurrent (Cursor) async throws -> Page<Snapshot, Cursor>
    ) -> Self where Snapshot == [Element] {
        Self(
            storage: .inMemory(invalidationSignal: invalidationSignal),
            initial: firstPage,
            next: next
        )
    }

    /// Updates existing IDs and appends new IDs.
    ///
    /// - Parameters:
    ///   - invalidationSignal: Each event discards the loaded pages and cursor.
    ///   - firstPage: Reads the first page on an initial load or explicit local reload.
    ///   - next: Reads a page using the last committed cursor.
    public static func initial<Cursor: Sendable, ID: SendableMetatype, Item>(
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)? = nil,
        _ firstPage: @escaping @Sendable @concurrent () async throws -> Page<Snapshot, Cursor>,
        next: @escaping @Sendable @concurrent (Cursor) async throws -> Page<Snapshot, Cursor>
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        Self(
            storage: .inMemory(invalidationSignal: invalidationSignal),
            initial: firstPage,
            next: next
        )
    }

    /// Appends all elements to the selected collection, including duplicates.
    ///
    /// - Parameters:
    ///   - collection: The field to extend. Other fields retain their current values.
    ///   - invalidationSignal: Each event discards the loaded pages and cursor.
    ///   - firstPage: Reads the first page on an initial load or explicit local reload.
    ///   - next: Reads a page using the last committed cursor.
    public static func initial<Cursor: Sendable, Element: Sendable>(
        appending collection: WritableKeyPath<Snapshot, [Element]> & Sendable,
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)? = nil,
        _ firstPage: @escaping @Sendable @concurrent () async throws -> Page<Snapshot, Cursor>,
        next: @escaping @Sendable @concurrent (Cursor) async throws -> Page<Snapshot, Cursor>
    ) -> Self {
        Self(
            storage: .inMemory(appending: collection, invalidationSignal: invalidationSignal),
            initial: firstPage,
            next: next
        )
    }

    /// Updates existing IDs and appends new IDs in the selected collection.
    ///
    /// - Parameters:
    ///   - collection: The field to extend. Other fields retain their current values.
    ///   - invalidationSignal: Each event discards the loaded pages and cursor.
    ///   - firstPage: Reads the first page on an initial load or explicit local reload.
    ///   - next: Reads a page using the last committed cursor.
    public static func initial<Cursor: Sendable, ID: SendableMetatype, Item>(
        appending collection: WritableKeyPath<Snapshot, IdentifiedArray<ID, Item>> & Sendable,
        invalidationSignal: (@Sendable () -> any AsyncSequence & Sendable)? = nil,
        _ firstPage: @escaping @Sendable @concurrent () async throws -> Page<Snapshot, Cursor>,
        next: @escaping @Sendable @concurrent (Cursor) async throws -> Page<Snapshot, Cursor>
    ) -> Self {
        Self(
            storage: .inMemory(appending: collection, invalidationSignal: invalidationSignal),
            initial: firstPage,
            next: next
        )
    }
}
