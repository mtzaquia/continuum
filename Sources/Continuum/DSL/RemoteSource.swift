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

nonisolated struct RemoteSnapshot<Snapshot: Sendable>: Sendable {
    let snapshot: Snapshot
    let pages: RemotePageLinks<Snapshot>?
}

nonisolated struct RemotePageLinks<Snapshot: Sendable>: Sendable {
    typealias Fetch = @Sendable () async throws -> RemoteSnapshot<Snapshot>

    let next: Fetch?
    let previous: Fetch?
    let apply: @Sendable (Snapshot, Snapshot) -> Snapshot
}

/// The remote capability carried by a bucket's type.
public protocol RemoteSourceKind: Sendable {}

/// A kind that can load a snapshot remotely.
public protocol RemoteLoadingKind: RemoteSourceKind {}

/// A kind that can load at least the next remote page.
public protocol PaginatedRemoteKind: RemoteLoadingKind {}

/// A kind that can load remote pages in either direction.
public protocol BidirectionalRemoteKind: PaginatedRemoteKind {}

/// The remote kinds provided by Continuum.
public enum RemoteKind {
    /// A bucket with only a local source.
    public enum None: RemoteSourceKind {}

    /// A remote source that loads a whole snapshot.
    public enum Snapshot: RemoteLoadingKind {}

    /// A remote source that appends subsequent pages.
    public enum Forward: PaginatedRemoteKind {}

    /// A remote source that replaces pages in either direction.
    public enum Bidirectional: BidirectionalRemoteKind {}
}

/// How a paginated remote source applies a fetched page to its snapshot.
nonisolated public struct PaginationMode<Snapshot: Sendable, Kind: PaginatedRemoteKind>: Sendable {
    fileprivate let apply: @Sendable (Snapshot, Snapshot) -> Snapshot
}

public extension PaginationMode where Kind == RemoteKind.Bidirectional {
    /// Shows the fetched page as the complete snapshot.
    static var replacing: Self {
        Self { _, incoming in incoming }
    }

    /// Replaces a field in the current snapshot with its value from the fetched page.
    ///
    /// The initial page establishes the entire snapshot. Subsequent pages in
    /// either direction update the selected field and preserve its siblings.
    /// - Parameter field: A writable path that leaves other copies of the snapshot untouched.
    static func replacing<Field>(
        _ field: WritableKeyPath<Snapshot, Field> & Sendable
    ) -> Self {
        Self { current, incoming in
            var result = current
            result[keyPath: field] = incoming[keyPath: field]
            return result
        }
    }
}

public extension PaginationMode where Kind == RemoteKind.Forward {
    /// Appends pages to a nested collection using each element's `id`.
    ///
    /// A duplicate keeps its first position and takes the incoming value.
    /// Fields outside the collection stay as they are in the current snapshot.
    /// - Parameter collection: A writable path that leaves other copies of the snapshot untouched.
    static func appending<Element: Identifiable & Sendable>(
        _ collection: WritableKeyPath<Snapshot, [Element]> & Sendable
    ) -> Self where Element.ID: SendableMetatype {
        appending(collection, indexedBy: \.id)
    }

    /// Appends pages to a nested collection using the supplied index to deduplicate.
    ///
    /// A duplicate keeps its first position and takes the incoming value.
    /// Fields outside the collection stay as they are in the current snapshot.
    /// - Parameters:
    ///   - collection: A writable path that leaves other copies of the snapshot untouched.
    ///   - index: The stable identity of each element.
    static func appending<Element: Sendable, Index: Hashable & SendableMetatype>(
        _ collection: WritableKeyPath<Snapshot, [Element]> & Sendable,
        indexedBy index: KeyPath<Element, Index> & Sendable
    ) -> Self {
        Self { current, incoming in
            var result = current
            result[keyPath: collection] = orderedUniqueValues(
                current[keyPath: collection] + incoming[keyPath: collection],
                indexedBy: index
            )
            return result
        }
    }
}

public extension PaginationMode where Snapshot: RangeReplaceableCollection, Kind == RemoteKind.Forward {
    /// Accumulates pages. Identified arrays update overlapping IDs in place.
    static var appending: Self {
        Self { current, incoming in
            // IdentifiedArray's ordinary append skips existing IDs.
            var result = current
            result.replaceSubrange(result.endIndex..., with: incoming)
            return result
        }
    }
}

/// The remote loading capability for a ``Bucket``.
///
/// A bucket accepts at most one remote source. Automatic loads reach it on a
/// local miss or when remote validation is due. Due validation can publish
/// a local snapshot first. ``LoadPolicy/remote`` starts with this source.
/// The bucket writes successful results to custom storage before publication.
/// Return the same snapshot type used by the bucket and its local source.
nonisolated public struct RemoteSource<Snapshot: Sendable, Kind: RemoteLoadingKind>: Sendable {
    let operation: RemotePageLinks<Snapshot>.Fetch
}

public extension RemoteSource where Kind == RemoteKind.Snapshot {
    /// Loads a complete snapshot.
    /// - Parameter load: The operation that returns the full snapshot.
    init(_ load: @escaping @Sendable () async throws -> Snapshot) {
        operation = { RemoteSnapshot(snapshot: try await load(), pages: nil) }
    }
}

public extension RemoteSource where Kind == RemoteKind.Forward {
    /// Merges identified pages in order. A repeated ID updates its original position.
    init<ID, Item, Cursor: Sendable>(
        _ firstPage: @escaping @Sendable () async throws -> Page<Snapshot, Cursor>,
        nextPage: @escaping @Sendable (Cursor) async throws -> Page<Snapshot, Cursor>
    ) where Snapshot == IdentifiedArray<ID, Item> {
        self.init(pagination: PaginationMode { current, incoming in
            var result = current
            for item in incoming { result.updateOrAppend(item) }
            return result
        }, firstPage, page: nextPage)
    }

    /// Merges identified pages using the next cursor.
    init<ID, Item, Cursor: Sendable>(
        _ firstPage: @escaping @Sendable () async throws -> Page<Snapshot, Cursor>,
        page: @escaping @Sendable (Cursor) async throws -> Page<Snapshot, Cursor>
    ) where Snapshot == IdentifiedArray<ID, Item> {
        self.init(firstPage, nextPage: page)
    }

    /// Loads an initial array page and appends subsequent pages.
    ///
    /// Ordinary arrays preserve duplicates across pages.
    ///
    /// - Parameters:
    ///   - firstPage: The operation that returns the initial page.
    ///   - nextPage: The operation that fetches a page using the preceding cursor.
    init<Element: Sendable, Cursor: Sendable>(
        _ firstPage: @escaping @Sendable () async throws -> Page<Snapshot, Cursor>,
        nextPage: @escaping @Sendable (Cursor) async throws -> Page<Snapshot, Cursor>
    ) where Snapshot == [Element] {
        self.init(pagination: .appending, firstPage, page: nextPage)
    }

    /// Loads an initial array page and appends subsequent pages.
    ///
    /// Ordinary arrays preserve duplicates across pages.
    ///
    /// - Parameters:
    ///   - firstPage: The operation that returns the initial page.
    ///   - page: The operation that fetches the page identified by a next cursor.
    init<Element: Sendable, Cursor: Sendable>(
        _ firstPage: @escaping @Sendable () async throws -> Page<Snapshot, Cursor>,
        page: @escaping @Sendable (Cursor) async throws -> Page<Snapshot, Cursor>
    ) where Snapshot == [Element] {
        self.init(pagination: .appending, firstPage, page: page)
    }
}

public extension RemoteSource where Kind: PaginatedRemoteKind {
    /// Loads pages using the specified snapshot behavior.
    ///
    /// The initial page establishes the snapshot. Later pages are applied using
    /// `pagination`. A replacing source can navigate backward when the current
    /// page supplies a previous cursor. The `page` closure fetches either direction.
    /// Array sources use ``PaginationMode/appending`` when the mode is omitted.
    ///
    /// - Parameters:
    ///   - pagination: How each fetched page updates the current snapshot.
    ///   - firstPage: The operation that returns the initial page.
    ///   - page: The operation that fetches the page identified by a cursor.
    init<Cursor: Sendable>(
        pagination: PaginationMode<Snapshot, Kind>,
        _ firstPage: @escaping @Sendable () async throws -> Page<Snapshot, Cursor>,
        page: @escaping @Sendable (Cursor) async throws -> Page<Snapshot, Cursor>
    ) {
        operation = { remoteSnapshot(from: try await firstPage(), applying: pagination, load: page) }
    }
}

private nonisolated func remoteSnapshot<
    Snapshot: Sendable,
    Kind: PaginatedRemoteKind,
    Cursor: Sendable
>(
    from page: Page<Snapshot, Cursor>,
    applying pagination: PaginationMode<Snapshot, Kind>,
    load: @escaping @Sendable (Cursor) async throws -> Page<Snapshot, Cursor>
) -> RemoteSnapshot<Snapshot> {
    func link(_ cursor: Cursor?) -> RemotePageLinks<Snapshot>.Fetch? {
        guard let cursor else { return nil }
        return {
            let page = try await load(cursor)
            return remoteSnapshot(from: page, applying: pagination, load: load)
        }
    }

    return RemoteSnapshot(
        snapshot: page.value,
        pages: RemotePageLinks(
            next: link(page.next),
            previous: Kind.self is any BidirectionalRemoteKind.Type ? link(page.previous) : nil,
            apply: pagination.apply
        )
    )
}
