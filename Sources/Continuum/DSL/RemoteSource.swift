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

nonisolated struct RemoteSnapshot<
    Space: ContinuumKeySpace
>: Sendable {
    let snapshot: Space.Snapshot
    let pages: RemotePageLinks<Space>?
}

nonisolated struct RemotePageLinks<Space: ContinuumKeySpace>: Sendable {
    typealias Fetch = @Sendable () async throws -> RemoteSnapshot<Space>

    let next: Fetch?
    let previous: Fetch?
    let apply: @Sendable (Space.Snapshot, Space.Snapshot) -> Space.Snapshot
}

/// The remote capability carried by a bucket's type.
public protocol RemoteSourceKind: Sendable {}

/// A kind that can load a snapshot remotely.
public protocol RemoteLoadingKind: RemoteSourceKind {}

/// A kind that can load at least the next remote page.
public protocol PaginatedRemoteKind: RemoteLoadingKind {}

/// A kind that can load remote pages in either direction.
public protocol BidirectionalRemoteKind: PaginatedRemoteKind {}

/// A kind that can load individual entries remotely.
public protocol RemoteEntryLoadingKind: RemoteLoadingKind {}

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

    /// Adds an entry loader while preserving the base source's snapshot and page capabilities.
    public enum WithEntries<Base: RemoteLoadingKind>: RemoteEntryLoadingKind {}
}

extension RemoteKind.WithEntries: PaginatedRemoteKind where Base: PaginatedRemoteKind {}
extension RemoteKind.WithEntries: BidirectionalRemoteKind where Base: BidirectionalRemoteKind {}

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
                indexedBy: { $0[keyPath: index] }
            )
            return result
        }
    }
}

public extension PaginationMode where Snapshot: RangeReplaceableCollection, Kind == RemoteKind.Forward {
    /// Accumulates pages by appending each incoming collection.
    static var appending: Self {
        Self { $0 + $1 }
    }
}

/// The remote loading capability for one atomic ``Bucket`` snapshot.
///
/// A bucket accepts at most one remote source. Automatic loads reach it on a
/// local miss or when remote validation is due. Due validation can publish
/// a local snapshot first. ``LoadPolicy/remote`` starts with this source.
/// The bucket stores successful results in its local source before publication.
nonisolated public struct RemoteSource<
    Space: ContinuumKeySpace,
    Kind: RemoteSourceKind
>: Sendable {
    let operation: @Sendable () async throws -> RemoteSnapshot<Space>
    let loadEntry: (@Sendable (Space.Input) async throws -> Space.Value)?

    var isPaginated: Bool { Kind.self is any PaginatedRemoteKind.Type }
}

public extension RemoteSource where Kind == RemoteKind.Snapshot {
    /// Loads a complete snapshot.
    /// - Parameter load: The operation that returns the full snapshot.
    init(_ load: @escaping @Sendable () async throws -> Space.Snapshot) {
        operation = { RemoteSnapshot(snapshot: try await load(), pages: nil) }
        loadEntry = nil
    }
}

public extension RemoteSource where Space: IndexedKeySpace, Kind == RemoteKind.WithEntries<RemoteKind.Snapshot> {
    /// Loads a complete snapshot and supports individual entry lookups.
    ///
    /// - Parameters:
    ///   - load: The operation that returns the full snapshot.
    ///   - loadEntry: An indexed entry lookup. The returned entry must match its requested ID.
    init(
        _ load: @escaping @Sendable () async throws -> Space.Snapshot,
        loadEntry: @escaping @Sendable (Space.Input) async throws -> Space.Value
    ) {
        operation = { RemoteSnapshot(snapshot: try await load(), pages: nil) }
        self.loadEntry = loadEntry
    }
}

public extension RemoteSource where Kind == RemoteKind.Forward {
    /// Loads an initial array page and appends subsequent pages.
    ///
    /// Indexed buckets retain the first position of each index and use the
    /// latest value when subsequent pages include duplicates.
    ///
    /// - Parameters:
    ///   - firstPage: The operation that returns the initial page.
    ///   - nextPage: The operation that fetches a page using the preceding cursor.
    init<Element: Sendable, Cursor: Sendable>(
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        nextPage: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) where Space.Snapshot == [Element] {
        self.init(pagination: .appending, firstPage, page: nextPage)
    }

    /// Loads an initial array page and appends subsequent pages.
    ///
    /// Indexed buckets retain the first position of each index and use the
    /// latest value when subsequent pages include duplicates.
    ///
    /// - Parameters:
    ///   - firstPage: The operation that returns the initial page.
    ///   - page: The operation that fetches the page identified by a next cursor.
    init<Element: Sendable, Cursor: Sendable>(
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        page: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) where Space.Snapshot == [Element] {
        self.init(pagination: .appending, firstPage, page: page)
    }
}

public extension RemoteSource where Space: IndexedKeySpace, Kind == RemoteKind.WithEntries<RemoteKind.Forward> {
    /// Loads array pages in order and supports individual entry lookups.
    /// - Parameters:
    ///   - firstPage: The operation that returns the initial page.
    ///   - loadEntry: An indexed entry lookup. The result must match the requested ID.
    ///   - nextPage: The operation that fetches the page identified by a next cursor.
    init<Element: Sendable, Cursor: Sendable>(
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        loadEntry: @escaping @Sendable (Space.Input) async throws -> Space.Value,
        nextPage: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) where Space.Snapshot == [Element] {
        self.init(pagination: .appending, firstPage, loadEntry: loadEntry, page: nextPage)
    }

    /// Loads array pages in order and supports individual entry lookups.
    /// - Parameters:
    ///   - firstPage: The operation that returns the initial page.
    ///   - loadEntry: An indexed entry lookup. The result must match the requested ID.
    ///   - page: The operation that fetches the page identified by a next cursor.
    init<Element: Sendable, Cursor: Sendable>(
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        loadEntry: @escaping @Sendable (Space.Input) async throws -> Space.Value,
        page: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) where Space.Snapshot == [Element] {
        self.init(pagination: .appending, firstPage, loadEntry: loadEntry, page: page)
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
        pagination: PaginationMode<Space.Snapshot, Kind>,
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        page: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) {
        operation = Self.pageOperation(pagination: pagination, firstPage, page: page)
        loadEntry = nil
    }
}

public extension RemoteSource {
    /// Loads pages using the specified snapshot behavior and supports individual entry lookups.
    /// - Parameters:
    ///   - pagination: How each fetched page updates the current snapshot.
    ///   - firstPage: The operation that returns the initial page.
    ///   - loadEntry: An indexed entry lookup. The result must match the requested ID.
    ///   - page: The operation that fetches the page identified by a cursor.
    init<Paging: PaginatedRemoteKind, Cursor: Sendable>(
        pagination: PaginationMode<Space.Snapshot, Paging>,
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        loadEntry: @escaping @Sendable (Space.Input) async throws -> Space.Value,
        page: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) where Space: IndexedKeySpace, Kind == RemoteKind.WithEntries<Paging> {
        operation = Self.pageOperation(pagination: pagination, firstPage, page: page)
        self.loadEntry = loadEntry
    }

    private static func pageOperation<Paging: PaginatedRemoteKind, Cursor: Sendable>(
        pagination: PaginationMode<Space.Snapshot, Paging>,
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        page: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) -> @Sendable () async throws -> RemoteSnapshot<Space> {
        { remoteSnapshot(from: try await firstPage(), applying: pagination, load: page) }
    }
}

private nonisolated func remoteSnapshot<
    Space: ContinuumKeySpace,
    Kind: PaginatedRemoteKind,
    Cursor: Sendable
>(
    from page: Page<Space.Snapshot, Cursor>,
    applying pagination: PaginationMode<Space.Snapshot, Kind>,
    load: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
) -> RemoteSnapshot<Space> {
    func link(_ cursor: Cursor?) -> RemotePageLinks<Space>.Fetch? {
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
