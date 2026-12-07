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
}

/// How a paginated remote source applies a fetched page to its snapshot.
nonisolated public struct PaginationMode<Snapshot: Sendable>: Sendable {
    fileprivate let allowsPreviousPage: Bool
    let apply: @Sendable (Snapshot, Snapshot) -> Snapshot

    /// Shows the fetched page as the complete snapshot.
    public static var replacing: Self {
        Self(allowsPreviousPage: true, apply: { _, incoming in incoming })
    }

    /// Replaces a field in the current snapshot with its value from the fetched page.
    ///
    /// The initial page establishes the entire snapshot. Subsequent pages in
    /// either direction update the selected field and preserve its siblings.
    /// - Parameter field: A writable path that leaves other copies of the snapshot untouched.
    public static func replacing<Field>(
        _ field: WritableKeyPath<Snapshot, Field> & Sendable
    ) -> Self {
        Self(allowsPreviousPage: true) { current, incoming in
            var result = current
            result[keyPath: field] = incoming[keyPath: field]
            return result
        }
    }

    /// Appends pages to a nested collection using each element's `id`.
    ///
    /// A duplicate keeps its first position and takes the incoming value.
    /// Fields outside the collection stay as they are in the current snapshot.
    /// - Parameter collection: A writable path that leaves other copies of the snapshot untouched.
    public static func appending<Element: Identifiable & Sendable>(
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
    public static func appending<Element: Sendable, Index: Hashable & SendableMetatype>(
        _ collection: WritableKeyPath<Snapshot, [Element]> & Sendable,
        indexedBy index: KeyPath<Element, Index> & Sendable
    ) -> Self {
        appending(collection, indexedBy: index, preservingSiblingFields: true)
    }

    fileprivate static func appending<Element: Sendable, Index: Hashable & SendableMetatype>(
        _ collection: WritableKeyPath<Snapshot, [Element]> & Sendable,
        indexedBy index: KeyPath<Element, Index> & Sendable,
        preservingSiblingFields: Bool
    ) -> Self {
        Self(allowsPreviousPage: false) { current, incoming in
            var result = preservingSiblingFields ? current : incoming
            result[keyPath: collection] = orderedUniqueValues(
                current[keyPath: collection] + incoming[keyPath: collection],
                indexedBy: { $0[keyPath: index] }
            )
            return result
        }
    }
}

public extension PaginationMode where Snapshot: RangeReplaceableCollection {
    /// Accumulates pages by appending each incoming collection.
    static var appending: Self {
        Self(allowsPreviousPage: false, apply: { $0 + $1 })
    }
}

/// The remote loading capability for one atomic ``Bucket`` snapshot.
///
/// A bucket accepts at most one remote source. Cached loads reach it after all
/// local sources miss, or when configured snapshot freshness requires remote
/// validation. Cached-then-remote loads require and always reach it,
/// while remote loads use it directly and supersede active source work.
/// Successful remote snapshots write through to every writable ``LocalSource``
/// before entering observable memory.
nonisolated public struct RemoteSource<
    Space: ContinuumKeySpace
>: Sendable {
    let operation: @Sendable () async throws -> RemoteSnapshot<Space>
    let pagination: PaginationMode<Space.Snapshot>?
    let loadEntry: (@Sendable (Space.Input) async throws -> Space.Value)?

    var isPaginated: Bool { pagination != nil }
    var supportsPreviousPage: Bool { pagination?.allowsPreviousPage == true }

    /// Loads a complete snapshot and optionally loads individual entries.
    ///
    /// - Parameters:
    ///   - load: The operation that returns the full snapshot.
    ///   - loadEntry: An indexed entry lookup. The returned entry must match its requested ID.
    public init(
        _ load: @escaping @Sendable () async throws -> Space.Snapshot,
        loadEntry: (@Sendable (Space.Input) async throws -> Space.Value)? = nil
    ) {
        operation = { RemoteSnapshot(snapshot: try await load(), pages: nil) }
        pagination = nil
        self.loadEntry = loadEntry
    }

    /// Loads an initial array page and appends subsequent pages.
    ///
    /// Indexed buckets retain the first position of each index and use the
    /// latest value when subsequent pages include duplicates.
    ///
    /// - Parameters:
    ///   - firstPage: The operation that returns the initial page.
    ///   - loadEntry: An optional lookup for individual indexed entries.
    ///   - nextPage: The operation that fetches a page using the preceding cursor.
    public init<Element: Sendable, Cursor: Sendable>(
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        loadEntry: (@Sendable (Space.Input) async throws -> Space.Value)? = nil,
        nextPage: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) where Space.Snapshot == [Element] {
        self.init(pagination: .appending, firstPage, loadEntry: loadEntry, page: nextPage)
    }

    /// Loads an initial array page and appends subsequent pages.
    ///
    /// Indexed buckets retain the first position of each index and use the
    /// latest value when subsequent pages include duplicates.
    ///
    /// - Parameters:
    ///   - firstPage: The operation that returns the initial page.
    ///   - loadEntry: An optional lookup for individual indexed entries.
    ///   - page: The operation that fetches the page identified by a next cursor.
    public init<Element: Sendable, Cursor: Sendable>(
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        loadEntry: (@Sendable (Space.Input) async throws -> Space.Value)? = nil,
        page: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) where Space.Snapshot == [Element] {
        self.init(pagination: .appending, firstPage, loadEntry: loadEntry, page: page)
    }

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
    ///   - loadEntry: An optional lookup for individual indexed entries.
    ///   - page: The operation that fetches the page identified by a cursor.
    public init<Cursor: Sendable>(
        pagination: PaginationMode<Space.Snapshot>,
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        loadEntry: (@Sendable (Space.Input) async throws -> Space.Value)? = nil,
        page: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) {
        operation = {
            let first = try await firstPage()
            return remoteSnapshot(from: first, allowsPreviousPage: pagination.allowsPreviousPage, load: page)
        }
        self.pagination = pagination
        self.loadEntry = loadEntry
    }

    /// Loads pages and accumulates one nested collection within the snapshot.
    ///
    /// Each incoming page supplies the fields outside the collection. Within
    /// the collection, each index keeps its first position and latest value.
    ///
    /// - Parameters:
    ///   - collection: The writable path of the collection that accumulates across pages.
    ///   - index: The stable index of each accumulated entry.
    ///   - firstPage: The operation that returns the initial page.
    ///   - loadEntry: An optional lookup for individual indexed entries.
    ///   - nextPage: The operation that fetches a page using the preceding cursor.
    @available(
        *, deprecated,
        message: "Use pagination: .appending(_:indexedBy:) to accumulate while preserving sibling fields from the current snapshot."
    )
    public init<Element: Sendable, Index: Hashable & Sendable, Cursor: Sendable>(
        accumulating collection: WritableKeyPath<Space.Snapshot, [Element]> & Sendable,
        indexedBy index: KeyPath<Element, Index> & Sendable,
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        loadEntry: (@Sendable (Space.Input) async throws -> Space.Value)? = nil,
        nextPage: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) {
        self.init(accumulating: collection, indexedBy: index, firstPage, loadEntry: loadEntry, page: nextPage)
    }

    /// Loads pages and accumulates one nested collection within the snapshot.
    ///
    /// Each incoming page supplies the fields outside the collection. Within
    /// the collection, each index keeps its first position and latest value.
    ///
    /// - Parameters:
    ///   - collection: The writable path of the collection that accumulates across pages.
    ///   - index: The stable index of each accumulated entry.
    ///   - firstPage: The operation that returns the initial page.
    ///   - loadEntry: An optional lookup for individual indexed entries.
    ///   - page: The operation that fetches the page identified by a next cursor.
    @available(
        *, deprecated,
        message: "Use pagination: .appending(_:indexedBy:) to accumulate while preserving sibling fields from the current snapshot."
    )
    public init<Element: Sendable, Index: Hashable & Sendable, Cursor: Sendable>(
        accumulating collection: WritableKeyPath<Space.Snapshot, [Element]> & Sendable,
        indexedBy index: KeyPath<Element, Index> & Sendable,
        _ firstPage: @escaping @Sendable () async throws -> Page<Space.Snapshot, Cursor>,
        loadEntry: (@Sendable (Space.Input) async throws -> Space.Value)? = nil,
        page: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
    ) {
        let pagination = PaginationMode<Space.Snapshot>.appending(
            collection, indexedBy: index, preservingSiblingFields: false
        )
        self.init(pagination: pagination, firstPage, loadEntry: loadEntry, page: page)
    }
}

private nonisolated func remoteSnapshot<
    Space: ContinuumKeySpace,
    Cursor: Sendable
>(
    from page: Page<Space.Snapshot, Cursor>,
    allowsPreviousPage: Bool,
    load: @escaping @Sendable (Cursor) async throws -> Page<Space.Snapshot, Cursor>
) -> RemoteSnapshot<Space> {
    func link(_ cursor: Cursor?) -> RemotePageLinks<Space>.Fetch? {
        guard let cursor else { return nil }
        return {
            let page = try await load(cursor)
            return remoteSnapshot(from: page, allowsPreviousPage: allowsPreviousPage, load: load)
        }
    }

    return RemoteSnapshot(
        snapshot: page.value,
        pages: RemotePageLinks(
            next: link(page.next),
            previous: allowsPreviousPage ? link(page.previous) : nil
        )
    )
}
