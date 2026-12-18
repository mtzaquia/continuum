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

/// A page payload and its next cursor.
///
/// Return `nil` from ``next`` when this page is the end of the
/// collection. Cursor values remain inside the source configuration and
/// are not exposed by the bucket.
nonisolated public struct Page<
    Snapshot: Sendable,
    Cursor: Sendable
>: Sendable {
    /// The domain payload returned for this page.
    public let value: Snapshot

    /// The cursor for the following page, or `nil` at the end.
    public let next: Cursor?

    /// Creates a page containing a domain payload.
    ///
    /// - Parameters:
    ///   - value: The payload returned for this page.
    ///   - next: The cursor for the following page, or `nil` at the end.
    public init(value: Snapshot, next: Cursor?) {
        self.value = value
        self.next = next
    }
}

nonisolated struct LoadedSnapshot<Snapshot: Sendable>: Sendable {
    typealias Fetch = @Sendable @concurrent () async throws -> Self

    let snapshot: Snapshot
    let next: Fetch?
}

// A bucket keeps the fetch and its freshness policy together after the
// public initializer has checked the loading kind.
nonisolated struct SnapshotLoader<Snapshot: Sendable>: Sendable {
    let staleAfter: Duration?
    let fetch: LoadedSnapshot<Snapshot>.Fetch
}

nonisolated func loadedPage<Snapshot: Sendable, Cursor: Sendable>(
    from page: Page<Snapshot, Cursor>,
    load: @escaping @Sendable @concurrent (Cursor) async throws -> Page<Snapshot, Cursor>
) -> LoadedSnapshot<Snapshot> {
    let next: LoadedSnapshot<Snapshot>.Fetch?
    if let cursor = page.next {
        next = { loadedPage(from: try await load(cursor), load: load) }
    } else {
        next = nil
    }
    return LoadedSnapshot(snapshot: page.value, next: next)
}
