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
    typealias Fetch = @Sendable () async throws -> Self

    let snapshot: Snapshot
    let pagination: RemotePagination<Snapshot>?
}

// A missing checkpoint means no initial page. A checkpoint without a
// continuation means the last page has been committed.
nonisolated struct RemotePagination<Snapshot: Sendable>: Sendable {
    let next: RemoteSnapshot<Snapshot>.Fetch?
}

// A bucket keeps the fetch and its freshness policy together after the
// public initializer has checked the remote kind.
nonisolated struct RemoteLoader<Snapshot: Sendable>: Sendable {
    let staleAfter: Duration?
    let fetch: RemoteSnapshot<Snapshot>.Fetch
}

/// The remote capability carried by a bucket's type.
public protocol RemoteSourceKind: Sendable {}

/// A kind that can load a snapshot remotely.
public protocol RemoteLoadingKind: RemoteSourceKind {}

/// The remote kinds provided by Continuum.
public enum RemoteKind {
    /// A bucket with only a local source.
    public enum None: RemoteSourceKind {}

    /// A remote source that loads a whole snapshot.
    public enum Snapshot: RemoteLoadingKind {}

    /// A remote source that loads an initial page and follows next cursors.
    public enum Paginated: RemoteLoadingKind {}
}

/// The remote loading capability for a ``Bucket``.
///
/// A bucket accepts at most one remote source. Automatic loads reach it on a
/// local miss or when remote validation is due. Due validation can publish
/// a local snapshot first. ``LoadPolicy/remote`` starts with this source.
/// The bucket writes successful results to custom storage before publication.
/// Return the same snapshot type used by the bucket and its local source.
nonisolated public struct RemoteSource<Snapshot: Sendable, Kind: RemoteLoadingKind>: Sendable {
    let loader: RemoteLoader<Snapshot>

    private init(staleAfter: Duration?, operation: @escaping RemoteSnapshot<Snapshot>.Fetch) {
        precondition(staleAfter.map { $0 >= .zero } ?? true, "staleAfter must be nonnegative.")
        loader = RemoteLoader(staleAfter: staleAfter, fetch: operation)
    }

    /// Loads a complete snapshot.
    ///
    /// - Parameters:
    ///   - staleAfter: How long a bucket may reuse a snapshot after a successful
    ///     remote load. Use `nil` for unlimited reuse or `.zero` to validate on
    ///     every automatic load. The duration must be nonnegative.
    ///   - load: The operation that returns the full snapshot.
    public static func snapshot(
        staleAfter: Duration? = nil,
        _ load: @escaping @Sendable () async throws -> Snapshot
    ) -> Self where Kind == RemoteKind.Snapshot {
        Self(staleAfter: staleAfter) {
            RemoteSnapshot(snapshot: try await load(), pagination: nil)
        }
    }

    /// Fetches forward pages. The local source decides how to store each payload.
    ///
    /// - Parameters:
    ///   - staleAfter: A nonnegative interval measured from the last successful
    ///     first-page load in each bucket. Later pages do not renew it.
    ///     Use `nil` for unlimited reuse or `.zero` to validate on every automatic load.
    ///   - firstPage: Fetches the initial page on every full remote load.
    ///   - next: Fetches a page using the last committed cursor.
    public static func initial<Cursor: Sendable>(
        staleAfter: Duration? = nil,
        _ firstPage: @escaping @Sendable () async throws -> Page<Snapshot, Cursor>,
        next: @escaping @Sendable (Cursor) async throws -> Page<Snapshot, Cursor>
    ) -> Self where Kind == RemoteKind.Paginated {
        Self(staleAfter: staleAfter) {
            remoteSnapshot(from: try await firstPage(), load: next)
        }
    }
}

private nonisolated func remoteSnapshot<Snapshot: Sendable, Cursor: Sendable>(
    from page: Page<Snapshot, Cursor>,
    load: @escaping @Sendable (Cursor) async throws -> Page<Snapshot, Cursor>
) -> RemoteSnapshot<Snapshot> {
    let next: RemoteSnapshot<Snapshot>.Fetch?
    if let cursor = page.next {
        next = { remoteSnapshot(from: try await load(cursor), load: load) }
    } else {
        next = nil
    }
    return RemoteSnapshot(snapshot: page.value, pagination: RemotePagination(next: next))
}
