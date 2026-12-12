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
    let operation: RemoteSnapshot<Snapshot>.Fetch

    /// Loads a complete snapshot.
    /// - Parameter load: The operation that returns the full snapshot.
    public init(_ load: @escaping @Sendable () async throws -> Snapshot) where Kind == RemoteKind.Snapshot {
        operation = { RemoteSnapshot(snapshot: try await load(), pagination: nil) }
    }

    /// Fetches forward pages. The local source decides how to store each payload.
    ///
    /// - Parameters:
    ///   - firstPage: Fetches the initial page on every full remote load.
    ///   - next: Fetches a page using the last committed cursor.
    public init<Cursor: Sendable>(
        _ firstPage: @escaping @Sendable () async throws -> Page<Snapshot, Cursor>,
        next: @escaping @Sendable (Cursor) async throws -> Page<Snapshot, Cursor>
    ) where Kind == RemoteKind.Paginated {
        operation = { remoteSnapshot(from: try await firstPage(), load: next) }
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
