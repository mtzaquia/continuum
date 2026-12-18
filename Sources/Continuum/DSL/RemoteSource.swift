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

/// The remote loading capability for a ``Bucket``.
///
/// A bucket accepts at most one remote source. Automatic loads reach it on a
/// local miss or when validation is due. A cached value can appear while
/// validation runs. ``LoadPolicy/remote`` skips the local read.
/// Call ``RemoteLoading/markStale()`` to request validation on the next automatic
/// load regardless of the interval. A successful `.remote` mutation marks its
/// bucket stale and immediately starts a new full load through this source.
/// The bucket writes successful results to custom storage before publication.
/// Return the same snapshot type used by the bucket and its local source.
nonisolated public struct RemoteSource<Snapshot: Sendable, Kind: RemoteLoadingKind>: Sendable {
    let loader: SnapshotLoader<Snapshot>

    private init(staleAfter: Duration?, operation: @escaping LoadedSnapshot<Snapshot>.Fetch) {
        precondition(staleAfter.map { $0 >= .zero } ?? true, "staleAfter must be nonnegative.")
        loader = SnapshotLoader(staleAfter: staleAfter, fetch: operation)
    }

    /// Loads a complete snapshot off the main actor.
    ///
    /// - Parameters:
    ///   - staleAfter: How long a bucket may reuse a snapshot after a successful
    ///     remote load. Use `nil` to disable time-based expiry or `.zero` to validate on
    ///     every automatic load. The duration must be nonnegative.
    ///   - load: The operation that returns the full snapshot.
    public static func snapshot(
        staleAfter: Duration? = nil,
        _ load: @escaping @Sendable @concurrent () async throws -> Snapshot
    ) -> Self where Kind == LoadingKind.Remote {
        Self(staleAfter: staleAfter) {
            LoadedSnapshot(snapshot: try await load(), next: nil)
        }
    }

    /// Fetches the first and subsequent pages off the main actor.
    /// The local source decides how to store each payload.
    ///
    /// - Parameters:
    ///   - staleAfter: A nonnegative interval measured from the last successful
    ///     first-page load in each bucket. Later pages do not renew it.
    ///     Use `nil` to disable time-based expiry or `.zero` to validate on every automatic load.
    ///   - firstPage: Fetches the initial page on every full remote load.
    ///   - next: Fetches a page using the last committed cursor.
    public static func initial<Cursor: Sendable>(
        staleAfter: Duration? = nil,
        _ firstPage: @escaping @Sendable @concurrent () async throws -> Page<Snapshot, Cursor>,
        next: @escaping @Sendable @concurrent (Cursor) async throws -> Page<Snapshot, Cursor>
    ) -> Self where Kind == LoadingKind.RemotePaginated {
        Self(staleAfter: staleAfter) {
            loadedPage(from: try await firstPage(), load: next)
        }
    }
}
