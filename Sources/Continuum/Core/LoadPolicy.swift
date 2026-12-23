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

/// Selects how a bucket without a remote source loads its snapshot.
public enum LocalLoadPolicy: Sendable {
    /// Reuses a published snapshot. Reads storage when none is available.
    case automatic

    /// Reads the local source even when a snapshot is already available.
    /// A locally paginated query starts again at the first page.
    case local
}

/// Selects how a bucket with a remote source loads its snapshot.
public enum LoadPolicy: Sendable {
    /// Reuses a fresh snapshot and refreshes a stale one remotely.
    /// Without a snapshot, reads local storage before fetching remotely on a miss
    /// or when validation is due.
    case automatic

    /// Reads the local source. A published snapshot miss resets the bucket's result.
    case local

    /// Joins a remote snapshot fetch or starts one, superseding an active page fetch.
    /// A fetch started before the latest stale mark finishes before a new one begins.
    /// A snapshot already committing finishes before a new fetch begins.
    case remote
}

/// Controls when an input forwards a composition's load request to its source.
///
/// Every case keeps observing the source. Use ``CompositionLoadPolicy`` to
/// choose how participating sources load.
public enum LoadForwarding: Sendable {
    /// Forward every request. An automatic load can still reuse a fresh snapshot.
    case always

    /// Forward the requested policy only while the source has no snapshot.
    /// A stale value, an empty collection and an available `nil` all count as loaded.
    case ifUnavailable

    /// Observe the source without requesting a load through this input.
    case skip
}

/// Selects how a composition loads its participating inputs.
///
/// Buckets, nested compositions and explicit input load closures receive
/// this policy. Direct custom ``Source`` inputs use `load()` for every policy.
/// Relationship resolvers run independently, even for local loads.
public enum CompositionLoadPolicy: Sendable {
    /// Reuses fresh snapshots and lets each input load missing or stale data.
    case automatic

    /// Requests a local read from each participating bucket. A local page
    /// query restarts at page one. Custom closures can still perform network I/O.
    case local

    /// Loads directly from remote when the input has a remote source.
    /// Requests a local read from other buckets, restarting local page queries.
    case remoteWhenAvailable
}

nonisolated enum SnapshotFreshness {
    case explicitlyStale
    case unlimited
    case unvalidated(staleAfter: Duration)
    case validated(age: Duration, staleAfter: Duration)

    var requiresRemoteValidation: Bool {
        switch self {
        case .unlimited: false
        case .explicitlyStale, .unvalidated: true
        case .validated(let age, let staleAfter): age >= staleAfter
        }
    }
}
