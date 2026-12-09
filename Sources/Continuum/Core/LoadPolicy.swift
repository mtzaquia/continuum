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

/// Selects how a load reads a whole snapshot or one indexed entry.
public enum LoadPolicy: Sendable {
    /// Default policy. Snapshot loads read the local source and fetch remotely
    /// on a miss or when validation is due, if a remote source exists.
    /// Entry loads reuse a published entry or fetch it with `loadEntry:`.
    case automatic

    /// Reads the local source. Snapshot loads return `nil` on a miss.
    /// An absent entry throws `ContinuumError.missingLocalData`.
    case local

    /// Requires a remote source. Snapshot loads publish any local hit before
    /// fetching and storing the remote result. Entry loads use `loadEntry:`.
    case localThenRemote

    /// Loads directly from remote. Supersedes active snapshot reads or a
    /// pending entry fetch for the same ID.
    case remote

    /// Reuses a published snapshot before consulting configured sources.
    @available(*, deprecated, message: "Use .automatic for local reads with remote fallback, or .local for a local-only load.")
    case cached

    /// Reuses a published snapshot for the local phase of a remote refresh.
    @available(*, deprecated, message: "Use .localThenRemote to read the local source before refreshing.")
    case cachedThenRemote
}

internal extension LoadPolicy {
    /// Shared replacement decision for snapshot and entry loading.
    var replacesActiveLoad: Bool { self == .remote }

    var reusesPublishedEntry: Bool {
        switch self {
        case .automatic, .cached: true
        case .local, .localThenRemote, .cachedThenRemote, .remote: false
        }
    }
}

nonisolated enum SnapshotFreshness {
    case unlimited
    case localOnly(staleAfter: Duration)
    case unvalidated(staleAfter: Duration)
    case validated(age: Duration, staleAfter: Duration)

    var requiresRemoteValidation: Bool {
        switch self {
        case .unlimited, .localOnly: false
        case .unvalidated: true
        case .validated(let age, let staleAfter): age >= staleAfter
        }
    }
}
