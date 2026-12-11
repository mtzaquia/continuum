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
///
/// Explicit snapshot policies require a remote source. Explicit entry
/// policies require a remote entry loader.
public enum LoadPolicy: Sendable {
    /// Default policy. Snapshot loads read the local source and fetch remotely
    /// on a miss or when validation is due, if a remote source exists.
    /// Entry loads check the published snapshot, local storage, and `loadEntry:` in order.
    case automatic

    /// Reads the local source. A published snapshot miss resets the bucket's result.
    /// An absent entry throws `ContinuumError.missingLocalData`.
    case local

    /// Loads directly from remote. Supersedes active snapshot reads or a
    /// pending entry fetch for the same ID.
    case remote
}

/// Selects how a composition loads its participating inputs.
public enum CompositionLoadPolicy: Sendable {
    /// Reads local data and refreshes remotely when data is missing or stale
    /// and the input has a remote source.
    case automatic

    /// Reads local data only, regardless of freshness.
    case local

    /// Loads directly from remote when the input has a remote source.
    /// Reads local data for other inputs.
    case remoteWhenAvailable
}

nonisolated enum SnapshotFreshness {
    case unlimited
    case unvalidated(staleAfter: Duration)
    case validated(age: Duration, staleAfter: Duration)

    var requiresRemoteValidation: Bool {
        switch self {
        case .unlimited: false
        case .unvalidated: true
        case .validated(let age, let staleAfter): age >= staleAfter
        }
    }
}
