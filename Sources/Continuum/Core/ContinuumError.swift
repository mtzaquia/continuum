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

import Foundation

/// A configuration, loading prerequisite, or source contract error.
public enum ContinuumError: LocalizedError, Sendable {
    /// The local source has no snapshot or no matching entry.
    case missingLocalData(namespace: String)

    /// The requested key space has no remote source from which to load a
    /// snapshot.
    case missingRemoteSource(namespace: String)

    /// The requested key space does not declare paginated remote operations.
    case missingPaginatedRemoteSource(namespace: String)

    /// The requested key space has no backward pagination capability.
    case previousPageUnsupported(namespace: String)

    /// The paginated key space has not loaded its initial remote page.
    case initialPageNotLoaded(namespace: String)

    /// The indexed bucket has no indexed entry loader for a required fetch.
    case missingEntrySource(namespace: String)

    /// The source returned an entry whose index differs from the requested index.
    case mismatchedEntryIdentity(namespace: String)

    /// A typed operation was submitted to a bucket without a matching handler.
    case missingMutationHandler(namespace: String)

    /// Snapshot edits in the same mutation must run sequentially.
    case concurrentMutationEdit

    /// A caller-facing description of the error.
    public var errorDescription: String? {
        switch self {
        case .missingMutationHandler(let namespace):
            "No Mutate handler is configured for data bucket \(namespace.debugDescription)."
        case .concurrentMutationEdit:
            "Snapshot edits in a bucket mutation must run sequentially."

        case .missingLocalData(let namespace):
            "The LocalSource has no matching data for bucket \(namespace.debugDescription)."
        case .missingEntrySource(let namespace):
            "No indexed entry loader is configured for data bucket \(namespace.debugDescription)."
        case .mismatchedEntryIdentity(let namespace):
            "The indexed entry loader returned a different index for data bucket \(namespace.debugDescription)."
        case .missingRemoteSource(let namespace):
            "No RemoteSource is configured for data bucket \(namespace.debugDescription)."
        case .missingPaginatedRemoteSource(let namespace):
            "No paginated RemoteSource is configured for data bucket \(namespace.debugDescription)."
        case .previousPageUnsupported(let namespace):
            "Backward pagination is not configured for data bucket \(namespace.debugDescription)."
        case .initialPageNotLoaded(let namespace):
            "The initial remote page has not been loaded for data bucket \(namespace.debugDescription)."
        }
    }
}
