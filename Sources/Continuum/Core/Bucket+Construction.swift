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

/// The loading capabilities inferred from the sources passed to a `Bucket`.
public protocol BucketLoadingKind: Sendable {}

/// A bucket that accepts only local load policies.
public protocol LocalLoadingKind: BucketLoadingKind {}

/// A bucket that can also load remotely.
public protocol RemoteLoadingKind: BucketLoadingKind {}

/// A bucket whose source provides forward pages.
public protocol PaginatedLoadingKind: BucketLoadingKind {}

/// Use these types when spelling out a bucket's third generic argument.
public enum LoadingKind {
    /// A snapshot read from local storage.
    public enum Local: LocalLoadingKind {}

    /// A local feed read one page at a time.
    public enum LocalPaginated: LocalLoadingKind, PaginatedLoadingKind {}

    /// A snapshot that can be refreshed remotely.
    public enum Remote: RemoteLoadingKind {}

    /// A remote feed with a local store.
    public enum RemotePaginated: RemoteLoadingKind, PaginatedLoadingKind {}
}

public extension Bucket {
    /// Creates a local bucket. The optional name labels errors and diagnostics.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        local: LocalSource<Snapshot> = .inMemory()
    ) where Loading == LoadingKind.Local, Operations == Never {
        self.init(name: name, invalidationKey: invalidationKey, storage: local, mutations: nil)
    }

    /// Creates a local bucket with named mutations.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        local: LocalSource<Snapshot> = .inMemory(),
        mutations: Operations
    ) where Operations: MutationSet, Operations.Snapshot == Snapshot,
        Operations.Requirement == LoadingKind.Local, Loading == LoadingKind.Local {
        self.init(name: name, invalidationKey: invalidationKey, storage: local, mutations: mutations)
    }

    /// Creates a bucket with a whole-snapshot remote source.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        local: LocalSource<Snapshot> = .inMemory(),
        remote: RemoteSource<Snapshot, Loading>
    ) where Loading == LoadingKind.Remote, Operations == Never {
        self.init(
            name: name, invalidationKey: invalidationKey,
            storage: local, loader: remote.loader, mutations: nil
        )
    }

    /// Creates a bucket with a whole-snapshot remote and named mutations.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        local: LocalSource<Snapshot> = .inMemory(),
        remote: RemoteSource<Snapshot, Loading>,
        mutations: Operations
    ) where Operations: MutationSet, Operations.Snapshot == Snapshot, Loading == LoadingKind.Remote {
        self.init(
            name: name, invalidationKey: invalidationKey,
            storage: local, loader: remote.loader, mutations: mutations
        )
    }
}

public extension Bucket where Loading == LoadingKind.LocalPaginated {
    /// Reads pages from a local source and keeps the loaded collection in memory.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        local: LocalPageSource<Snapshot>
    ) where Operations == Never {
        self.init(
            name: name, invalidationKey: invalidationKey,
            storage: local.storage, loader: local.loader, mutations: nil
        )
    }

    /// Reads local pages with typed edits to the in-memory snapshot.
    ///
    /// Write to the database separately and reload with `.local` to restart the query.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        local: LocalPageSource<Snapshot>,
        mutations: Operations
    ) where Operations: MutationSet, Operations.Snapshot == Snapshot, Operations.Requirement == LoadingKind.Local {
        self.init(
            name: name, invalidationKey: invalidationKey,
            storage: local.storage, loader: local.loader, mutations: mutations
        )
    }
}

public extension Bucket where Loading == LoadingKind.RemotePaginated {
    /// Creates a paginated bucket with a custom store or a nested collection.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        local: PaginatedLocalSource<Snapshot>,
        remote: RemoteSource<Snapshot, Loading>
    ) where Operations == Never {
        self.init(
            name: name, invalidationKey: invalidationKey,
            storage: local.base, loader: remote.loader, mutations: nil
        )
    }

    /// Creates a paginated bucket with named mutations.
    ///
    /// Use `.inMemory(appending:)` for a nested collection or `.read { … } write: { … }`
    /// for a store that applies each page itself.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        local: PaginatedLocalSource<Snapshot>,
        remote: RemoteSource<Snapshot, Loading>,
        mutations: Operations
    ) where Operations: MutationSet, Operations.Snapshot == Snapshot {
        self.init(
            name: name, invalidationKey: invalidationKey,
            storage: local.base, loader: remote.loader, mutations: mutations
        )
    }

    /// Creates a paginated array bucket that appends every element in memory.
    convenience init<Element>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        remote: RemoteSource<Snapshot, Loading>
    ) where Snapshot == [Element], Operations == Never {
        self.init(type, name: name, invalidationKey: invalidationKey, local: .inMemory(), remote: remote)
    }

    /// Creates a paginated array bucket with named mutations.
    convenience init<Element>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        remote: RemoteSource<Snapshot, Loading>,
        mutations: Operations
    ) where Operations: MutationSet, Operations.Snapshot == Snapshot, Snapshot == [Element] {
        self.init(
            type, name: name, invalidationKey: invalidationKey,
            local: .inMemory(), remote: remote, mutations: mutations
        )
    }

    /// Creates a paginated indexed bucket that merges pages by ID in memory.
    convenience init<ID: SendableMetatype, Item>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        remote: RemoteSource<Snapshot, Loading>
    ) where Snapshot == IdentifiedArray<ID, Item>, Operations == Never {
        self.init(type, name: name, invalidationKey: invalidationKey, local: .inMemory(), remote: remote)
    }

    /// Creates a paginated indexed bucket with named mutations.
    convenience init<ID: SendableMetatype, Item>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)? = nil,
        remote: RemoteSource<Snapshot, Loading>,
        mutations: Operations
    ) where Operations: MutationSet, Operations.Snapshot == Snapshot, Snapshot == IdentifiedArray<ID, Item> {
        self.init(
            type, name: name, invalidationKey: invalidationKey,
            local: .inMemory(), remote: remote, mutations: mutations
        )
    }
}
