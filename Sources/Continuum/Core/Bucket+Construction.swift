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

// Keep the read-only overloads separate. A default closure cannot infer
// Operation == Never while its result also depends on the snapshot type.
public extension Bucket {
    private static func noMutation(_ operation: Never) -> MutationPlan<Snapshot> { operation }

    /// Creates a local bucket. The optional name labels errors and diagnostics.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        local: LocalSource<Snapshot> = .inMemory()
    ) where Remote == RemoteKind.None, Operation == Never {
        self.init(type, name: name, local: local, mutate: Self.noMutation)
    }

    /// Creates a local bucket with a typed mutation handler.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        local: LocalSource<Snapshot> = .inMemory(),
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>
    ) where Remote == RemoteKind.None {
        self.init(name: name, storage: local, mutate: mutate)
    }

    /// Creates a bucket with a whole-snapshot remote source.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        local: LocalSource<Snapshot> = .inMemory(),
        remote: RemoteSource<Snapshot, Remote>
    ) where Remote == RemoteKind.Snapshot, Operation == Never {
        self.init(type, name: name, local: local, remote: remote, mutate: Self.noMutation)
    }

    /// Creates a bucket with a whole-snapshot remote and a typed mutation handler.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        local: LocalSource<Snapshot> = .inMemory(),
        remote: RemoteSource<Snapshot, Remote>,
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>
    ) where Remote == RemoteKind.Snapshot {
        self.init(name: name, storage: local, remote: remote.loader, mutate: mutate)
    }
}

public extension Bucket where Remote == RemoteKind.Paginated {
    /// Creates a paginated bucket with a custom store or a nested collection.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        local: PaginatedLocalSource<Snapshot>,
        remote: RemoteSource<Snapshot, Remote>
    ) where Operation == Never {
        self.init(type, name: name, local: local, remote: remote, mutate: Self.noMutation)
    }

    /// Creates a paginated bucket with a typed mutation handler.
    ///
    /// Use `.inMemory(appending:)` for a nested collection or `.read { … } write: { … }`
    /// for a store that applies each page itself.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        local: PaginatedLocalSource<Snapshot>,
        remote: RemoteSource<Snapshot, Remote>,
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>
    ) {
        self.init(name: name, storage: local.base, remote: remote.loader, mutate: mutate)
    }

    /// Creates a paginated array bucket that appends every element in memory.
    convenience init<Element>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        remote: RemoteSource<Snapshot, Remote>
    ) where Snapshot == [Element], Operation == Never {
        self.init(type, name: name, local: .inMemory(), remote: remote)
    }

    /// Creates a paginated array bucket with a typed mutation handler.
    convenience init<Element>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        remote: RemoteSource<Snapshot, Remote>,
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>
    ) where Snapshot == [Element] {
        self.init(type, name: name, local: .inMemory(), remote: remote, mutate: mutate)
    }

    /// Creates a paginated indexed bucket that merges pages by ID in memory.
    convenience init<ID: SendableMetatype, Item>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        remote: RemoteSource<Snapshot, Remote>
    ) where Snapshot == IdentifiedArray<ID, Item>, Operation == Never {
        self.init(type, name: name, local: .inMemory(), remote: remote)
    }

    /// Creates a paginated indexed bucket with a typed mutation handler.
    convenience init<ID: SendableMetatype, Item>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        remote: RemoteSource<Snapshot, Remote>,
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>
    ) where Snapshot == IdentifiedArray<ID, Item> {
        self.init(type, name: name, local: .inMemory(), remote: remote, mutate: mutate)
    }
}
