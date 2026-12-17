import Continuum
import Testing

struct TestEdits<Snapshot: Sendable, Input: Sendable>: MutationSet {
    let edit: Mutation<Input, Void>
}

struct RemoteEdits<Snapshot: Sendable, Input: Sendable, Output: Sendable>: RemoteMutationSet {
    let edit: Mutation<Input, Output>
}

struct SaveAndRemove<Snapshot: Sendable>: RemoteMutationSet {
    let save: Mutation<Void, Void>
    let remove: Mutation<Void, Void>
}

struct ValueEdits<Snapshot: Sendable>: MutationSet {
    let write: Mutation<Availability<Snapshot>, Void> = .update { _, value in value }
}

struct Replacement<Snapshot: Sendable>: MutationSet {
    let replace: Mutation<Snapshot, Void> = .update { _, value in .available(value) }
}

struct ItemEdits<ID: Hashable & Sendable, Item: Sendable>: MutationSet {
    typealias Snapshot = IdentifiedArray<ID, Item>

    let put: Mutation<Item, Void> = .update { items, item in
        var items = items
        items.updateOrAppend(item)
        return .available(items)
    }
    let delete: Mutation<ID, Void> = .update { items, id in
        var items = items
        items.remove(id: id)
        return .available(items)
    }
}

extension RemoteSource where Kind == LoadingKind.Remote {
    static var unexpectedRefresh: Self {
        .snapshot {
            Issue.record("An optimistic edit should not reload the bucket")
            throw CancellationError()
        }
    }
}
