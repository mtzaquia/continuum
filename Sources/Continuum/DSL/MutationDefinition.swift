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

import IdentifiedCollections

/// The named edits supported by a bucket with a particular snapshot.
///
/// Use this protocol for local edits on any bucket. Choose ``RemoteMutationSet``
/// if a declaration needs an endpoint, including an optimistic confirmation.
///
/// Declare mutations as stored `let` properties. Avoid adding computed mutations
/// in extensions. Key-path lookup checks the type, so those properties would
/// also be callable even though the bucket owner never supplied them.
///
/// ```swift
/// struct DraftMutations: MutationSet {
///     typealias Snapshot = IdentifiedArrayOf<Post>
///     let delete: Mutation<Post.ID, Void>
/// }
/// ```
public protocol MutationSet: Sendable {
    /// The complete value that these edits can change.
    associatedtype Snapshot: Sendable

    /// The minimum loading capability. Use ``RemoteMutationSet`` to require a remote source.
    associatedtype Requirement: BucketLoadingKind = LoadingKind.Local
}

/// A set that can call endpoints as well as perform local edits.
///
/// Supply this set only to buckets with a remote snapshot or remote page provider.
/// Use `.remote` to refresh after success or `.update` with `remote:` to confirm
/// an optimistic edit without a refresh.
///
/// ```swift
/// struct PostMutations: RemoteMutationSet {
///     typealias Snapshot = IdentifiedArrayOf<Post>
///     let create: Mutation<Draft, Post>
/// }
/// ```
public protocol RemoteMutationSet: MutationSet where Requirement == LoadingKind.Remote {}

public extension MutationSet {
    /// A declaration for this set's snapshot. Use `Void` for no input or output.
    typealias Mutation<Input: Sendable, Output: Sendable> = MutationDefinition<Self, Input, Output>
}

/// The endpoint's decision about an optimistic edit and the output for its caller.
///
/// For indexed edits, `Value` is the entry. For whole snapshots it is
/// `Availability<Snapshot>`. The declared mutation determines `Output`.
/// If saving a replacement fails, the call still returns its output. The
/// bucket keeps the confirmation visible and marks itself stale for the next load.
public struct MutationConfirmation<Value: Sendable, Output: Sendable>: Sendable {
    // Only acknowledgement omits the replacement. An explicit clear is .some(.unavailable).
    let replacement: Value?
    let output: Output

    /// Publish the confirmed value and return a separate output, such as the created ID.
    /// A mutation declaring `Void` can omit the output to discard the payload.
    public static func updated(_ value: Value, returning output: Output = ()) -> Self {
        Self(replacement: .some(value), output: output)
    }
}

public extension MutationConfirmation where Output == Value {
    /// Publish the confirmed value and return that same value to the caller.
    static func updated(_ value: Value) -> Self {
        .updated(value, returning: value)
    }
}

public extension MutationConfirmation where Output == Void {
    /// Keep the persisted optimistic edit without writing a replacement.
    static var acknowledged: Self { Self(replacement: nil, output: ()) }
}

/// A reusable description of one operation. A bucket supplies the snapshot
/// and serializes calls through its own queue. See ``MutationSet``.
public struct MutationDefinition<Operations: MutationSet, Input: Sendable, Output: Sendable>: Sendable {
    /// The snapshot shared by all operations in this set.
    public typealias Snapshot = Operations.Snapshot

    let execute: @MainActor @Sendable (MutationExecution<Snapshot>, Input) async throws -> Output
}

public extension MutationDefinition where Operations: RemoteMutationSet {
    /// Runs the endpoint, then awaits a fresh remote snapshot, starting at page one for feeds.
    ///
    /// An endpoint failure throws and skips the refresh. A refresh failure leaves
    /// the endpoint output intact and publishes the load error on the bucket.
    /// The bucket stays stale so the next automatic load retries the refresh only.
    /// Reset can revoke the refresh without discarding the endpoint output.
    /// A cancelled caller waits for an ongoing refresh before receiving cancellation.
    ///
    /// - Parameter operation: The endpoint to call with the mutation input, even
    ///   when the bucket has no published snapshot.
    static func remote(
        _ operation: @escaping @MainActor @Sendable (Input) async throws -> Output
    ) -> Self {
        Self { execution, input in
            let output = try await execution.runRemote { try await operation(input) }
            await execution.reload()
            return output
        }
    }

    /// Runs an operation that another source applies, without editing or reloading this one.
    ///
    /// Use it when the operation is another bucket's mutation, which already
    /// edits or reloads the snapshot it owns. A ``MappedSource`` calls its
    /// upstream's mutations this way. A failure throws to the caller.
    ///
    /// - Parameter operation: The call to make with the mutation input, even
    ///   when the bucket has no published snapshot.
    static func forward(
        _ operation: @escaping @MainActor @Sendable (Input) async throws -> Output
    ) -> Self {
        Self { execution, input in
            try await execution.runRemote { try await operation(input) }
        }
    }

    /// Writes an optimistic snapshot and uses the endpoint confirmation without reloading.
    ///
    /// An unloaded bucket skips the edit but still calls the endpoint and returns
    /// its output. An endpoint error rolls back an unconfirmed edit the bucket owns.
    ///
    /// - Parameters:
    ///   - edit: Transforms the current snapshot and input. Return `.unavailable` to clear it.
    ///   - remote: Confirms the edit and supplies the output. Use `.updated(value, returning: output)`
    ///     when the output differs from the replacement snapshot.
    static func update(
        _ edit: @escaping @MainActor @Sendable (Snapshot, Input) throws -> Availability<Snapshot>,
        remote: @escaping @MainActor @Sendable (Input) async throws -> MutationConfirmation<Availability<Snapshot>, Output>
    ) -> Self {
        Self { execution, input in
            let pending = try await execution.update { try edit($0, input) }
            return try await execution.confirm(pending) { try await remote(input) }
        }
    }

    /// Edits an entry by an ID taken from the input. Use `\.self` when the input is the ID.
    /// A missing entry skips the local edit but still runs the endpoint and returns its output.
    @MainActor
    static func update<ID, Item>(
        id: KeyPath<Input, ID>,
        _ edit: @escaping @MainActor @Sendable (Item, Input) throws -> Item,
        remote: @escaping @MainActor @Sendable (Input) async throws -> MutationConfirmation<Item, Output>
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        Self { execution, input in
            let pending = try await execution.update(id: input[keyPath: id]) { try edit($0, input) }
            return try await execution.confirm(pending) { try await remote(input) }
        }
    }
}

public extension MutationDefinition where Output == Void {
    /// Completes in queue order without editing the snapshot or calling an endpoint.
    static var noChange: Self { Self { execution, _ in execution.step(.noChange) } }

    /// Writes a local edit if the snapshot is available. Return `.unavailable` to clear it.
    static func update(
        _ edit: @escaping @MainActor @Sendable (Snapshot, Input) throws -> Availability<Snapshot>
    ) -> Self {
        Self { execution, input in
            _ = try await execution.update { try edit($0, input) }
        }
    }

    /// Writes a local edit if the entry identified by the input is available.
    @MainActor
    static func update<ID, Item>(
        id: KeyPath<Input, ID>,
        _ edit: @escaping @MainActor @Sendable (Item, Input) throws -> Item
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        Self { execution, input in
            _ = try await execution.update(id: input[keyPath: id]) { try edit($0, input) }
        }
    }
}

private extension MutationExecution {
    func update(
        _ edit: (Snapshot) throws -> Availability<Snapshot>
    ) async throws -> Edit<Availability<Snapshot>>? {
        try await apply { snapshot in
            .init(snapshot: try edit(snapshot), confirmed: { _, response in response })
        }
    }

    func update<ID, Item>(
        id: ID, _ edit: (Item) throws -> Item
    ) async throws -> Edit<Item>? where Snapshot == IdentifiedArray<ID, Item> {
        try await apply { snapshot in
            guard let value = snapshot[id: id] else { return nil }
            let updated = try edit(value)
            let optimisticID = updated[keyPath: snapshot.id]
            return .init(snapshot: .available(snapshot.replacing(id, with: updated))) { stored, confirmed in
                stored.map { $0.replacing(optimisticID, with: confirmed) }
            }
        }
    }
}

private extension IdentifiedArray {
    // When an edit changes identity, preserve the destination's position on collision.
    func replacing(_ key: ID, with item: Element) -> Self {
        guard let position = index(id: key) else { return self }
        var result = self
        let destination = item[keyPath: id]
        if destination != key, result.index(id: destination) != nil {
            result.remove(id: key)
            result[id: destination] = item
        } else {
            result[position] = item
        }
        return result
    }
}
