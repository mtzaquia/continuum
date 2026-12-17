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
/// Declare mutations as stored `let` properties. Avoid adding computed mutations
/// in extensions. Key-path lookup checks the type, so those properties would
/// also be callable even though the bucket owner never supplied them.
///
/// ```swift
/// struct PostMutations: MutationSet {
///     typealias Snapshot = IdentifiedArrayOf<Post>
///     let create: Mutation<Draft, Post>
///     let delete: Mutation<Post.ID, Void>
/// }
/// ```
public protocol MutationSet: Sendable {
    /// The complete value that these edits can change.
    associatedtype Snapshot: Sendable
}

public extension MutationSet {
    /// A declaration for this set's snapshot. Use `Void` for no input or output.
    typealias Mutation<Input: Sendable, Output: Sendable> = MutationDefinition<Snapshot, Input, Output>
}

/// The endpoint's decision about an optimistic edit and the output for its caller.
///
/// For indexed edits, `Value` is the entry. For whole snapshots it is
/// `Availability<Snapshot>`. The declared mutation determines `Output`.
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

/// The local edit to apply after a successful remote step.
public enum MutationApplication<Value: Sendable>: Sendable {
    /// Keep the current value without publishing or writing it.
    case noChange

    /// Apply the supplied value. For a whole snapshot, `.update(.unavailable)` clears it.
    case update(Value)
}

/// A reusable description of one operation. A bucket supplies the snapshot
/// and serializes calls through its own queue. See ``MutationSet``.
public struct MutationDefinition<Snapshot: Sendable, Input: Sendable, Output: Sendable>: Sendable {
    let execute: @MainActor @Sendable (MutationExecution<Snapshot>, Input) async throws -> MutationResult<Output>

    /// Runs an endpoint without editing the snapshot. Its response is the output.
    public static func remote(
        _ operation: @escaping @MainActor @Sendable (Input) async throws -> Output
    ) -> Self {
        Self { execution, input in
            (try await execution.runRemote { try await operation(input) }, nil)
        }
    }

    /// Returns the endpoint response, even if the local edit is skipped or fails to save.
    ///
    /// - Parameters:
    ///   - operation: The endpoint to run, including while the bucket is unloaded.
    ///   - apply: Receives the published snapshot, original input and full response.
    ///     Return `.noChange` to skip publication and storage or
    ///     `.update(.unavailable)` to clear the snapshot.
    public static func remote(
        _ operation: @escaping @MainActor @Sendable (Input) async throws -> Output,
        apply: @escaping @MainActor @Sendable (Snapshot, Input, Output) -> MutationApplication<Availability<Snapshot>>
    ) -> Self {
        Self { execution, input in
            let response = try await execution.runRemote { try await operation(input) }
            await execution.beforeEdit()
            guard execution.ownsState(), case .available(let snapshot) = execution.read(),
                  case .update(let updated) = apply(snapshot, input, response) else { return (response, nil) }
            return (response, try await execution.publishConfirmation(.confirmed(updated)))
        }
    }

    /// Returns the response and passes the matching entry, original input and
    /// response to `apply` if the entry is available.
    /// A replacement may change the ID. The endpoint still runs if the entry is missing.
    @MainActor
    public static func remote<ID, Item>(
        id: KeyPath<Input, ID>,
        _ operation: @escaping @MainActor @Sendable (Input) async throws -> Output,
        apply: @escaping @MainActor @Sendable (Item, Input, Output) -> MutationApplication<Item>
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        remote(operation) { snapshot, input, response in
            let key = input[keyPath: id]
            guard let value = snapshot[id: key],
                  case .update(let updated) = apply(value, input, response) else { return .noChange }
            return .update(.available(snapshot.replacing(key, with: updated)))
        }
    }
}

public extension MutationDefinition {
    /// Writes an optimistic snapshot before running the endpoint.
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
    static var noChange: Self { Self { _, _ in ((), nil) } }

    /// Writes a local edit if the snapshot is available. Return `.unavailable` to clear it.
    static func update(
        _ edit: @escaping @MainActor @Sendable (Snapshot, Input) throws -> Availability<Snapshot>
    ) -> Self {
        Self { execution, input in
            _ = try await execution.update { try edit($0, input) }
            return ((), nil)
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
            return ((), nil)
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
