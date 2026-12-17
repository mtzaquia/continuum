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
///     let create: Mutation<Draft, Post.ID>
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

/// How to reconcile an optimistic edit after the endpoint succeeds.
public enum MutationConfirmation<Value: Sendable>: Sendable {
    /// Keep the edit that the bucket already persisted.
    case acknowledged

    /// Publish the confirmed value and attempt to persist it.
    case updated(Value)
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

    /// Returns the endpoint response and applies it if the snapshot is available.
    @MainActor
    public static func remote(
        _ operation: @escaping @MainActor @Sendable (Input) async throws -> Output,
        apply: @escaping @MainActor @Sendable (Snapshot, Output) -> MutationApplication<Availability<Snapshot>>
    ) -> Self {
        remote(returning: \.self, operation, apply: apply)
    }

    /// Returns part of the response while using the full response for the edit.
    ///
    /// - Parameters:
    ///   - output: The field returned even when the local edit is skipped or fails to save.
    ///   - operation: The endpoint to run, including while the bucket is unloaded.
    ///   - apply: Combines the published snapshot and response. Return `.noChange`
    ///     to skip publication and storage or `.update(.unavailable)` to clear it.
    @MainActor
    public static func remote<Response: Sendable>(
        returning output: KeyPath<Response, Output>,
        _ operation: @escaping @MainActor @Sendable (Input) async throws -> Response,
        apply: @escaping @MainActor @Sendable (Snapshot, Response) -> MutationApplication<Availability<Snapshot>>
    ) -> Self {
        remote(returning: output, operation) { snapshot, _, response in apply(snapshot, response) }
    }

    /// Applies the response to the entry identified by the input and returns the response.
    /// The endpoint still runs if the entry is missing.
    @MainActor
    public static func remote<ID, Item>(
        id: KeyPath<Input, ID>,
        _ operation: @escaping @MainActor @Sendable (Input) async throws -> Output,
        apply: @escaping @MainActor @Sendable (Item, Output) -> MutationApplication<Item>
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        remote(id: id, returning: \.self, operation, apply: apply)
    }

    /// Returns a response field and updates the matching entry if it is published.
    /// A replacement entry may have a different ID.
    @MainActor
    public static func remote<ID, Item, Response: Sendable>(
        id: KeyPath<Input, ID>,
        returning output: KeyPath<Response, Output>,
        _ operation: @escaping @MainActor @Sendable (Input) async throws -> Response,
        apply: @escaping @MainActor @Sendable (Item, Response) -> MutationApplication<Item>
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        remote(returning: output, operation) { snapshot, input, response in
            let key = input[keyPath: id]
            guard let value = snapshot[id: key],
                  case .update(let updated) = apply(value, response) else { return .noChange }
            return .update(.available(snapshot.replacing(key, with: updated)))
        }
    }

    @MainActor
    private static func remote<Response: Sendable>(
        returning output: KeyPath<Response, Output>,
        _ operation: @escaping @MainActor @Sendable (Input) async throws -> Response,
        apply: @escaping @MainActor @Sendable (Snapshot, Input, Response) -> MutationApplication<Availability<Snapshot>>
    ) -> Self {
        Self { execution, input in
            let response = try await execution.runRemote { try await operation(input) }
            let value = response[keyPath: output]
            await execution.beforeEdit()
            guard execution.ownsState(), case .available(let snapshot) = execution.read(),
                  case .update(let updated) = apply(snapshot, input, response) else { return (value, nil) }
            return (value, try await execution.publishConfirmation(.confirmed(updated)))
        }
    }
}

public extension MutationDefinition where Output == Void {
    /// Completes in queue order without editing the snapshot or calling an endpoint.
    static var noChange: Self { Self { _, _ in ((), nil) } }

    /// Edits the published snapshot and writes it before running any paired endpoint.
    ///
    /// An unloaded bucket skips the edit but still calls the endpoint. A thrown
    /// endpoint error rolls back an unconfirmed edit while the bucket owns it.
    ///
    /// - Parameters:
    ///   - edit: Transforms the current snapshot and input. Return `.unavailable` to clear it.
    ///   - remote: Confirms or replaces the edit on success.
    static func update(
        _ edit: @escaping @MainActor @Sendable (Snapshot, Input) throws -> Availability<Snapshot>,
        remote: (@MainActor @Sendable (Input) async throws -> MutationConfirmation<Availability<Snapshot>>)? = nil
    ) -> Self {
        Self { execution, input in
            let error = try await execution.apply(input, prepare: { snapshot in
                .init(snapshot: try edit(snapshot, input), confirmed: { _, response in response })
            }, remote: remote)
            return ((), error)
        }
    }

    /// Edits one entry by an ID taken from the input. Use `\.self` when the input is the ID.
    /// A missing snapshot or entry skips the edit but still runs any paired endpoint.
    @MainActor
    static func update<ID, Item>(
        id: KeyPath<Input, ID>,
        _ edit: @escaping @MainActor @Sendable (Item, Input) throws -> Item,
        remote: (@MainActor @Sendable (Input) async throws -> MutationConfirmation<Item>)? = nil
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        Self { execution, input in
            let key = input[keyPath: id]
            let error = try await execution.apply(input, prepare: { snapshot in
                guard let value = snapshot[id: key] else { return nil }
                let updated = try edit(value, input)
                let optimisticID = updated[keyPath: snapshot.id]
                return .init(snapshot: .available(snapshot.replacing(key, with: updated))) { stored, confirmed in
                    stored.map { $0.replacing(optimisticID, with: confirmed) }
                }
            }, remote: remote)
            return ((), error)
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
