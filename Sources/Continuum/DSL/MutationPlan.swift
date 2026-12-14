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

/// The outcome of a mutation that returned successfully.
public enum MutationResult: Sendable {
    /// The operation succeeded. This includes skipped edits and endpoint-only actions.
    case completed

    /// The server confirmed the edit, and writing the confirmed snapshot locally failed.
    /// The associated error is the error thrown by the writable local source.
    case completedWithPersistenceFailure(any Error)
}

/// The local edit to apply after a successful remote step.
public enum MutationApplication<Value: Sendable>: Sendable {
    /// Keep the current value without publishing or writing it.
    case noChange

    /// Apply the supplied value. For a whole snapshot, `.update(.unavailable)` clears it.
    case update(Value)
}

/// One snapshot edit, remote action, or decision to skip a mutation.
///
/// A bucket's synchronous `mutate:` handler returns one plan when the
/// operation reaches the front of the queue. Put throwing or asynchronous
/// work in the plan's closures.
public struct MutationPlan<Snapshot: Sendable>: Sendable {
    /// The successful outcome of the remote step paired with an optimistic edit.
    public enum RemoteOutcome<Value: Sendable>: Sendable {
        /// Confirms the optimistic edit that the bucket already persisted.
        case acknowledged

        /// Replaces the optimistic edit with the returned value and attempts to persist it.
        case updated(Value)
    }

    typealias Action = @MainActor @Sendable (MutationExecution<Snapshot>) async throws -> MutationResult
    let execute: Action?

    private init(_ execute: Action?) {
        self.execute = execute
    }

    /// Completes without calling a remote endpoint, publishing, writing, or
    /// superseding active reads.
    public static var noChange: Self { Self(nil) }

    /// Plans an optimistic edit of the complete published snapshot.
    ///
    /// An unloaded bucket skips `edit` and still runs any paired `remote`.
    /// A successful response is discarded on that path. Endpoint errors throw.
    ///
    /// - Parameters:
    ///   - edit: Transforms the published snapshot. Return `.unavailable` to clear it.
    ///   - remote: Confirms or replaces the edit after a successful local write.
    public static func update(
        _ edit: @escaping @MainActor @Sendable (Snapshot) throws -> Availability<Snapshot>,
        remote: (@MainActor @Sendable () async throws -> RemoteOutcome<Availability<Snapshot>>)? = nil
    ) -> Self {
        Self { execution in
            try await execution.apply({ snapshot in
                .init(snapshot: try edit(snapshot), confirmed: { _, response in response })
            }, remote: remote)
        }
    }

    /// Plans an optimistic edit of an entry in the published snapshot.
    ///
    /// A missing snapshot or entry skips `edit` and still runs any paired
    /// `remote`. A successful response is discarded on that path. Endpoint errors throw.
    ///
    /// - Parameters:
    ///   - id: The identifier of the entry to edit.
    ///   - edit: Replaces the existing entry.
    ///   - remote: Confirms or replaces the edit after a successful local write.
    public static func update<ID, Item>(
        id: ID,
        _ edit: @escaping @MainActor @Sendable (Item) throws -> Item,
        remote: (@MainActor @Sendable () async throws -> RemoteOutcome<Item>)? = nil
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        Self { execution in
            try await execution.apply({ snapshot in
                guard let value = snapshot[id: id] else { return nil }
                let updated = try edit(value)
                let optimisticID = updated[keyPath: snapshot.id]
                return .init(snapshot: .available(snapshot.replacing(id, with: updated))) { stored, confirmed in
                    stored.map { $0.replacing(optimisticID, with: confirmed) }
                }
            }, remote: remote)
        }
    }

    /// Plans an endpoint-only action that also runs while the bucket is unloaded.
    /// - Parameter operation: The service work to run when the bucket executes the plan.
    public static func remote(
        _ operation: @escaping @MainActor @Sendable () async throws -> Void
    ) -> Self {
        Self { execution in
            try await execution.runRemote(operation)
            return .completed
        }
    }

    /// Runs the endpoint first and applies its response if a published snapshot is available.
    ///
    /// - Parameters:
    ///   - operation: The service work, including while the bucket is unloaded.
    ///   - apply: Combines the published snapshot with the response. Return
    ///     `.noChange` to skip the edit or `.update(.unavailable)` to clear the snapshot.
    public static func remote<Response>(
        _ operation: @escaping @MainActor @Sendable () async throws -> Response,
        apply: @escaping @MainActor @Sendable (Snapshot, Response) -> MutationApplication<Availability<Snapshot>>
    ) -> Self {
        Self { execution in
            let response = try await execution.runRemote(operation)
            await execution.beforeEdit()
            guard execution.ownsState(), case .available(let snapshot) = execution.read(),
                  case .update(let updated) = apply(snapshot, response) else { return .completed }
            return try await execution.publishConfirmation(.confirmed(updated))
        }
    }

    /// Runs the endpoint first and applies its response if the entry is published.
    ///
    /// - Parameters:
    ///   - id: The identifier of the entry to edit.
    ///   - operation: The service work, including when the entry is unavailable.
    ///   - apply: Combines the entry with the response. Return `.noChange`
    ///     to skip the edit. A replacement entry can have a different ID.
    public static func remote<ID, Item, Response>(
        id: ID,
        _ operation: @escaping @MainActor @Sendable () async throws -> Response,
        apply: @escaping @MainActor @Sendable (Item, Response) -> MutationApplication<Item>
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        remote(operation) { snapshot, response in
            guard let value = snapshot[id: id],
                  case .update(let updated) = apply(value, response) else { return .noChange }
            return .update(.available(snapshot.replacing(id, with: updated)))
        }
    }
}

@MainActor
struct MutationExecution<Snapshot: Sendable> {
    enum Publication {
        case optimistic(Availability<Snapshot>)
        case confirmed(Availability<Snapshot>)
        case acknowledged
    }

    struct Edit<Response> {
        let snapshot: Availability<Snapshot>
        let confirmed: (Availability<Snapshot>, Response) -> Availability<Snapshot>
    }

    let read: () -> Availability<Snapshot>
    let beforeEdit: () async -> Void
    let ownsState: () -> Bool
    let publish: (Publication) async throws -> Void
    let remoteStarted: () -> Void

    func apply<Response>(
        _ prepare: (Snapshot) throws -> Edit<Response>?,
        remote: (@MainActor () async throws -> MutationPlan<Snapshot>.RemoteOutcome<Response>)?
    ) async throws -> MutationResult {
        await beforeEdit()
        try requireOwnership()
        let edit: Edit<Response>?
        switch read() {
        case .available(let snapshot): edit = try prepare(snapshot)
        case .unavailable: edit = nil
        }
        if let edit {
            try await publish(.optimistic(edit.snapshot))
            try requireOwnership()
        }
        guard let remote else { return .completed }
        let outcome = try await runRemote(remote)
        // Reset revokes the snapshot edit while the endpoint's outcome still belongs to its caller.
        guard ownsState(), let edit else {
            try Task.checkCancellation()
            return .completed
        }
        switch outcome {
        case .acknowledged:
            return try await publishConfirmation(.acknowledged)
        case .updated(let response):
            return try await publishConfirmation(.confirmed(edit.confirmed(read(), response)))
        }
    }

    func publishConfirmation(_ publication: Publication) async throws -> MutationResult {
        do {
            try await publish(publication)
            return .completed
        } catch {
            try Task.checkCancellation()
            guard ownsState() else { return .completed }
            // A store can cancel its own write after the endpoint succeeded.
            // Only cancellation of this task cancels the caller's operation.
            return .completedWithPersistenceFailure(error)
        }
    }

    func runRemote<Response>(_ remote: @MainActor () async throws -> Response) async throws -> Response {
        try requireOwnership()
        remoteStarted()
        return try await remote()
    }

    private func requireOwnership() throws {
        try Task.checkCancellation()
        guard ownsState() else { throw CancellationError() }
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
