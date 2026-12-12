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

/// Handles the typed operations submitted to a bucket's `mutate(_:)` method.
///
/// `Snapshot` is the value for a ``ValueBucket`` and an `IdentifiedArray<ID, Item>`
/// for an ``IndexedBucket``. The bucket infers it when you pass the handler inline.
public struct Mutate<Operation: Sendable, Snapshot: Sendable>: Sendable {
    let plan: @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>

    /// Creates a handler that returns one mutation for the bucket to execute.
    ///
    /// The handler runs synchronously in the mutation queue. Put asynchronous
    /// or throwing work in the returned plan's closures.
    /// - Parameter plan: A closure that maps the submitted operation to a mutation plan.
    public init(
        _ plan: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>
    ) {
        self.plan = plan
    }
}

extension Mutate where Operation == MutationAction<Snapshot> {
    static var direct: Self { Self { MutationPlan($0) } }
}

/// A mutation closure accepted by a bucket without a custom operation type.
public typealias MutationAction<Snapshot: Sendable> =
    @MainActor @Sendable (Mutation<Snapshot>) async throws -> Void

/// A snapshot edit, remote action, or decision to skip the mutation.
///
/// Return a plan from a ``Mutate`` handler. The bucket executes it in the
/// mutation queue after the handler returns.
public struct MutationPlan<Snapshot: Sendable>: Sendable {
    let execute: MutationAction<Snapshot>?

    fileprivate init(_ execute: MutationAction<Snapshot>?) {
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
        remote: (@MainActor @Sendable () async throws -> Mutation<Snapshot>.RemoteOutcome<Availability<Snapshot>>)? = nil
    ) -> Self {
        Self { mutation in try await mutation.update(edit, remote: remote) }
    }

    /// Plans an optimistic edit of an entry in the published snapshot.
    ///
    /// A missing snapshot or entry skips `edit` and still runs any paired
    /// `remote`. A successful response is discarded on that path. Endpoint errors throw.
    ///
    /// - Parameters:
    ///   - id: The index of the entry to edit.
    ///   - edit: Replaces the existing entry.
    ///   - remote: Confirms or replaces the edit after a successful local write.
    public static func update<ID, Item>(
        id: ID,
        _ edit: @escaping @MainActor @Sendable (Item) throws -> Item,
        remote: (@MainActor @Sendable () async throws -> Mutation<Snapshot>.RemoteOutcome<Item>)? = nil
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        Self { mutation in try await mutation.update(id: id, edit, remote: remote) }
    }

    /// Plans an endpoint-only action that also runs while the bucket is unloaded.
    /// - Parameter operation: The service work to run when the bucket executes the plan.
    public static func remote(
        _ operation: @escaping @MainActor @Sendable () async throws -> Void
    ) -> Self {
        Self { mutation in try await mutation.runRemote(operation) }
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
        Self { mutation in try await mutation.applyRemote(operation, apply: apply) }
    }

    /// Runs the endpoint first and applies its response if the entry is published.
    ///
    /// - Parameters:
    ///   - id: The index of the entry to edit.
    ///   - operation: The service work, including when the entry is unavailable.
    ///   - apply: Combines the entry with the response. Return `.noChange`
    ///     to skip the edit. A replacement entry can have a different index.
    public static func remote<ID, Item, Response>(
        id: ID,
        _ operation: @escaping @MainActor @Sendable () async throws -> Response,
        apply: @escaping @MainActor @Sendable (Item, Response) -> MutationApplication<Item>
    ) -> Self where Snapshot == IdentifiedArray<ID, Item> {
        Self { mutation in
            try await mutation.applyRemote(id: id, operation, apply: apply)
        }
    }
}

/// Edits the snapshot owned by a running bucket mutation.
@MainActor
public final class Mutation<Snapshot: Sendable> {
    /// The successful outcome of the remote step paired with an optimistic edit.
    public enum RemoteOutcome<Value: Sendable>: Sendable {
        /// Confirms the optimistic edit that the bucket already persisted.
        case acknowledged

        /// Replaces the optimistic edit with the returned value and attempts to persist it.
        case updated(Value)
    }

    enum Publication {
        case optimistic(Availability<Snapshot>)
        case confirmed(Availability<Snapshot>)
        case acknowledged
    }

    private struct Edit<Response> {
        let snapshot: Availability<Snapshot>
        let confirmed: (Availability<Snapshot>, Response) -> Availability<Snapshot>
    }

    private let read: () -> Availability<Snapshot>
    private let beforeEdit: () async -> Void
    private let ownsState: () -> Bool
    private let publish: (Publication) async throws -> Void
    private let remoteStarted: () -> Void
    private var isActive = true
    private var isUpdating = false
    private(set) var result: MutationResult = .completed

    init(
        read: @escaping () -> Availability<Snapshot>,
        beforeEdit: @escaping () async -> Void,
        ownsState: @escaping () -> Bool,
        publish: @escaping (Publication) async throws -> Void,
        remoteStarted: @escaping () -> Void
    ) {
        self.read = read
        self.beforeEdit = beforeEdit
        self.ownsState = ownsState
        self.publish = publish
        self.remoteStarted = remoteStarted
    }

    /// The current editable snapshot, while the mutation owns it.
    ///
    /// An indexed mutation uses the same ID key path as the bucket's `items`.
    /// The bucket publishes and persists the resulting elements as an array.
    public var snapshot: Availability<Snapshot> { isActive && ownsState() ? read() : .unavailable }

    /// Edits the published snapshot and optionally runs a remote step.
    ///
    /// Return `.unavailable` from the edit to clear the snapshot. An empty collection
    /// remains loaded. A successful optimistic write publishes the local
    /// source's result before running `remote`, if supplied. Return `.acknowledged`
    /// to keep the write or `.updated` to replace it with the server's value.
    ///
    /// An unloaded bucket skips `edit` and still runs any paired `remote`.
    /// A successful response is discarded on that path. Endpoint errors throw.
    public func update(
        _ edit: (Snapshot) throws -> Availability<Snapshot>,
        remote: (@MainActor () async throws -> RemoteOutcome<Availability<Snapshot>>)? = nil
    ) async throws {
        try await apply({ snapshot in
            guard case .available(let snapshot) = snapshot else { return nil }
            return Edit(snapshot: try edit(snapshot), confirmed: { _, response in response })
        }, remote: remote)
    }

    /// Edits an entry in the published snapshot and optionally runs a remote step.
    ///
    /// A successful optimistic write publishes the local source's result before
    /// running `remote`, if supplied. Confirmation updates the entry in that result.
    /// Return `.acknowledged` to keep the write or `.updated` to replace it
    /// with the server's entry, including a changed index.
    ///
    /// A missing snapshot or entry skips `edit` and still runs any paired
    /// `remote`. A successful response is discarded on that path. Endpoint errors throw.
    public func update<ID, Item>(
        id: ID,
        _ edit: (Item) throws -> Item,
        remote: (@MainActor () async throws -> RemoteOutcome<Item>)? = nil
    ) async throws where Snapshot == IdentifiedArray<ID, Item> {
        try await apply({ snapshot in
            guard case .available(let snapshot) = snapshot,
                  let value = snapshot[id: id] else { return nil }
            let updated = try edit(value)
            let optimistic = snapshot.replacing(id, with: updated)
            let optimisticID = updated[keyPath: snapshot.id]
            return Edit(snapshot: .available(optimistic), confirmed: { stored, confirmed in
                stored.map { $0.replacing(optimisticID, with: confirmed) }
            })
        }, remote: remote)
    }

    private func apply<Response>(
        _ prepare: (Availability<Snapshot>) throws -> Edit<Response>?,
        remote: (@MainActor () async throws -> RemoteOutcome<Response>)?
    ) async throws {
        try requireActive()
        guard !isUpdating else { throw ContinuumError.concurrentMutationEdit }
        isUpdating = true
        defer { isUpdating = false }

        await beforeEdit()
        try requireActive()
        let edit = try prepare(read())
        if let edit {
            try await publish(.optimistic(edit.snapshot))
            result = .completed
            try requireActive()
        }
        guard let remote else { return }
        let outcome = try await runRemote(remote)
        // Reset revokes the snapshot edit while the endpoint's outcome still belongs to its caller.
        guard isActive, ownsState(), let edit else {
            try Task.checkCancellation()
            return
        }
        switch outcome {
        case .acknowledged:
            try await publishConfirmation(.acknowledged)
        case .updated(let response):
            try await publishConfirmation(.confirmed(edit.confirmed(read(), response)))
        }
    }

    fileprivate func applyRemote<Response>(
        _ remote: @MainActor () async throws -> Response,
        apply: (Snapshot, Response) -> MutationApplication<Availability<Snapshot>>
    ) async throws {
        let response = try await runRemote(remote)
        await beforeEdit()
        guard isActive, ownsState(), case .available(let snapshot) = read(),
              case .update(let updated) = apply(snapshot, response) else { return }
        try await publishConfirmation(.confirmed(updated))
    }

    fileprivate func applyRemote<ID, Item, Response>(
        id: ID,
        _ remote: @MainActor () async throws -> Response,
        apply: (Item, Response) -> MutationApplication<Item>
    ) async throws where Snapshot == IdentifiedArray<ID, Item> {
        try await applyRemote(remote) { snapshot, response in
            guard let value = snapshot[id: id],
                  case .update(let updated) = apply(value, response) else { return .noChange }
            return .update(.available(snapshot.replacing(id, with: updated)))
        }
    }

    private func publishConfirmation(_ publication: Publication) async throws {
        do {
            try await publish(publication)
        } catch {
            try Task.checkCancellation()
            if ownsState() {
                if error is CancellationError { throw error }
                result = .completedWithPersistenceFailure(error)
            }
        }
    }

    fileprivate func runRemote<Response>(_ remote: @MainActor () async throws -> Response) async throws -> Response {
        try requireActive()
        remoteStarted()
        return try await remote()
    }

    private func requireActive() throws {
        try Task.checkCancellation()
        guard isActive, ownsState() else { throw CancellationError() }
    }

    func finish() throws {
        invalidate()
        guard !isUpdating else { throw ContinuumError.concurrentMutationEdit }
    }

    func invalidate() { isActive = false }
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
