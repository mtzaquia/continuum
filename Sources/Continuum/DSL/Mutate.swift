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
public struct Mutate<Operation: Sendable, Space: ContinuumKeySpace>: Sendable {
    let plan: @MainActor @Sendable (Operation) -> MutationPlan<Space>

    /// Creates a handler that returns one mutation for the bucket to execute.
    ///
    /// The handler runs synchronously in the mutation queue. Put asynchronous
    /// or throwing work in the returned plan's closures.
    /// - Parameter plan: A closure that maps the submitted operation to a mutation plan.
    public init(
        _ plan: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Space>
    ) {
        self.plan = plan
    }
}

/// A mutation closure accepted by a bucket without a custom operation type.
public typealias MutationAction<Space: ContinuumKeySpace> =
    @MainActor @Sendable (Mutation<Space>) async throws -> Void

/// A snapshot edit, remote action, or decision to skip the mutation.
///
/// Return a plan from a ``Mutate`` handler. The bucket executes it in the
/// mutation queue after the handler returns.
public struct MutationPlan<Space: ContinuumKeySpace>: Sendable {
    let execute: MutationAction<Space>?

    fileprivate init(_ execute: MutationAction<Space>?) {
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
        _ edit: @escaping @MainActor @Sendable (Space.Snapshot) throws -> Availability<Space.Snapshot>,
        remote: (@MainActor @Sendable () async throws -> Mutation<Space>.RemoteOutcome<Availability<Space.Snapshot>>)? = nil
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
    public static func update<ID, Value>(
        id: ID,
        _ edit: @escaping @MainActor @Sendable (Value) throws -> Value,
        remote: (@MainActor @Sendable () async throws -> Mutation<Space>.RemoteOutcome<Value>)? = nil
    ) -> Self where Space == IndexedKey<ID, Value> {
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
        apply: @escaping @MainActor @Sendable (Space.Snapshot, Response) -> MutationApplication<Availability<Space.Snapshot>>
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
    public static func remote<ID, Value, Response>(
        id: ID,
        _ operation: @escaping @MainActor @Sendable () async throws -> Response,
        apply: @escaping @MainActor @Sendable (Value, Response) -> MutationApplication<Value>
    ) -> Self where Space == IndexedKey<ID, Value> {
        Self { mutation in
            try await mutation.applyRemote(id: id, operation, apply: apply)
        }
    }
}

/// Edits the snapshot owned by a running bucket mutation.
@MainActor
public final class Mutation<Space: ContinuumKeySpace> {
    /// The successful outcome of the remote step paired with an optimistic edit.
    public enum RemoteOutcome<Value: Sendable>: Sendable {
        /// Confirms the optimistic edit that the bucket already persisted.
        case acknowledged

        /// Replaces the optimistic edit with the returned value and attempts to persist it.
        case updated(Value)
    }

    enum Publication {
        case optimistic(Availability<Space.Snapshot>)
        case confirmed(Availability<Space.Snapshot>)
        case acknowledged
    }

    private struct Edit<Response> {
        let snapshot: Availability<Space.Snapshot>
        let confirmed: (Response) -> Availability<Space.Snapshot>
    }

    private let keySpace: Space
    private let read: () -> Availability<Space.Snapshot>
    private let ownsState: () -> Bool
    private let publish: (Publication) async throws -> Void
    private let remoteStarted: () -> Void
    private var isActive = true
    private var isUpdating = false
    private(set) var result: MutationResult = .completed

    init(
        keySpace: Space,
        read: @escaping () -> Availability<Space.Snapshot>,
        ownsState: @escaping () -> Bool,
        publish: @escaping (Publication) async throws -> Void,
        remoteStarted: @escaping () -> Void
    ) {
        self.keySpace = keySpace
        self.read = read
        self.ownsState = ownsState
        self.publish = publish
        self.remoteStarted = remoteStarted
    }

    /// The complete snapshot, while the mutation owns it.
    public var snapshot: Availability<Space.Snapshot> { isActive && ownsState() ? read() : .unavailable }

    /// Edits the published snapshot and optionally runs a remote step.
    ///
    /// Return `.unavailable` from the edit to clear the snapshot. An empty collection
    /// remains loaded. A successful optimistic write is followed by `remote`,
    /// if supplied. Return `.acknowledged` to keep the write or `.updated` to
    /// replace it with the server's value.
    ///
    /// An unloaded bucket skips `edit` and still runs any paired `remote`.
    /// A successful response is discarded on that path. Endpoint errors throw.
    public func update(
        _ edit: (Space.Snapshot) throws -> Availability<Space.Snapshot>,
        remote: (@MainActor () async throws -> RemoteOutcome<Availability<Space.Snapshot>>)? = nil
    ) async throws {
        try await apply({ snapshot in
            guard case .available(let snapshot) = snapshot else { return nil }
            return Edit(snapshot: try edit(snapshot), confirmed: { $0 })
        }, remote: remote)
    }

    /// Edits an entry in the published snapshot and optionally runs a remote step.
    ///
    /// A successful optimistic write is followed by `remote`, if supplied.
    /// Return `.acknowledged` to keep the write or `.updated` to replace it
    /// with the server's entry, including a changed index.
    ///
    /// A missing snapshot or entry skips `edit` and still runs any paired
    /// `remote`. A successful response is discarded on that path. Endpoint errors throw.
    public func update<ID, Value>(
        id: ID,
        _ edit: (Value) throws -> Value,
        remote: (@MainActor () async throws -> RemoteOutcome<Value>)? = nil
    ) async throws where Space == IndexedKey<ID, Value> {
        try await apply({ snapshot in
            guard case .available(let snapshot) = snapshot,
                  case .available(let value) = keySpace.value(for: id, in: snapshot) else { return nil }
            let updated = try edit(value)
            let optimistic = keySpace.replacing(id, with: updated, in: snapshot)
            let optimisticID = keySpace.input(for: updated)
            return Edit(snapshot: .available(optimistic), confirmed: { confirmed in
                .available(self.keySpace.replacing(optimisticID, with: confirmed, in: optimistic))
            })
        }, remote: remote)
    }

    private func apply<Response>(
        _ prepare: (Availability<Space.Snapshot>) throws -> Edit<Response>?,
        remote: (@MainActor () async throws -> RemoteOutcome<Response>)?
    ) async throws {
        try requireActive()
        guard !isUpdating else { throw ContinuumError.concurrentMutationEdit }
        isUpdating = true
        defer { isUpdating = false }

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
            try await publishConfirmation(.confirmed(edit.confirmed(response)))
        }
    }

    fileprivate func applyRemote<Response>(
        _ remote: @MainActor () async throws -> Response,
        apply: (Space.Snapshot, Response) -> MutationApplication<Availability<Space.Snapshot>>
    ) async throws {
        let response = try await runRemote(remote)
        guard isActive, ownsState(), case .available(let snapshot) = read(),
              case .update(let updated) = apply(snapshot, response) else { return }
        try await publishConfirmation(.confirmed(updated))
    }

    fileprivate func applyRemote<ID, Value, Response>(
        id: ID,
        _ remote: @MainActor () async throws -> Response,
        apply: (Value, Response) -> MutationApplication<Value>
    ) async throws where Space == IndexedKey<ID, Value> {
        try await applyRemote(remote) { snapshot, response in
            guard case .available(let value) = keySpace.value(for: id, in: snapshot),
                  case .update(let updated) = apply(value, response) else { return .noChange }
            return .update(.available(keySpace.replacing(id, with: updated, in: snapshot)))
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
