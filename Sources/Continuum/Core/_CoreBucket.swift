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

import Observation

/// Shared snapshot lifecycle for ``ValueBucket`` and ``IndexedBucket``.
///
/// Construct a concrete bucket to select the snapshot and its supported operations.
@MainActor
@Observable
public class _CoreBucket<Snapshot: Sendable, Operation: Sendable, Remote: RemoteSourceKind>: Sendable {
    private typealias Fetch = RemotePageLinks<Snapshot>.Fetch

    private struct RollbackPoint {
        let value: Availability<Snapshot>
        let loadFailure: LoadFailure?
        let lastRemoteLoad: ContinuousClock.Instant?
        let pagination: RemotePageLinks<Snapshot>?
        let hasUnpersistedConfirmation: Bool
        // nil means no value captured. A stored absence is .some(.unavailable).
        var storedValue: Availability<Snapshot>?
    }

    private enum LoadFailure {
        case local(any Error)
        case remote(any Error)

        var error: any Error {
            switch self {
            case .local(let error), .remote(let error): error
            }
        }
    }

    // An automatic caller can share the read with local-only callers. Only
    // automatic callers wait for a refresh that follows or overlaps that read.
    @MainActor
    private final class LocalRead {
        let task: Task<Void, any Error>
        var automatic = false
        var refresh: RemoteLoad?

        init(task: Task<Void, any Error>) { self.task = task }

        func wait(automatic: Bool) async throws {
            if automatic { self.automatic = true }
            var result = await task.result
            if automatic, case .success = result, let refresh {
                result = await refresh.task.result
            }
            try Task.checkCancellation()
            try result.get()
        }
    }

    private enum RemoteRequest: Equatable {
        case snapshot
        case page(PageDirection)

        var direction: PageDirection? {
            if case .page(let direction) = self { return direction }
            return nil
        }

        var operation: String { direction?.operation ?? "load" }
    }

    private struct RemoteLoad {
        let request: RemoteRequest
        let operationID: String
        let task: Task<Void, any Error>
    }

    private struct QueuedMutation<Value: Sendable> {
        let kind: BucketMutationKind
        let operationID: String
        let task: Task<Value, any Error>
    }

    private let normalize: @Sendable (Snapshot) -> Snapshot
    private let snapshotCount: @Sendable (Snapshot) -> Int

    private var loadFailure: LoadFailure?

    @ObservationIgnored private var publishedValue: Availability<Snapshot> = .unavailable {
        didSet {
            snapshotDidChange()
            publicationRevision &+= 1
        }
    }
    @ObservationIgnored private var publicationRevision: UInt = 0
    @ObservationIgnored private var hasUnpersistedConfirmation = false
    private(set) var inputRevision = InputRevision()

    @ObservationIgnored
    private let remoteSource: Fetch?

    @ObservationIgnored
    private let executeMutation: @MainActor (_CoreBucket, Operation, UInt) async throws -> MutationResult

    @ObservationIgnored
    private let staleAfter: Duration?

    @ObservationIgnored
    var now: @MainActor @Sendable () -> ContinuousClock.Instant = { .now }

    @ObservationIgnored
    private var lastRemoteLoad: ContinuousClock.Instant?

    @ObservationIgnored
    private let persistence: LocalPersistenceCoordinator<Snapshot>?

    @ObservationIgnored
    private let logIdentity: BucketLogIdentity

    private var localRead: LocalRead?
    private var remoteLoad: RemoteLoad?
    private var paginationCheckpoint: RemotePageLinks<Snapshot>?

    @ObservationIgnored
    private var resetEpoch: UInt = 0

    @ObservationIgnored
    private var mutationTail: (@Sendable () async -> Void)?

    @ObservationIgnored
    private var mutationCancellations: [UInt: @Sendable () -> Void] = [:]

    @ObservationIgnored
    private var runningMutation: MutationOwner?

    @ObservationIgnored
    private var mutationIdentifier: UInt = 0

    @ObservationIgnored
    private var invalidationTask: Task<Void, Never>?

    // Specializations may discard derived state when the snapshot changes.
    func snapshotDidChange() {}

    init<Edit: Sendable>(
        editing: @escaping @MainActor (Snapshot) -> Edit,
        storing: @escaping @MainActor (Edit) -> Snapshot,
        normalize: @escaping @Sendable (Snapshot) -> Snapshot,
        count: @escaping @Sendable (Snapshot) -> Int,
        name: String?,
        local: LocalSource<Snapshot>,
        remote: RemotePageLinks<Snapshot>.Fetch?,
        mutate: Mutate<Operation, Edit>,
        staleAfter: Duration?
    ) {
        precondition(
            staleAfter.map { $0 >= .zero } ?? true,
            "staleAfter must be nonnegative."
        )
        let logIdentity = BucketLogIdentity(namespace: name ?? String(describing: Snapshot.self))
        self.normalize = normalize
        snapshotCount = count
        self.staleAfter = staleAfter
        self.logIdentity = logIdentity
        remoteSource = remote
        executeMutation = { bucket, operation, identifier in
            guard let action = mutate.plan(operation).execute else {
                try Task.checkCancellation()
                return MutationResult.completed
            }
            return try await bucket.performMutation(identifier: identifier, editing: editing, storing: storing, action)
        }
        persistence = local.access.map {
            LocalPersistenceCoordinator(access: $0, normalize: normalize, count: count, logIdentity: logIdentity)
        }
        publishedValue = local.initialValue.map(normalize)

        continuumDebug(
            .bucketConfigured(
                logIdentity,
                localSources: 1,
                writableSources: 1,
                hasRemote: remoteSource != nil,
                paginated: Remote.self is any PaginatedRemoteKind.Type,
                invalidationSignals: local.invalidationSignal == nil ? 0 : 1,
                staleAfter: staleAfter
            )
        )
        if let signal = local.invalidationSignal {
            invalidationTask = Task { [weak self] in
                await signal.observation(
                    {
                        await self?.invalidate()
                    },
                    { error in
                        self?.logInvalidationFailure(error)
                    }
                )
            }
        }
    }

    isolated deinit {
        localRead?.task.cancel()
        remoteLoad?.task.cancel()
        for cancel in mutationCancellations.values {
            cancel()
        }
        invalidationTask?.cancel()
    }

    /// Full snapshot loading progress and availability.
    public var state: LoadState {
        LoadState(isLoading: isLoading, isLoaded: isLoaded)
    }

    /// Whether a full snapshot load is active for this bucket.
    public var isLoading: Bool {
        localRead != nil || remoteLoad?.request == .snapshot
    }

    /// Whether the bucket has established a complete snapshot.
    ///
    /// A successful empty indexed snapshot sets this property to `true`.
    public var isLoaded: Bool {
        availability.isAvailable
    }

    /// The latest snapshot or page load failure, including persistence errors.
    ///
    /// Publishing a local hit clears a local read error and preserves a remote
    /// load error. A successful remote snapshot or page load clears the error.
    /// Clearing the snapshot clears the error.
    /// Mutation failures throw to the caller or appear in the mutation result.
    /// Compositions report this failure through ``Composition/error``.
    public var error: (any Error)? { loadFailure?.error }

    /// The current snapshot availability and load error.
    public var latest: Update<Snapshot> { .init(value: availability, error: error) }

    /// The snapshot availability, tracked separately from load errors.
    public private(set) var availability: Availability<Snapshot> {
        get {
            access(keyPath: \.availability)
            return publishedValue
        }
        set {
            withMutation(keyPath: \.availability) { publishedValue = newValue }
        }
    }

    /// Loads the complete snapshot using automatic source selection.
    ///
    /// Joins an active snapshot load. Otherwise reuses a fresh publication
    /// or refreshes a stale one directly from remote. Without a publication,
    /// reads the local source first and fetches remotely on a miss or when
    /// validation is due, if a remote source exists.
    ///
    /// Read ``latest`` after loading. A published local miss clears the snapshot
    /// and load error. An empty collection is a present snapshot.
    /// - Throws: A source, persistence, or cancellation error.
    public func load() async throws {
        try await loadSnapshot(using: .automatic)
    }

    private func loadSnapshot(using policy: LoadPolicy) async throws {
        try Task.checkCancellation()
        try await ContinuumLogContext.withOperation {
            continuumDebug(
                .loadRequested(
                    logIdentity,
                    policy: policy,
                    established: isLoaded
                )
            )
            switch policy {
            case .automatic:
                try await waitForMutations(waitingForCommit: remoteLoad?.request.direction != nil)
                try await loadAutomatic()
            case .local:
                try await waitForMutations(waitingForCommit: true)
                try await loadLocal(automatic: false)
            case .remote:
                try await waitForMutations(waitingForCommit: true)
                try await waitForLoad(refreshSnapshot().task)
            }
        }
    }

    func load(in context: SourceLoadContext) async {
        let policy: LoadPolicy = switch context.policy {
        case .automatic: .automatic
        case .local: .local
        case .remoteWhenAvailable: hasRemoteSource ? .remote : .local
        }
        // The bucket publishes operation failures for observers.
        try? await loadSnapshot(using: policy)
    }

    private var hasRemoteSource: Bool { remoteSource != nil }

    /// Runs an operation in this bucket's mutation queue.
    ///
    /// Edits use the published snapshot. An update with missing local input
    /// skips the edit and still runs any paired remote closure. A successful
    /// response is discarded on that path.
    ///
    /// Failures roll back unconfirmed edits while the operation owns the
    /// snapshot. Reset cancels queued mutations and revokes a running
    /// handler's ownership. Its endpoint can still finish.
    /// Active reads continue until the mutation begins its first snapshot edit.
    ///
    /// - Returns: The completion result. If the server confirmed the edit and
    ///   writing its response failed, the confirmed snapshot remains visible
    ///   while this operation owns it and the result carries the storage error.
    /// - Throws: A handler error, a persistence failure before confirmation,
    ///   or a mutation lifecycle error.
    @discardableResult
    public func mutate(_ operation: Operation) async throws -> MutationResult {
        let queued = enqueue(kind: .mutate) { [self] identifier in
            try await executeMutation(self, operation, identifier)
        }
        return try await finish(queued)
    }

    /// Runs a mutation for callers that require a `Void` return type.
    @_disfavoredOverload
    public func mutate(_ operation: Operation) async throws {
        let _: MutationResult = try await mutate(operation)
    }

    /// Clears the snapshot, load error, freshness,
    /// pagination, and writable local data.
    ///
    /// Reset differs from an established empty indexed snapshot: reset makes
    /// ``isLoaded`` false, while a loaded `[]` is a known successful snapshot.
    /// Reset waits for any local commit, then revokes ownership from earlier
    /// work and clears the publication before removing local data.
    /// On failure or cancellation, reset restores the last
    /// committed publication and load error and attempts to restore the prior
    /// stored value. This excludes any interrupted optimistic edits.
    ///
    /// - Throws: An error raised by a writable ``LocalSource``. Cancellation
    ///   and a later reset prevent superseded work from publishing.
    public func reset() async throws {
        await persistence?.waitForCommit()
        try Task.checkCancellation()
        let queued = ContinuumLogContext.withOperation {
            supersedeSourceWork(replacement: BucketMutationKind.resetLocal.rawValue)
            let previous = runningMutation?.rollback ?? currentRollbackPoint
            supersedeMutations()
            let epoch = resetEpoch
            publishMutation(.unavailable)

            return enqueue(kind: .resetLocal) { [self] _ in
                var checkpoint = previous
                do {
                    try requireReset(epoch)
                    if checkpoint.storedValue == nil {
                        // Clearing the source is still useful if its read fails.
                        checkpoint.storedValue = try? await persistence?.read()
                        try requireReset(epoch)
                    }
                    try await persistence?.persist(.unavailable)
                    try requireReset(epoch)
                    hasUnpersistedConfirmation = false
                } catch {
                    guard self.resetEpoch == epoch else { throw CancellationError() }
                    let failure: any Error = Task.isCancelled ? CancellationError() : error
                    await rollback(to: checkpoint)
                    throw failure
                }
            }
        }
        try await finish(queued)
    }
}

extension _CoreBucket: UpdateSource, LoadableSource, CompositionRevisionSource {}

public extension _CoreBucket where Remote == RemoteKind.None {
    /// Use `.local` to pick up changes made outside this bucket.
    ///
    /// - Parameter policy: Whether to reuse the publication or read local storage.
    /// - Throws: A local read or cancellation error.
    func load(using policy: LocalLoadPolicy) async throws {
        try await loadSnapshot(using: policy == .local ? .local : .automatic)
    }
}

public extension _CoreBucket where Remote: RemoteLoadingKind {
    /// Loads the complete snapshot with an explicit source policy.
    ///
    /// A local read can publish during a remote snapshot fetch. It cannot
    /// replace a page's base, a newer snapshot or an unpersisted confirmation.
    /// A forced refresh joins a snapshot fetch and supersedes a page fetch.
    /// Once the load reserves its local write, a forced refresh waits for
    /// the commit and starts a separate load.
    ///
    /// - Parameter policy: How to select and refresh the snapshot.
    /// - Throws: A source, persistence, or cancellation error.
    func load(using policy: LoadPolicy) async throws {
        try await loadSnapshot(using: policy)
    }
}

public extension _CoreBucket where Remote: PaginatedRemoteKind {
    /// The current page navigation state.
    var pagination: PaginationState<Remote> {
        PaginationState(
            loading: remoteLoad?.request.direction,
            hasNextPage: paginationCheckpoint?.next != nil,
            hasPreviousPage: paginationCheckpoint?.previous != nil
        )
    }

    /// Loads the next remote page with the source's pagination mode.
    ///
    /// Concurrent calls for the same cursor share one source operation. Page
    /// work waits for pending mutations and resets before capturing its base
    /// snapshot. A mutation or an opposite request with a destination can
    /// supersede a page fetch. Once the page is committing, they wait for
    /// its snapshot and cursors. When there is no next cursor, the current snapshot
    /// stays published.
    ///
    /// Load the initial remote page with ``load(using:)`` before calling this
    /// method. A local-only initial load does not establish a remote cursor.
    ///
    /// - Throws: ``ContinuumError/initialPageNotLoaded(namespace:)`` before an initial
    ///   remote page, or an error raised while loading or persisting
    ///   the next page.
    func loadNext() async throws {
        try await ContinuumLogContext.withOperation {
            continuumDebug(.paginationRequested(logIdentity))
            try await loadPage(.next)
        }
    }
}

public extension _CoreBucket where Remote: BidirectionalRemoteKind {
    /// Loads the previous remote page and replaces the current snapshot.
    ///
    /// When a replacing source supplies no previous cursor, the current
    /// snapshot stays published.
    /// Pending mutations, concurrent requests, and persistence follow the same
    /// rules as ``loadNext()``.
    ///
    /// - Throws: ``ContinuumError/initialPageNotLoaded(namespace:)`` before an initial
    ///   remote page, or an error raised while loading or persisting the page.
    func loadPrevious() async throws {
        try await ContinuumLogContext.withOperation {
            continuumDebug(.paginationRequested(logIdentity, direction: "previous"))
            try await loadPage(.previous)
        }
    }
}

extension _CoreBucket {
    private var currentRollbackPoint: RollbackPoint {
        RollbackPoint(
            value: publishedValue,
            loadFailure: loadFailure,
            lastRemoteLoad: lastRemoteLoad,
            pagination: paginationCheckpoint,
            hasUnpersistedConfirmation: hasUnpersistedConfirmation
        )
    }

    private var currentOperationID: String {
        ContinuumLogContext.operationID
            ?? ContinuumLogContext.makeIdentifier()
    }

    private var countPublishedValues: Int {
        guard case .available(let snapshot) = availability else { return 0 }
        return snapshotCount(snapshot)
    }

    private func supersedeSourceWork(replacement: String) {
        localRead?.task.cancel()
        localRead = nil
        supersedeRemote(replacement: replacement)
    }

    private func supersedeRemote(replacement: String) {
        guard let current = remoteLoad else { return }
        let replacementID = currentOperationID
        ContinuumLogContext.withOperationID(current.operationID) {
            continuumDebug(.operationSuperseded(
                logIdentity, operation: current.request.operation,
                replacement: replacement, replacementOperationID: replacementID
            ))
        }
        current.task.cancel()
        remoteLoad = nil
    }

    // A handler may run its endpoint before claiming the snapshot. Only its
    // first actual edit supersedes reads. Reset revokes the owner by identity.
    @MainActor
    private final class MutationOwner {
        enum Phase {
            case preparing
            case editing
            case unconfirmed(RollbackPoint)
        }

        let identifier: UInt
        var phase = Phase.preparing
        var rollback: RollbackPoint? {
            guard case .unconfirmed(let checkpoint) = phase else { return nil }
            return checkpoint
        }

        init(identifier: UInt) { self.identifier = identifier }
    }

    private func requireReset(_ expected: UInt) throws {
        try Task.checkCancellation()
        guard resetEpoch == expected else { throw CancellationError() }
    }

    private func supersedeMutations() {
        resetEpoch &+= 1
        for (identifier, cancel) in mutationCancellations where identifier != runningMutation?.identifier {
            cancel()
        }
        mutationCancellations.removeAll()
        mutationTail = nil
        runningMutation = nil
    }

    private func finishMutation(_ identifier: UInt) {
        mutationCancellations[identifier] = nil
        if runningMutation?.identifier == identifier { runningMutation = nil }
        if mutationIdentifier == identifier { mutationTail = nil }
    }

    private func waitForMutations(waitingForCommit: @autoclosure () -> Bool = false) async throws {
        let epoch = resetEpoch
        while true {
            try Task.checkCancellation()
            guard resetEpoch == epoch else { throw CancellationError() }
            if let pending = mutationTail {
                await pending()
            } else if waitingForCommit(), let persistence, persistence.isCommitting {
                await persistence.waitForCommit()
            } else {
                return
            }
        }
    }

    private func enqueue<Value: Sendable>(
        kind: BucketMutationKind,
        operation: @escaping @MainActor (UInt) async throws -> Value
    ) -> QueuedMutation<Value> {
        ContinuumLogContext.withOperation {
            let epoch = resetEpoch
            let predecessor = mutationTail
            continuumDebug(
                .mutationRequested(
                    logIdentity,
                    kind: kind,
                    queued: predecessor != nil
                )
            )

            mutationIdentifier &+= 1
            let identifier = mutationIdentifier
            let task = Task<Value, any Error> { @MainActor [weak self] in
                defer { self?.finishMutation(identifier) }
                if let predecessor {
                    await predecessor()
                }
                guard let self, resetEpoch == epoch else {
                    throw CancellationError()
                }

                // Reset has already cleared memory and owns its cancellation rollback.
                if kind != .resetLocal { try Task.checkCancellation() }
                return try await operation(identifier)
            }
            mutationTail = { _ = await task.result }
            mutationCancellations[identifier] = { task.cancel() }
            return QueuedMutation(kind: kind, operationID: currentOperationID, task: task)
        }
    }

    private func finish<Value: Sendable>(_ queued: QueuedMutation<Value>) async throws -> Value {
        try await ContinuumLogContext.withOperationID(queued.operationID) {
            let task = queued.task
            let kind = queued.kind
            do {
                let result = try await withTaskCancellationHandler {
                    try await task.value
                } onCancel: {
                    task.cancel()
                }
                continuumDebug(
                    .mutationCompleted(
                        logIdentity,
                        kind: kind,
                        count: countPublishedValues,
                        established: isLoaded
                    )
                )
                return result
            } catch is CancellationError {
                continuumDebug(
                    .operationCancelled(
                        logIdentity,
                        operation: kind.rawValue
                    )
                )
                throw CancellationError()
            } catch {
                continuumDebug(
                    .operationFailed(
                        logIdentity,
                        operation: kind.rawValue,
                        error: error
                    )
                )
                throw error
            }
        }
    }

    private func performMutation<Edit: Sendable>(
        identifier: UInt,
        editing: @escaping @MainActor (Snapshot) -> Edit,
        storing: @escaping @MainActor (Edit) -> Snapshot,
        _ operation: (Mutation<Edit>) async throws -> Void
    ) async throws -> MutationResult {
        let owner = MutationOwner(identifier: identifier)
        runningMutation = owner
        let mutation = Mutation<Edit>(
            read: { [weak self] in self?.availability.map(editing) ?? .unavailable },
            beforeEdit: { [weak self] in await self?.persistence?.waitForCommit() },
            ownsState: { [weak self, weak owner] in owner != nil && self?.runningMutation === owner },
            publish: { [weak self, weak owner] publication in
                guard let self, let owner, runningMutation === owner else { throw CancellationError() }
                try await apply(publication, storing: storing, owner: owner)
            },
            remoteStarted: { [logIdentity] in
                continuumDebug(.remoteMutationStarted(logIdentity, kind: .mutate))
            }
        )

        do {
            try await operation(mutation)
            try mutation.finish()
            try Task.checkCancellation()
            return mutation.result
        } catch {
            mutation.invalidate()
            let failure: any Error = Task.isCancelled ? CancellationError() : error
            if runningMutation === owner, let checkpoint = owner.rollback {
                await rollback(to: checkpoint)
            }
            throw failure
        }
    }

    private func apply<Edit: Sendable>(
        _ publication: Mutation<Edit>.Publication,
        storing: (Edit) -> Snapshot,
        owner: MutationOwner
    ) async throws {
        if case .optimistic = publication { try Task.checkCancellation() }
        if case .preparing = owner.phase {
            supersedeSourceWork(replacement: BucketMutationKind.mutate.rawValue)
            owner.phase = .editing
        }

        let snapshot: Availability<Snapshot>
        switch publication {
        case .acknowledged:
            owner.phase = .editing
            return
        case .optimistic(let edit):
            if owner.rollback == nil {
                var checkpoint = currentRollbackPoint
                checkpoint.storedValue = try await persistence?.read()
                try Task.checkCancellation()
                guard runningMutation === owner else { throw CancellationError() }
                owner.phase = .unconfirmed(checkpoint)
            }
            snapshot = edit.map(storing)
        case .confirmed(let edit):
            snapshot = edit.map(storing)
            if let previous = owner.rollback, snapshot.isAvailable, !availability.isAvailable {
                // A confirmed replacement restores the load state hidden by an optimistic clear.
                paginationCheckpoint = previous.pagination
                loadFailure = previous.loadFailure
            }
            owner.phase = .editing
            hasUnpersistedConfirmation = true
        }

        publishMutation(snapshot)
        if let persistence {
            let committed = try await persistence.persist(snapshot)
            guard runningMutation === owner else { return }
            // Always retain the store's result, even if an equal edit is
            // already visible and needs no second observation notification.
            if (snapshot as? any Equatable)?.matches(committed) == true {
                publishedValue = committed
            } else if committed.isAvailable {
                availability = committed
            }
        }
        hasUnpersistedConfirmation = false
    }

    private func publishMutation(_ snapshot: Availability<Snapshot>) {
        if !snapshot.isAvailable {
            loadFailure = nil
            lastRemoteLoad = nil
            paginationCheckpoint = nil
            // An explicit reset also invalidates dependent compositions when this bucket is empty.
            inputRevision.reset &+= 1
        }
        availability = snapshot
    }

    private func rollback(to previous: RollbackPoint) async {
        hasUnpersistedConfirmation = previous.hasUnpersistedConfirmation
        loadFailure = previous.loadFailure
        lastRemoteLoad = previous.lastRemoteLoad
        paginationCheckpoint = previous.pagination
        availability = previous.value
        if let stored = previous.storedValue {
            _ = try? await persistence?.persist(stored, purpose: .rollback)
        }
    }

    private func invalidate() async {
        await ContinuumLogContext.withOperation {
            continuumDebug(.invalidationReceived(logIdentity))
            // Reset logs the failure. Keep the sequence alive for later events.
            try? await reset()
        }
    }

    private func logInvalidationFailure(_ error: any Error) {
        guard (error is CancellationError) == false else { return }
        ContinuumLogContext.withOperation {
            continuumDebug(
                .invalidationStreamFailed(
                    logIdentity,
                    error: error
                )
            )
        }
    }

    private func loadAutomatic() async throws {
        if let current = remoteLoad, current.request == .snapshot {
            continuumDebug(.loadJoined(logIdentity, activeOperationID: current.operationID))
            return try await waitForLoad(current.task)
        }

        let freshness = snapshotFreshness
        let validate = hasRemoteSource && freshness.requiresRemoteValidation
        if validate { continuumDebug(.loadRequiresValidation(logIdentity, freshness: freshness)) }

        // A confirmed clear still owns the snapshot after a failed write.
        let hasPublication = isLoaded || hasUnpersistedConfirmation
        if !hasPublication, persistence != nil {
            return try await loadLocal(automatic: true)
        }
        if let localRead, remoteLoad == nil, !validate && !hasUnpersistedConfirmation {
            return try await localRead.wait(automatic: true)
        }
        if hasPublication && !validate {
            continuumDebug(.loadReturnedMemory(logIdentity, count: countPublishedValues, freshness: freshness))
            return
        }
        if hasRemoteSource {
            try await waitForLoad(refreshSnapshot().task)
        } else {
            publishLocalMiss()
        }
    }

    private func loadLocal(automatic: Bool) async throws {
        guard let persistence else {
            if !isLoaded && remoteLoad == nil { publishLocalMiss() }
            return
        }
        let read = localRead ?? startLocalRead(persistence)
        try await read.wait(automatic: automatic)
    }

    private func startLocalRead(_ persistence: LocalPersistenceCoordinator<Snapshot>) -> LocalRead {
        let revision = publicationRevision
        let mayPublish = remoteLoad?.request.direction == nil && !hasUnpersistedConfirmation
        let task = Task<Void, any Error> { [weak self] in
            try Task.checkCancellation()
            guard let self, let read = localRead else { throw CancellationError() }
            defer { if localRead === read { localRead = nil } }

            let result: Result<Availability<Snapshot>, any Error>
            do {
                result = .success(try await persistence.read().map(normalize))
            } catch {
                result = .failure(error)
            }
            try Task.checkCancellation()
            // A page owns its base until it finishes. A snapshot fetch can
            // accept a local publication until it reserves its write.
            guard mayPublish, publicationRevision == revision, !persistence.isCommitting,
                  remoteLoad?.request.direction == nil else {
                _ = try result.get()
                return
            }
            switch result {
            case .failure(let error):
                loadFailure = .local(error)
                logLoadFailure(error, operation: "load")
                throw error
            case .success(let local):
                let refresh = read.automatic && hasRemoteSource
                    && (!local.isAvailable || snapshotFreshness.requiresRemoteValidation)
                if case .available(let snapshot) = local {
                    publishLocalHit(snapshot)
                    if refresh || remoteLoad != nil {
                        continuumDebug(.cachedSnapshotPublished(logIdentity, count: countPublishedValues))
                    } else {
                        continuumDebug(.loadCompleted(
                            logIdentity, origin: "local", count: countPublishedValues, hasNextPage: false
                        ))
                    }
                } else if !refresh {
                    publishLocalMiss()
                }
                if refresh && read.refresh == nil {
                    _ = refreshSnapshot()
                }
            }
        }
        let read = LocalRead(task: task)
        localRead = read
        return read
    }

    private func publishLocalHit(_ snapshot: Snapshot) {
        switch loadFailure {
        case .local?:
            loadFailure = nil
        case .remote?, nil:
            break
        }
        availability = .available(snapshot)
    }

    private func publishLocalMiss() {
        if availability.isAvailable {
            publishMutation(.unavailable)
        } else {
            loadFailure = nil
        }
    }

    private var snapshotFreshness: SnapshotFreshness {
        guard let staleAfter else { return .unlimited }
        guard let lastRemoteLoad else { return .unvalidated(staleAfter: staleAfter) }
        return .validated(age: lastRemoteLoad.duration(to: now()), staleAfter: staleAfter)
    }

    private func refreshSnapshot() -> RemoteLoad {
        if let current = remoteLoad, current.request == .snapshot {
            continuumDebug(.loadJoined(logIdentity, activeOperationID: current.operationID))
            return current
        }
        guard let remoteSource else { preconditionFailure("A remote load requires a remote source.") }
        let load = startRemote(.snapshot, fetch: remoteSource)
        if let localRead, localRead.automatic, localRead.refresh == nil {
            localRead.refresh = load
        }
        return load
    }

    private func startRemote(
        _ request: RemoteRequest,
        fetch: @escaping Fetch,
        applying apply: @escaping @MainActor (Snapshot) -> Snapshot = { $0 }
    ) -> RemoteLoad {
        supersedeRemote(replacement: request.direction?.operation ?? "remote-load")
        let task = Task<Void, any Error> { [weak self] in
            try Task.checkCancellation()
            guard let self, let current = remoteLoad else { throw CancellationError() }
            defer { if remoteLoad?.task == current.task { remoteLoad = nil } }
            do {
                if request == .snapshot { continuumDebug(.remoteSourceStarted(logIdentity)) }
                let response = try await fetch()
                try Task.checkCancellation()
                var snapshot = normalize(apply(response.snapshot))
                if let persistence {
                    snapshot = try await persistence.persist(
                        .available(snapshot), purpose: request == .snapshot ? .snapshot : .page
                    ).get()
                }
                try Task.checkCancellation()
                hasUnpersistedConfirmation = false
                paginationCheckpoint = response.pages
                loadFailure = nil
                if request == .snapshot {
                    lastRemoteLoad = now()
                    inputRevision.refresh &+= 1
                }
                availability = .available(snapshot)
                switch request {
                case .snapshot:
                    continuumDebug(.loadCompleted(
                        logIdentity, origin: "remote", count: snapshotCount(snapshot), hasNextPage: response.pages?.next != nil
                    ))
                case .page(let direction):
                    continuumDebug(.paginationCompleted(
                        logIdentity, count: snapshotCount(snapshot), hasNextPage: response.pages?.next != nil,
                        direction: direction.rawValue
                    ))
                }
            } catch {
                try Task.checkCancellation()
                loadFailure = .remote(error)
                logLoadFailure(error, operation: request.operation)
                throw error
            }
        }
        let load = RemoteLoad(request: request, operationID: currentOperationID, task: task)
        remoteLoad = load
        return load
    }

    private func waitForLoad(_ task: Task<Void, any Error>) async throws {
        let result = await task.result
        try Task.checkCancellation()
        try result.get()
    }

    private func logLoadFailure(_ error: any Error, operation: String) {
        if error is CancellationError {
            continuumDebug(.operationCancelled(logIdentity, operation: operation))
        } else {
            continuumDebug(.operationFailed(logIdentity, operation: operation, error: error))
        }
    }
}

private extension _CoreBucket where Remote: PaginatedRemoteKind {
    private func loadPage(_ direction: PageDirection) async throws {
        while true {
            try await waitForMutations(
                waitingForCommit: remoteLoad?.request.direction != nil && remoteLoad?.request != .page(direction)
            )
            if let current = remoteLoad, current.request == .snapshot {
                continuumDebug(.paginationWaitingForLoad(logIdentity, activeOperationID: current.operationID))
                try await waitForLoad(current.task)
            } else if let read = localRead, read.automatic && !isLoaded {
                try await read.wait(automatic: true)
            } else {
                break
            }
        }
        if let current = remoteLoad, current.request == .page(direction) {
            continuumDebug(.paginationJoined(
                logIdentity, activeOperationID: current.operationID, direction: direction.rawValue
            ))
            return try await waitForLoad(current.task)
        }

        guard let pages = paginationCheckpoint, case .available(let establishedSnapshot) = availability else {
            throw ContinuumError.initialPageNotLoaded(namespace: logIdentity.namespace)
        }

        let fetch = direction == .next ? pages.next : pages.previous
        guard let fetch else {
            continuumDebug(.paginationExhausted(
                logIdentity, count: snapshotCount(establishedSnapshot), direction: direction.rawValue
            ))
            return
        }

        let load = startRemote(.page(direction), fetch: fetch) { incoming in
            pages.apply(establishedSnapshot, incoming)
        }
        try await waitForLoad(load.task)
    }
}

extension _CoreBucket: AsyncSequence {
    /// The result or reset emitted by this bucket.
    public typealias Element = Update<Snapshot>

    /// Observes outcomes without starting a load.
    ///
    /// Each iterator receives the current result if one exists. Initial
    /// unavailability is silent. A reset clears a previous result while the
    /// bucket remains unavailable. Changes may coalesce. Each iterator has
    /// an independent, unbounded buffer and retains its bucket until cancelled
    /// or released.
    nonisolated public func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(observation: makeSourceObservation(self))
    }

    /// An independent subscription to a bucket or selected partition.
    nonisolated public struct AsyncIterator: AsyncIteratorProtocol {
        private var iterator: AsyncStream<Element>.Iterator
        private let lifetime: BucketObservationLifetime

        nonisolated init(
            observation: (stream: AsyncStream<Element>, cancel: @Sendable () -> Void)
        ) {
            iterator = observation.stream.makeAsyncIterator()
            lifetime = BucketObservationLifetime(observation.cancel)
        }

        /// Waits for an outcome, returning nil after cancellation.
        @concurrent public mutating func next() async -> Element? {
            await iterator.next()
        }
    }
}

private extension Equatable {
    func matches(_ other: Any) -> Bool {
        guard let other = other as? Self else { return false }
        return self == other
    }
}
