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

/// Owns one observable snapshot and coordinates its loads and mutations.
///
/// Local storage, remote loads, edits, compositions and updates use the same
/// snapshot type. For ordered lookup by ID use an ``IdentifiedArray`` snapshot.
@MainActor
@Observable
public final class Bucket<Snapshot: Sendable, Operation: Sendable, Remote: RemoteSourceKind>: Sendable {
    private typealias Fetch = RemoteSnapshot<Snapshot>.Fetch

    private struct RollbackPoint {
        let value: Availability<Snapshot>
        let loadFailure: LoadFailure?
        let lastRemoteLoad: ContinuousClock.Instant?
        let pagination: RemotePagination<Snapshot>?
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
        case nextPage

        var operation: String { self == .nextPage ? "next-page" : "load" }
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

    private var loadFailure: LoadFailure?

    @ObservationIgnored private var publishedValue: Availability<Snapshot> = .unavailable {
        didSet { publicationRevision &+= 1 }
    }
    @ObservationIgnored private var publicationRevision: UInt = 0
    @ObservationIgnored private var hasUnpersistedConfirmation = false
    private(set) var inputRevision = InputRevision()
    @ObservationIgnored private let subscribers = UpdateSubscribers<Snapshot>()

    @ObservationIgnored
    private let remoteSource: Fetch?

    @ObservationIgnored
    private let plan: @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>

    @ObservationIgnored
    private let staleAfter: Duration?

    @ObservationIgnored
    var now: @MainActor @Sendable () -> ContinuousClock.Instant = { .now }

    @ObservationIgnored
    private var lastRemoteLoad: ContinuousClock.Instant?

    @ObservationIgnored
    private let persistence: LocalPersistenceCoordinator<Snapshot>?

    @ObservationIgnored
    private let appendPage: (@Sendable (Snapshot, Snapshot) -> Snapshot)?

    var isCommitting: Bool { persistence?.isCommitting == true }

    @ObservationIgnored
    private let logIdentity: BucketLogIdentity

    private var localRead: LocalRead?
    private var remoteLoad: RemoteLoad?
    private var paginationCheckpoint: RemotePagination<Snapshot>?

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

    private init(
        name: String?,
        local: LocalSource<Snapshot>,
        appendPage: (@Sendable (Snapshot, Snapshot) -> Snapshot)? = nil,
        remote: Fetch?,
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>,
        staleAfter: Duration?
    ) {
        precondition(
            staleAfter.map { $0 >= .zero } ?? true,
            "staleAfter must be nonnegative."
        )
        let logIdentity = BucketLogIdentity(namespace: name ?? String(describing: Snapshot.self))
        self.staleAfter = staleAfter
        self.logIdentity = logIdentity
        self.appendPage = appendPage
        remoteSource = remote
        plan = mutate
        persistence = local.access.map {
            LocalPersistenceCoordinator(access: $0, logIdentity: logIdentity)
        }
        publishedValue = local.initialValue

        continuumDebug(
            .bucketConfigured(
                logIdentity,
                localSources: 1,
                writableSources: 1,
                hasRemote: remoteSource != nil,
                paginated: Remote.self == RemoteKind.Paginated.self,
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

    /// Whether a full snapshot load is active for this bucket.
    public var isLoading: Bool {
        localRead != nil || remoteLoad?.request == .snapshot
    }

    /// Whether the bucket has established a complete snapshot.
    ///
    /// A successful empty indexed snapshot sets this property to `true`.
    public var isLoaded: Bool {
        value.isAvailable
    }

    /// The latest snapshot or page load failure, including persistence errors.
    ///
    /// Publishing a local hit clears a local read error and preserves a remote
    /// load error. A successful remote snapshot or page load clears the error.
    /// Clearing the snapshot clears the error.
    /// Mutation failures throw to the caller or appear in the mutation result.
    /// Compositions report this failure through ``Composition/error``.
    public var error: (any Error)? { loadFailure?.error }

    /// The current snapshot value and load error.
    public var latest: Update<Snapshot> { .init(value: value, error: error) }

    /// The snapshot value, tracked separately from load errors.
    public private(set) var value: Availability<Snapshot> {
        get {
            access(keyPath: \.value)
            return publishedValue
        }
        set {
            withMutation(keyPath: \.value) { publishedValue = newValue }
        }
    }

    /// Loads the complete snapshot using automatic source selection.
    ///
    /// Joins an active snapshot load. Otherwise reuses a fresh publication
    /// or refreshes a stale one directly from remote. Without a publication,
    /// reads the local source first and fetches remotely on a miss or when
    /// validation is due, if a remote source exists.
    ///
    /// Read ``value`` after loading. A published local miss clears the snapshot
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
                try await waitForMutations(waitingForCommit: remoteLoad?.request == .nextPage)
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

    /// Loads the snapshot with the policy selected by a composition.
    public func loadForComposition(using policy: CompositionLoadPolicy) async {
        let policy: LoadPolicy = switch policy {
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
    /// plan's ownership. Its endpoint can still finish.
    /// Active reads continue until the mutation edits the snapshot.
    ///
    /// - Returns: The completion result. If the server confirmed the edit and
    ///   writing its response failed, the confirmed snapshot remains visible
    ///   while this operation owns it and the result carries the storage error.
    /// - Throws: An edit or endpoint error, a persistence failure before confirmation,
    ///   or a mutation lifecycle error.
    @discardableResult
    public func mutate(_ operation: Operation) async throws -> MutationResult {
        let queued = enqueue(kind: .mutate) { [self] identifier in
            guard let action = plan(operation).execute else {
                try Task.checkCancellation()
                return MutationResult.completed
            }
            return try await performMutation(identifier: identifier, action)
        }
        return try await finish(queued)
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
                    try await persistence?.persist(.clear)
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

public extension Bucket {
    /// Creates a bucket backed by local data.
    ///
    /// The optional name labels errors and diagnostics.
    /// Omitting `mutate:` sets the operation type to `Never`.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        local: LocalSource<Snapshot> = .inMemory()
    ) where Remote == RemoteKind.None, Operation == Never {
        self.init(type, name: name, local: local, mutate: { (never: Never) in never })
    }

    /// Creates the bucket with a typed mutation handler.
    ///
    /// The handler returns one ``MutationPlan`` per operation, in queue order.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        local: LocalSource<Snapshot> = .inMemory(),
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>
    ) where Remote == RemoteKind.None {
        self.init(
            name: name, local: local, remote: nil, mutate: mutate, staleAfter: nil
        )
    }

    /// Creates a bucket with a whole-snapshot remote source.
    ///
    /// Set `staleAfter` to a nonnegative duration for automatic validation.
    /// Omitting `mutate:` sets the operation type to `Never`.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        staleAfter: Duration? = nil,
        local: LocalSource<Snapshot> = .inMemory(),
        remote: RemoteSource<Snapshot, Remote>
    ) where Remote == RemoteKind.Snapshot, Operation == Never {
        self.init(
            type, name: name, staleAfter: staleAfter, local: local, remote: remote,
            mutate: { (never: Never) in never }
        )
    }

    /// Creates the bucket with a typed mutation handler.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        staleAfter: Duration? = nil,
        local: LocalSource<Snapshot> = .inMemory(),
        remote: RemoteSource<Snapshot, Remote>,
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>
    ) where Remote == RemoteKind.Snapshot {
        self.init(name: name, local: local, remote: remote.operation, mutate: mutate, staleAfter: staleAfter)
    }
}

public extension Bucket where Remote == RemoteKind.Paginated {
    /// Creates a paginated bucket with an explicit local store.
    ///
    /// Use `.inMemory(appending:)` for a nested collection or `LocalSource.paginated`
    /// for a store that applies each page itself.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        staleAfter: Duration? = nil,
        local: PaginatedLocalSource<Snapshot>,
        remote: RemoteSource<Snapshot, Remote>
    ) where Operation == Never {
        self.init(
            type, name: name, staleAfter: staleAfter, local: local, remote: remote,
            mutate: { (never: Never) in never }
        )
    }

    /// Creates the bucket with a typed mutation handler.
    convenience init(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        staleAfter: Duration? = nil,
        local: PaginatedLocalSource<Snapshot>,
        remote: RemoteSource<Snapshot, Remote>,
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>
    ) {
        self.init(
            name: name, local: local.base, appendPage: local.append,
            remote: remote.operation, mutate: mutate, staleAfter: staleAfter
        )
    }

    /// Creates a paginated array bucket that appends every element in memory.
    convenience init<Element>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        staleAfter: Duration? = nil,
        remote: RemoteSource<Snapshot, Remote>
    ) where Snapshot == [Element], Operation == Never {
        self.init(
            type, name: name, staleAfter: staleAfter, remote: remote,
            mutate: { (never: Never) in never }
        )
    }

    /// Creates the bucket with a typed mutation handler.
    convenience init<Element>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        staleAfter: Duration? = nil,
        remote: RemoteSource<Snapshot, Remote>,
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>
    ) where Snapshot == [Element] {
        self.init(type, name: name, staleAfter: staleAfter, local: .inMemory(), remote: remote, mutate: mutate)
    }

    /// Creates a paginated indexed bucket that merges pages by ID in memory.
    convenience init<ID: SendableMetatype, Item>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        staleAfter: Duration? = nil,
        remote: RemoteSource<Snapshot, Remote>
    ) where Snapshot == IdentifiedArray<ID, Item>, Operation == Never {
        self.init(
            type, name: name, staleAfter: staleAfter, remote: remote,
            mutate: { (never: Never) in never }
        )
    }

    /// Creates the bucket with a typed mutation handler.
    convenience init<ID: SendableMetatype, Item>(
        _ type: Snapshot.Type = Snapshot.self,
        name: String? = nil,
        staleAfter: Duration? = nil,
        remote: RemoteSource<Snapshot, Remote>,
        mutate: @escaping @MainActor @Sendable (Operation) -> MutationPlan<Snapshot>
    ) where Snapshot == IdentifiedArray<ID, Item> {
        self.init(type, name: name, staleAfter: staleAfter, local: .inMemory(), remote: remote, mutate: mutate)
    }
}

extension Bucket: UpdateSource, CompositionRevisionSource {}

public extension Bucket where Remote == RemoteKind.None {
    /// Use `.local` to pick up changes made outside this bucket.
    ///
    /// - Parameter policy: Whether to reuse the publication or read local storage.
    /// - Throws: A local read or cancellation error.
    func load(using policy: LocalLoadPolicy) async throws {
        try await loadSnapshot(using: policy == .local ? .local : .automatic)
    }
}

public extension Bucket where Remote: RemoteLoadingKind {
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

public extension Bucket where Remote == RemoteKind.Paginated {
    /// The current page navigation state.
    var pagination: PaginationState {
        PaginationState(
            isLoadingNextPage: remoteLoad?.request == .nextPage,
            hasNextPage: paginationCheckpoint?.next != nil
        )
    }

    /// Loads the next remote page and publishes the local store's result.
    ///
    /// Concurrent calls for the same cursor share one source operation. Page
    /// work waits for pending mutations and resets before capturing its base
    /// snapshot. A mutation, reset or refresh can supersede a page fetch.
    /// Once the page is committing, they wait for its snapshot and cursor.
    /// At the end of the collection, the current snapshot stays published.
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
            try await loadPage()
        }
    }
}

extension Bucket {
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
        guard case .available(let snapshot) = value else { return 0 }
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

    // Only an optimistic edit needs a rollback point. Reset revokes the
    // running plan's ownership even if its endpoint is still in flight.
    @MainActor
    private final class MutationOwner {
        let identifier: UInt
        var rollback: RollbackPoint?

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

    private func performMutation(
        identifier: UInt,
        _ execute: MutationPlan<Snapshot>.Action
    ) async throws -> MutationResult {
        let owner = MutationOwner(identifier: identifier)
        runningMutation = owner
        let execution = MutationExecution<Snapshot>(
            read: { self.value },
            beforeEdit: { await self.persistence?.waitForCommit() },
            ownsState: { self.runningMutation === owner },
            publish: { publication in
                guard self.runningMutation === owner else { throw CancellationError() }
                try await self.apply(publication, owner: owner)
            },
            remoteStarted: { [logIdentity] in
                continuumDebug(.remoteMutationStarted(logIdentity, kind: .mutate))
            }
        )

        do {
            let result = try await execute(execution)
            try Task.checkCancellation()
            return result
        } catch {
            let failure: any Error = Task.isCancelled ? CancellationError() : error
            if runningMutation === owner, let checkpoint = owner.rollback {
                await rollback(to: checkpoint)
            }
            throw failure
        }
    }

    private func apply(
        _ publication: MutationExecution<Snapshot>.Publication,
        owner: MutationOwner
    ) async throws {
        if case .optimistic = publication { try Task.checkCancellation() }
        // A confirmation of an optimistic edit already owns the snapshot.
        if owner.rollback == nil {
            supersedeSourceWork(replacement: BucketMutationKind.mutate.rawValue)
        }

        let snapshot: Availability<Snapshot>
        switch publication {
        case .acknowledged:
            owner.rollback = nil
            return
        case .optimistic(let edit):
            var checkpoint = currentRollbackPoint
            checkpoint.storedValue = try await persistence?.read()
            try Task.checkCancellation()
            guard runningMutation === owner else { throw CancellationError() }
            owner.rollback = checkpoint
            snapshot = edit
        case .confirmed(let edit):
            snapshot = edit
            if let previous = owner.rollback, snapshot.isAvailable, !value.isAvailable {
                // A confirmed replacement restores the load state hidden by an optimistic clear.
                paginationCheckpoint = previous.pagination
                loadFailure = previous.loadFailure
            }
            owner.rollback = nil
            hasUnpersistedConfirmation = true
        }

        publishMutation(snapshot)
        if let persistence {
            let committed = try await persistence.persist(LocalWrite(snapshot))
            guard runningMutation === owner else { return }
            // Always retain the store's result, even if an equal edit is
            // already visible and needs no second observation notification.
            if (snapshot as? any Equatable)?.matches(committed) == true {
                publishedValue = committed
            } else if committed.isAvailable {
                value = committed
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
        value = snapshot
    }

    private func rollback(to previous: RollbackPoint) async {
        hasUnpersistedConfirmation = previous.hasUnpersistedConfirmation
        loadFailure = previous.loadFailure
        lastRemoteLoad = previous.lastRemoteLoad
        paginationCheckpoint = previous.pagination
        value = previous.value
        if let stored = previous.storedValue {
            _ = try? await persistence?.persist(LocalWrite(stored), rollback: true)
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
        let mayPublish = remoteLoad?.request != .nextPage && !hasUnpersistedConfirmation
        let task = Task<Void, any Error> { [weak self] in
            try Task.checkCancellation()
            guard let self, let read = localRead else { throw CancellationError() }
            defer { if localRead === read { localRead = nil } }

            let result: Result<Availability<Snapshot>, any Error>
            do {
                result = .success(try await persistence.read())
            } catch {
                result = .failure(error)
            }
            try Task.checkCancellation()
            // A page owns its base until it finishes. A snapshot fetch can
            // accept a local publication until it reserves its write.
            guard mayPublish, publicationRevision == revision, !isCommitting,
                  remoteLoad?.request != .nextPage else {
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
        value = .available(snapshot)
    }

    private func publishLocalMiss() {
        if value.isAvailable {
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
        base: Snapshot? = nil
    ) -> RemoteLoad {
        supersedeRemote(replacement: request == .nextPage ? request.operation : "remote-load")
        let task = Task<Void, any Error> { [weak self] in
            try Task.checkCancellation()
            guard let self, let current = remoteLoad else { throw CancellationError() }
            defer { if remoteLoad?.task == current.task { remoteLoad = nil } }
            do {
                if request == .snapshot { continuumDebug(.remoteSourceStarted(logIdentity)) }
                let response = try await fetch()
                try Task.checkCancellation()
                let snapshot: Snapshot
                if let persistence {
                    let write: LocalWrite<Snapshot> = switch request {
                    case .nextPage: .nextPage(response.snapshot)
                    case .snapshot where response.pagination != nil: .initialPage(response.snapshot)
                    case .snapshot: .replace(response.snapshot)
                    }
                    snapshot = try await persistence.persist(write).get()
                } else if let base, let appendPage {
                    snapshot = appendPage(base, response.snapshot)
                } else {
                    snapshot = response.snapshot
                }
                try Task.checkCancellation()
                hasUnpersistedConfirmation = false
                paginationCheckpoint = response.pagination
                loadFailure = nil
                if request == .snapshot {
                    lastRemoteLoad = now()
                    inputRevision.refresh &+= 1
                }
                value = .available(snapshot)
                switch request {
                case .snapshot:
                    continuumDebug(.loadCompleted(
                        logIdentity, origin: "remote", count: snapshotCount(snapshot), hasNextPage: response.pagination?.next != nil
                    ))
                case .nextPage:
                    continuumDebug(.paginationCompleted(
                        logIdentity, count: snapshotCount(snapshot), hasNextPage: response.pagination?.next != nil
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

private extension Bucket where Remote == RemoteKind.Paginated {
    private func loadPage() async throws {
        while true {
            try await waitForMutations()
            if let current = remoteLoad, current.request == .snapshot {
                continuumDebug(.paginationWaitingForLoad(logIdentity, activeOperationID: current.operationID))
                try await waitForLoad(current.task)
            } else if let read = localRead, read.automatic && !isLoaded {
                try await read.wait(automatic: true)
            } else {
                break
            }
        }
        if let current = remoteLoad, current.request == .nextPage {
            continuumDebug(.paginationJoined(
                logIdentity, activeOperationID: current.operationID
            ))
            return try await waitForLoad(current.task)
        }

        guard let pages = paginationCheckpoint, case .available(let establishedSnapshot) = value else {
            throw ContinuumError.initialPageNotLoaded(namespace: logIdentity.namespace)
        }

        guard let fetch = pages.next else {
            continuumDebug(.paginationExhausted(
                logIdentity, count: snapshotCount(establishedSnapshot)
            ))
            return
        }

        let load = startRemote(.nextPage, fetch: fetch, base: establishedSnapshot)
        try await waitForLoad(load.task)
    }
}

extension Bucket: AsyncSequence {
    /// The result or reset emitted by this bucket.
    public typealias Element = Update<Snapshot>

    /// An independent subscription to a bucket or selected partition.
    public typealias AsyncIterator = AsyncStream<Element>.Iterator

    /// Observes outcomes without starting a load.
    ///
    /// Each iterator receives the current result if one exists. Initial
    /// unavailability is silent. A reset clears a previous result while the
    /// bucket remains unavailable. Changes may coalesce. Each iterator has
    /// an independent, unbounded buffer and retains its bucket until cancelled
    /// or released.
    nonisolated public func makeAsyncIterator() -> AsyncIterator {
        subscribers.makeIterator(for: self, observing: true)
    }
}

private extension Equatable {
    func matches(_ other: Any) -> Bool {
        guard let other = other as? Self else { return false }
        return self == other
    }
}
