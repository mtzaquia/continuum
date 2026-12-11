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

/// Owns one observable snapshot and its source operations.
///
/// Select an independently loaded bucket with ``PartitionedBucket/subscript(_:)``.
@MainActor
@Observable
public final class Bucket<
    Space: ContinuumKeySpace,
    Operation: Sendable,
    Remote: RemoteSourceKind
>: Sendable {
    private enum LoadOrigin {
        case local
        case remote

        var debugName: String {
            switch self {
            case .local:
                "local"
            case .remote:
                "remote"
            }
        }
    }

    private enum PageDirection: String {
        case next
        case previous

        var operation: String { "\(rawValue)-page" }
    }

    private struct SnapshotCheckpoint {
        let update: Update<Space.Snapshot>
        let lastRemoteLoad: ContinuousClock.Instant?
        let pagination: RemotePageLinks<Space>?
        let hasUnpersistedConfirmation: Bool
    }

    private struct LoadOutcome {
        let snapshot: Space.Snapshot
        let origin: LoadOrigin
        let pages: RemotePageLinks<Space>?

        init(
            snapshot: Space.Snapshot,
            origin: LoadOrigin,
            pages: RemotePageLinks<Space>? = nil
        ) {
            self.snapshot = snapshot
            self.origin = origin
            self.pages = pages
        }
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

    private enum LoadPlan {
        case automatic
        case validate
        case remote(RemoteSource<Space, Remote>)

        var readsLocal: Bool {
            switch self {
            case .automatic, .validate: true
            case .remote: false
            }
        }
    }

    private struct InFlight {
        let epoch: UInt
        let generation: UInt
        let plan: LoadPlan
        let publicationRevision: UInt
        let operationID: String
        let task: Task<LoadOutcome?, any Error>
        var continuesToRemote = false
    }

    private struct EntryFlight {
        let task: Task<Space.Value, any Error>
        var isFetching = false
    }

    private struct PageFlight {
        let direction: PageDirection
        let identifier: UInt
        let operationID: String
        let task: Task<Void, any Error>
    }

    private struct QueuedMutation<Value: Sendable> {
        let kind: BucketMutationKind
        let operationID: String
        let task: Task<Value, any Error>
    }

    /// The key that establishes this bucket's identity and snapshot behavior.
    public let keySpace: Space

    private var loading = false
    private var loadFailure: LoadFailure?
    private var loadingPageDirection: PageDirection?

    private var latestUpdate: Update<Space.Snapshot> = .reset {
        didSet { publicationRevision &+= 1 }
    }
    @ObservationIgnored private var publicationRevision: UInt = 0
    @ObservationIgnored private var hasUnpersistedConfirmation = false
    @ObservationIgnored private var localInFlight: Task<Space.Snapshot?, any Error>?
    private var readingLocal = false
    private(set) var resetRevision: UInt = 0

    @ObservationIgnored
    private let remoteSource: RemoteSource<Space, Remote>?

    @ObservationIgnored
    private let mutationHandler: Mutate<Operation, Space>?

    @ObservationIgnored
    private let staleAfter: Duration?

    @ObservationIgnored
    private let now: @MainActor @Sendable () -> ContinuousClock.Instant

    @ObservationIgnored
    private var lastRemoteLoad: ContinuousClock.Instant?

    @ObservationIgnored
    private let persistence: LocalPersistenceCoordinator<Space>

    @ObservationIgnored
    private let logIdentity: BucketLogIdentity

    @ObservationIgnored
    private var entryTasks: [Space.Input: EntryFlight] = [:]

    @ObservationIgnored
    private var inFlight: InFlight?

    @ObservationIgnored
    private var completedLoad: Result<LoadOutcome?, any Error>?

    private var paginationCheckpoint: RemotePageLinks<Space>?

    @ObservationIgnored
    private var pageInFlight: PageFlight?

    @ObservationIgnored
    private var pageIdentifier: UInt = 0

    @ObservationIgnored
    private var lastPersistingPage: UInt?

    @ObservationIgnored
    private var generation: UInt = 0

    @ObservationIgnored
    private var mutationEpoch: UInt = 0

    @ObservationIgnored
    private var mutationTail: (@Sendable () async -> Void)?

    @ObservationIgnored
    private var mutationCancellations: [UInt: @Sendable () -> Void] = [:]

    @ObservationIgnored
    private var runningMutation: UInt?

    @ObservationIgnored
    private var mutationIdentifier: UInt = 0

    @ObservationIgnored
    private var invalidationTask: Task<Void, Never>?

    /// Creates a local bucket with closure-based mutations.
    ///
    /// Omitting `local` creates an independent in-memory store.
    public convenience init(
        _ keySpace: Space,
        local: LocalSource<Space> = .inMemory()
    ) where Remote == RemoteKind.None, Operation == MutationAction<Space> {
        self.init(keySpace, local: local, mutate: nil)
    }

    /// Creates a local bucket with a typed mutation handler.
    public convenience init(
        _ keySpace: Space,
        local: LocalSource<Space> = .inMemory(),
        mutate: Mutate<Operation, Space>?
    ) where Remote == RemoteKind.None {
        self.init(keySpace, local: local, remote: nil, mutate: mutate, staleAfter: nil, now: { .now })
    }

    /// Creates a bucket with a remote source and closure-based mutations.
    ///
    /// Omitting `local` creates an independent in-memory store. Mutations
    /// are supplied as closures at the call site.
    ///
    /// With `staleAfter`, automatic loads validate stale or unvalidated local
    /// data remotely while keeping it readable. Only successful full remote
    /// loads restart freshness. Local loads and entry loads ignore freshness.
    ///
    /// - Parameters:
    ///   - keySpace: The key whose atomic snapshot this bucket owns.
    ///   - staleAfter: How long a successful full remote snapshot remains fresh.
    ///     Must be nonnegative. `nil` disables time-based validation.
    ///   - local: The writable local source for the complete snapshot.
    ///   - remote: The remote source for the complete snapshot.
    public convenience init(
        _ keySpace: Space,
        staleAfter: Duration? = nil,
        local: LocalSource<Space> = .inMemory(),
        remote: RemoteSource<Space, Remote>
    ) where Remote: RemoteLoadingKind, Operation == MutationAction<Space> {
        self.init(keySpace, staleAfter: staleAfter, local: local, remote: remote, mutate: nil)
    }

    /// Creates a bucket with a remote source and a typed mutation handler.
    ///
    /// Omitting `local` creates an independent in-memory store. Set
    /// `staleAfter` to a nonnegative duration to validate stale snapshots
    /// on automatic loads.
    ///
    /// - Parameters:
    ///   - keySpace: The key whose atomic snapshot this bucket owns.
    ///   - staleAfter: How long a successful remote load remains fresh.
    ///   - local: The writable local source for the complete snapshot.
    ///   - remote: The remote source for the complete snapshot.
    ///   - mutate: The handler for the bucket's operation type, if configured.
    public convenience init(
        _ keySpace: Space,
        staleAfter: Duration? = nil,
        local: LocalSource<Space> = .inMemory(),
        remote: RemoteSource<Space, Remote>,
        mutate: Mutate<Operation, Space>?
    ) where Remote: RemoteLoadingKind {
        self.init(
            keySpace,
            staleAfter: staleAfter,
            now: { .now },
            local: local,
            remote: remote,
            mutate: mutate
        )
    }

    convenience init(
        _ keySpace: Space,
        staleAfter: Duration? = nil,
        now: @escaping @MainActor @Sendable () -> ContinuousClock.Instant,
        local: LocalSource<Space> = .inMemory(),
        remote: RemoteSource<Space, Remote>,
        mutate: Mutate<Operation, Space>? = nil
    ) where Remote: RemoteLoadingKind {
        self.init(keySpace, local: local, remote: remote, mutate: mutate, staleAfter: staleAfter, now: now)
    }

    private init(
        _ keySpace: Space,
        local: LocalSource<Space>,
        remote: RemoteSource<Space, Remote>?,
        mutate: Mutate<Operation, Space>?,
        staleAfter: Duration?,
        now: @escaping @MainActor @Sendable () -> ContinuousClock.Instant
    ) {
        precondition(
            staleAfter.map { $0 >= .zero } ?? true,
            "staleAfter must be nonnegative."
        )
        let binding = local.bind(keySpace)
        let logIdentity = BucketLogIdentity(
            namespace: keySpace.namespace,
            version: keySpace.version
        )
        self.keySpace = keySpace
        self.staleAfter = staleAfter
        self.now = now
        self.logIdentity = logIdentity
        remoteSource = remote
        mutationHandler = mutate
        persistence = LocalPersistenceCoordinator(
            access: binding.access,
            keySpace: keySpace,
            logIdentity: logIdentity
        )
        if let initialSnapshot = binding.initialSnapshot {
            latestUpdate = .result(.success(initialSnapshot))
        }

        continuumDebug(
            .bucketConfigured(
                logIdentity,
                localSources: 1,
                writableSources: 1,
                hasRemote: remoteSource != nil,
                paginated: remoteSource?.isPaginated == true,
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

    deinit {
        for entry in entryTasks.values { entry.task.cancel() }
        inFlight?.task.cancel()
        localInFlight?.cancel()
        pageInFlight?.task.cancel()
        for cancel in mutationCancellations.values {
            cancel()
        }
        invalidationTask?.cancel()
    }

    /// The snapshot loading state and the latest load failure.
    public var state: LoadState {
        LoadState(isLoading: isLoading, isLoaded: isLoaded, loadError: loadError)
    }

    /// Whether a full snapshot load is active for this bucket.
    public var isLoading: Bool {
        loading || readingLocal
    }

    /// Whether the bucket has established a complete snapshot.
    ///
    /// A successful empty indexed snapshot sets this property to `true`.
    public var isLoaded: Bool {
        snapshot != nil
    }

    /// The latest snapshot or page load failure, including persistence errors.
    ///
    /// Publishing a local hit clears a local read error and preserves a remote
    /// load error. A successful remote snapshot or page load clears the error.
    /// Entry loads preserve the error. Reset clears it.
    /// Compositions report this failure through ``Composition/error``.
    public var loadError: (any Error)? { loadFailure?.error }

    /// Returns a published member without starting a load.
    ///
    /// - Parameter input: The key for the value to read.
    public func value(for input: Space.Input) -> Space.Value? {
        guard let snapshot = snapshot else { return nil }
        return keySpace.value(for: input, in: snapshot)
    }

    /// Returns a published member.
    public subscript(input: Space.Input) -> Space.Value? {
        value(for: input)
    }

    /// The current observable result or reset, initially `.reset`.
    ///
    /// An established snapshot remains a success when a full load fails. Read
    /// ``loadError`` for the failure. A load can publish a failure when no
    /// snapshot is available. Starting a retry preserves that
    /// outcome until the load publishes a new result or the partition is reset.
    public var latest: Update<Space.Snapshot> { latestUpdate }

    /// Loads the complete snapshot using automatic source selection.
    ///
    /// Automatic loads read the local source and fetch remotely on a miss or
    /// when validation is due, if a remote source exists. Remote snapshots
    /// are stored before publication.
    ///
    /// Read ``latest`` after loading. A published local miss clears the snapshot
    /// and load error. An empty collection is a present snapshot.
    /// - Throws: A source, persistence, or cancellation error.
    public func load() async throws {
        _ = try await loadSnapshot(using: .automatic)
    }

    private func loadSnapshot(using policy: LoadPolicy) async throws -> Space.Snapshot? {
        try Task.checkCancellation()
        return try await ContinuumLogContext.withOperation {
            continuumDebug(
                .loadRequested(
                    logIdentity,
                    policy: policy,
                    established: isLoaded
                )
            )
            switch policy {
            case .automatic:
                return try await loadAutomatic()
            case .local:
                return try await loadLocal()
            case .remote:
                guard let remoteSource else {
                    preconditionFailure("An explicit remote load requires a remote source.")
                }
                return try await loadRemote(from: remoteSource)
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
        _ = try? await loadSnapshot(using: policy)
    }

    var hasRemoteSource: Bool { remoteSource != nil }

    var localLoadError: (any Error)? {
        guard case .local(let error) = loadFailure else { return nil }
        return error
    }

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
        let prepare: @MainActor () -> MutationAction<Space>?
        if let handler = mutationHandler?.plan {
            prepare = { handler(operation).execute }
        } else if let direct = operation as? MutationAction<Space> {
            prepare = { direct }
        } else {
            throw ContinuumError.missingMutationHandler(namespace: keySpace.namespace)
        }
        let queued = enqueue(kind: .mutate) { [self] epoch in
            guard let action = prepare() else {
                try Task.checkCancellation()
                return MutationResult.completed
            }
            return try await performMutation(epoch: epoch, action)
        }
        return try await finish(queued)
    }

    /// Runs a mutation for callers that require a `Void` return type.
    @_disfavoredOverload
    public func mutate(_ operation: Operation) async throws {
        let _: MutationResult = try await mutate(operation)
    }

    /// Clears the snapshot, separately loaded entries, load error, freshness,
    /// pagination, and writable local data.
    ///
    /// Reset differs from an established empty indexed snapshot: reset makes
    /// ``isLoaded`` false, while a loaded `[]` is a known successful snapshot.
    /// Reset revokes ownership from earlier work and clears the published
    /// snapshot before suspending. It removes local data after outstanding
    /// local writes finish. Failure or cancellation restores the previous
    /// publication and attempts to restore the prior local value.
    ///
    /// - Throws: An error raised by a writable ``LocalSource``. Cancellation
    ///   and source-generation checks prevent superseded work from publishing.
    public func reset() async throws {
        try Task.checkCancellation()
        let queued = ContinuumLogContext.withOperation {
            let previousSnapshot = snapshotCheckpoint
            let previousLoadFailure = loadFailure

            logSupersededWork(replacement: BucketMutationKind.resetLocal.rawValue)
            supersedeMutations()
            supersedeSourceWork()
            let ownership = MutationOwnership(epoch: mutationEpoch, generation: generation)
            loadFailure = nil
            publishMutation(nil)

            return enqueue(kind: .resetLocal) { [self] _ in
                var storedSnapshot: Space.Snapshot??
                do {
                    try requireCurrent(ownership)
                    // Clearing the source is still useful if its read fails.
                    do {
                        storedSnapshot = .some(try await persistence.read())
                    } catch {
                        try requireCurrent(ownership)
                    }
                    try requireCurrent(ownership)
                    try await persistence.persist(nil)
                    try requireCurrent(ownership)
                    hasUnpersistedConfirmation = false
                } catch {
                    guard ownsState(ownership) else { throw CancellationError() }
                    let failure: any Error = Task.isCancelled ? CancellationError() : error
                    loadFailure = previousLoadFailure
                    await rollback(to: previousSnapshot, storedSnapshot: storedSnapshot, ownership: ownership)
                    throw failure
                }
            }
        }
        try await finish(queued)
    }
}

extension Bucket: UpdateSource, LoadableSource, CompositionResetSource, SnapshotLoadErrorSource {}

public extension Bucket where Remote: RemoteLoadingKind {
    /// Loads the complete snapshot with an explicit source policy.
    ///
    /// A local read can return while an active refresh or an unpersisted
    /// confirmed edit owns publication. Remote loads store the snapshot before
    /// publishing it.
    ///
    /// - Parameter policy: How to select and refresh the snapshot.
    /// - Throws: A source, persistence, or cancellation error.
    func load(using policy: LoadPolicy) async throws {
        _ = try await loadSnapshot(using: policy)
    }
}

public extension Bucket where Space.Input == SingletonInput {
    /// The current singleton value without starting a load.
    var value: Space.Value? {
        value(for: .shared)
    }
}

public extension Bucket where Space: IndexedKeySpace {
    /// The stored inputs in storage order.
    var keys: [Space.Input] {
        guard let snapshot else { return [] }
        return keySpace.inputs(in: snapshot)
    }

    /// The stored values in storage order.
    var values: [Space.Value] {
        guard let snapshot else { return [] }
        return keySpace.values(in: snapshot)
    }

    /// The stored key-value pairs in storage order.
    ///
    /// The returned array is an observation-tracked snapshot.
    var elements: [(key: Space.Input, value: Space.Value)] {
        guard let snapshot else { return [] }
        return zip(
            keySpace.inputs(in: snapshot),
            keySpace.values(in: snapshot)
        ).map { key, value in
            (key: key, value: value)
        }
    }

    /// The number of entries in the current snapshot.
    var count: Int {
        values.count
    }

    /// Whether the bucket currently exposes no entries.
    ///
    /// Use ``isLoaded`` to distinguish a successful empty snapshot from a
    /// bucket that has not established a snapshot.
    var isEmpty: Bool {
        values.isEmpty
    }
}

public extension Bucket where Remote: PaginatedRemoteKind {
    /// The current page navigation state.
    var pagination: PaginationState<Remote> {
        PaginationState(
            isLoading: loadingPageDirection != nil,
            hasNextPage: hasNextPage,
            hasPreviousPage: paginationCheckpoint?.previous != nil
        )
    }

    /// Whether the next page is currently loading.
    var isLoadingNextPage: Bool {
        loadingPageDirection == .next
    }

    /// Whether the current snapshot has a cursor for another remote page.
    var hasNextPage: Bool {
        paginationCheckpoint?.next != nil
    }

    /// Loads the next remote page with the source's pagination mode.
    ///
    /// Concurrent calls for the same cursor share one source operation. Page
    /// work waits for pending mutations and resets before capturing its base
    /// snapshot. A later mutation supersedes an active page when it begins editing.
    /// A request in the opposite direction supersedes the active page if it has
    /// a destination. When there is no next cursor, the current snapshot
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

public extension Bucket where Remote: BidirectionalRemoteKind {
    /// Whether the previous page is currently loading.
    var isLoadingPreviousPage: Bool {
        loadingPageDirection == .previous
    }

    /// Whether the current snapshot has a cursor for a preceding page.
    var hasPreviousPage: Bool {
        paginationCheckpoint?.previous != nil
    }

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

private extension Bucket {
    var snapshot: Space.Snapshot? { latestUpdate.snapshot }

    private var snapshotCheckpoint: SnapshotCheckpoint {
        SnapshotCheckpoint(
            update: latestUpdate,
            lastRemoteLoad: lastRemoteLoad,
            pagination: paginationCheckpoint,
            hasUnpersistedConfirmation: hasUnpersistedConfirmation
        )
    }

    private func publishFailure(_ failure: LoadFailure) {
        loadFailure = failure
        latestUpdate = snapshot.map { .result(.success($0)) } ?? .result(.failure(failure.error))
    }

    var currentOperationID: String {
        ContinuumLogContext.operationID
            ?? ContinuumLogContext.makeIdentifier()
    }

    func snapshotCount(_ snapshot: Space.Snapshot) -> Int {
        keySpace.values(in: snapshot).count
    }

    func logSupersededWork(replacement: String) {
        let replacementOperationID = currentOperationID
        if let inFlight {
            ContinuumLogContext.withOperationID(inFlight.operationID) {
                continuumDebug(
                    .operationSuperseded(
                        logIdentity,
                        operation: "load",
                        replacement: replacement,
                        replacementOperationID: replacementOperationID
                    )
                )
            }
        }
        if let pageInFlight {
            ContinuumLogContext.withOperationID(pageInFlight.operationID) {
                continuumDebug(
                    .operationSuperseded(
                        logIdentity,
                        operation: pageInFlight.direction.operation,
                        replacement: replacement,
                        replacementOperationID: replacementOperationID
                    )
                )
            }
        }
    }

    private struct MutationOwnership {
        let epoch: UInt
        let generation: UInt?
    }

    private func ownsState(_ ownership: MutationOwnership) -> Bool {
        guard mutationEpoch == ownership.epoch else { return false }
        return ownership.generation.map { $0 == generation } ?? true
    }

    private func requireCurrent(_ ownership: MutationOwnership) throws {
        try Task.checkCancellation()
        guard ownsState(ownership) else { throw CancellationError() }
    }

    private func supersedeMutations() {
        mutationEpoch &+= 1
        for (identifier, cancel) in mutationCancellations where identifier != runningMutation {
            cancel()
        }
        mutationCancellations.removeAll()
        mutationTail = nil
        runningMutation = nil
    }

    private func finishMutation(_ identifier: UInt) {
        mutationCancellations[identifier] = nil
        if runningMutation == identifier { runningMutation = nil }
        if mutationIdentifier == identifier { mutationTail = nil }
    }

    func waitForMutations() async throws {
        let epoch = mutationEpoch
        try Task.checkCancellation()
        while let pending = mutationTail {
            await pending()
            try Task.checkCancellation()
            guard mutationEpoch == epoch else { throw CancellationError() }
        }
    }

    private func enqueue<Value: Sendable>(
        kind: BucketMutationKind,
        operation: @escaping @MainActor (UInt) async throws -> Value
    ) -> QueuedMutation<Value> {
        ContinuumLogContext.withOperation {
            let epoch = mutationEpoch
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
                guard let self, mutationEpoch == epoch else {
                    throw CancellationError()
                }

                // Reset has already cleared memory and owns its cancellation rollback.
                if kind != .resetLocal { try Task.checkCancellation() }
                if kind == .mutate { runningMutation = identifier }
                return try await operation(epoch)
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
                        count: snapshot.map(snapshotCount) ?? 0,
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
        epoch: UInt,
        _ operation: (Mutation<Space>) async throws -> Void
    ) async throws -> MutationResult {
        var ownership = MutationOwnership(epoch: epoch, generation: nil)
        var rollbackPoint: SnapshotCheckpoint?
        var hasUnconfirmedEdit = false
        var storedRollbackPoint: Space.Snapshot?

        let mutation = Mutation(
            keySpace: keySpace,
            read: { [weak self] in self?.snapshot },
            ownsState: { [weak self] in self?.ownsState(ownership) == true },
            publish: { [weak self] publication in
                guard let self, ownsState(ownership) else { throw CancellationError() }

                let snapshot: Space.Snapshot?
                let isOptimistic: Bool
                switch publication {
                case .acknowledged:
                    rollbackPoint = snapshotCheckpoint
                    hasUnconfirmedEdit = false
                    return
                case .optimistic(let optimistic):
                    try Task.checkCancellation()
                    snapshot = optimistic
                    isOptimistic = true
                case .confirmed(let confirmed):
                    snapshot = confirmed
                    isOptimistic = false
                }

                if ownership.generation == nil {
                    // A read may have published while the handler was awaiting its endpoint.
                    rollbackPoint = snapshotCheckpoint
                    logSupersededWork(replacement: BucketMutationKind.mutate.rawValue)
                    supersedeSourceWork()
                    loading = false
                    ownership = MutationOwnership(epoch: epoch, generation: generation)
                }

                if isOptimistic {
                    if !hasUnconfirmedEdit {
                        storedRollbackPoint = try await persistence.read()
                        try requireCurrent(ownership)
                    }
                } else if snapshot != nil, hasUnconfirmedEdit, self.snapshot == nil {
                    // A replacement can restore the page cursor hidden by an optimistic clear.
                    paginationCheckpoint = rollbackPoint?.pagination
                }
                hasUnconfirmedEdit = isOptimistic

                let normalized = snapshot.map(keySpace.normalized)
                if !isOptimistic { hasUnpersistedConfirmation = true }
                publishMutation(normalized)
                defer {
                    if !isOptimistic, ownsState(ownership) {
                        rollbackPoint = snapshotCheckpoint
                    }
                }
                try await persistence.persist(normalized)
                if ownsState(ownership) { hasUnpersistedConfirmation = false }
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
            if hasUnconfirmedEdit, let rollbackPoint {
                await rollback(to: rollbackPoint, storedSnapshot: .some(storedRollbackPoint), ownership: ownership)
            }
            throw failure
        }
    }

    private func replaceEntry(_ value: Space.Value, ownership: MutationOwnership) async throws {
        try requireCurrent(ownership)
        let id = keySpace.input(for: value)
        let lastPersistingPage = lastPersistingPage
        var storedSnapshot = try await persistence.read()
        try requireCurrent(ownership)
        // Let a page that reached storage publish before patching its entries.
        if let pageInFlight, pageInFlight.identifier == self.lastPersistingPage {
            _ = await pageInFlight.task.result
            try requireCurrent(ownership)
        }
        if lastPersistingPage != self.lastPersistingPage {
            storedSnapshot = try await persistence.read()
            try requireCurrent(ownership)
        }
        guard let storedSnapshot, keySpace.value(for: id, in: storedSnapshot) != nil else { return }

        // A pending page captured an older collection. Keep its cursor for retry.
        cancelPageWork()
        // Local reads can still return their results while this entry claims publication.
        publicationRevision &+= 1
        let updated = keySpace.storing(value, in: storedSnapshot)
        do {
            try await persistence.persistBeforePublication(updated)
            try requireCurrent(ownership)
            persistence.persistWithPublication(updated)
            if let snapshot, keySpace.value(for: id, in: snapshot) != nil {
                latestUpdate = .result(.success(keySpace.storing(value, in: snapshot)))
            }
        } catch {
            if ownsState(ownership) {
                try? await persistence.persist(storedSnapshot, restoring: true)
            }
            throw error
        }
    }

    private func publishMutation(_ snapshot: Space.Snapshot?) {
        loading = false
        if let snapshot {
            latestUpdate = .result(.success(snapshot))
        } else {
            lastRemoteLoad = nil
            paginationCheckpoint = nil
            // An explicit reset also invalidates derived entries when this bucket is empty.
            resetRevision &+= 1
            latestUpdate = .reset
        }
    }

    private func rollback(
        to previous: SnapshotCheckpoint,
        storedSnapshot: Space.Snapshot??,
        ownership: MutationOwnership
    ) async {
        guard ownsState(ownership) else { return }

        hasUnpersistedConfirmation = previous.hasUnpersistedConfirmation
        lastRemoteLoad = previous.lastRemoteLoad
        loading = false
        if snapshot == nil {
            paginationCheckpoint = previous.pagination
        }
        latestUpdate = previous.update
        if let storedSnapshot {
            try? await persistence.persist(storedSnapshot, restoring: true)
        }
    }

    func invalidate() async {
        await ContinuumLogContext.withOperation {
            continuumDebug(.invalidationReceived(logIdentity))
            // Reset logs the failure. Keep the sequence alive for later events.
            try? await reset()
        }
    }

    func logInvalidationFailure(_ error: any Error) {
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

    func loadAutomatic() async throws -> Space.Snapshot? {
        try await waitForMutations()
        let freshness = snapshotFreshness
        if freshness.requiresRemoteValidation, let remoteSource {
            continuumDebug(.loadRequiresValidation(logIdentity, freshness: freshness))
            return try await loadValidatingRemote(from: remoteSource)
        }
        let memoryHit = hasUnpersistedConfirmation ? snapshot : persistence.inMemorySnapshot
        if let memoryHit {
            continuumDebug(
                .loadReturnedMemory(
                    logIdentity,
                    count: snapshotCount(memoryHit),
                    freshness: freshness
                )
            )
            return memoryHit
        }
        if hasUnpersistedConfirmation {
            return nil
        }

        if let inFlight {
            continuumDebug(
                .loadJoined(
                    logIdentity,
                    activeOperationID: inFlight.operationID
                )
            )
            return try await resolve(inFlight)?.snapshot
        }

        let flight = makeLoadFlight(.automatic)
        return try await resolve(flight)?.snapshot
    }

    func loadLocal() async throws -> Space.Snapshot? {
        try await waitForMutations()
        let task = localInFlight ?? makeLocalFlight()
        return try loadResult(await task.result)
    }

    private func makeLocalFlight() -> Task<Space.Snapshot?, any Error> {
        let generation = generation
        let revision = publicationRevision
        let mayPublish = inFlight == nil && pageInFlight == nil && !hasUnpersistedConfirmation
        let persistence = persistence
        let keySpace = keySpace
        let task = Task<Space.Snapshot?, any Error> { [weak self] in
            let result: Result<Space.Snapshot?, any Error>
            do {
                result = .success(try await persistence.read().map(keySpace.normalized))
            } catch {
                result = .failure(error)
            }
            guard let self, self.generation == generation else { throw CancellationError() }
            localInFlight = nil
            readingLocal = false
            try Task.checkCancellation()
            if mayPublish, publicationRevision == revision, inFlight == nil, pageInFlight == nil {
                switch result {
                case .success(.some(let snapshot)):
                    publishLocalHit(snapshot)
                case .success(nil):
                    publishLocalMiss()
                case .failure(let error):
                    publishFailure(.local(error))
                    logLoadFailure(error, operation: "load")
                }
            }
            return try result.get()
        }
        localInFlight = task
        readingLocal = true
        return task
    }

    private func publishLocalHit(_ snapshot: Space.Snapshot) {
        switch loadFailure {
        case .local?:
            loadFailure = nil
        case .remote?, nil:
            break
        }
        latestUpdate = .result(.success(snapshot))
    }

    private func publishLocalMiss() {
        loading = false
        loadFailure = nil
        if snapshot != nil {
            publishMutation(nil)
        } else if case .result(.failure) = latestUpdate {
            // Clear the failure without invalidating entries resolved independently.
            latestUpdate = .reset
        }
    }

    private var snapshotFreshness: SnapshotFreshness {
        guard let staleAfter else { return .unlimited }
        guard let lastRemoteLoad else { return .unvalidated(staleAfter: staleAfter) }
        return .validated(age: lastRemoteLoad.duration(to: now()), staleAfter: staleAfter)
    }

    private func loadValidatingRemote(from source: RemoteSource<Space, Remote>) async throws -> Space.Snapshot? {
        try await waitForMutations()

        if let pageInFlight {
            let replacementOperationID = currentOperationID
            ContinuumLogContext.withOperationID(pageInFlight.operationID) {
                continuumDebug(
                    .operationSuperseded(
                        logIdentity,
                        operation: pageInFlight.direction.operation,
                        replacement: "local-then-remote-load",
                        replacementOperationID: replacementOperationID
                    )
                )
            }
        }
        cancelPageWork()

        if let current = inFlight {
            continuumDebug(
                .loadJoined(
                    logIdentity,
                    activeOperationID: current.operationID
                )
            )
            inFlight?.continuesToRemote = true
            return try await resolve(current)?.snapshot
        }

        let plan: LoadPlan = hasUnpersistedConfirmation ? .remote(source) : .validate
        if !plan.readsLocal { nextGeneration() }
        let flight = makeLoadFlight(plan)
        return try await resolve(flight)?.snapshot
    }

    private func loadRemote(from source: RemoteSource<Space, Remote>) async throws -> Space.Snapshot? {
        let epoch = mutationEpoch
        repeat {
            try await waitForMutations()
            guard mutationEpoch == epoch else { throw CancellationError() }
        } while mutationTail != nil
        logSupersededWork(replacement: "remote-load")
        supersedeSourceWork()
        let flight = makeLoadFlight(.remote(source))
        return try await resolve(flight)?.snapshot
    }

    private func makeLoadFlight(_ plan: LoadPlan) -> InFlight {
        let keySpace = keySpace
        let persistence = persistence
        let logIdentity = logIdentity
        let operationID = currentOperationID
        let task = Task<LoadOutcome?, any Error> {
            switch plan {
            case .automatic, .validate:
                return try await persistence.read().map {
                    LoadOutcome(snapshot: keySpace.normalized($0), origin: .local)
                }
            case .remote(let source):
                return try await Self.remoteOutcome(
                    from: source,
                    keySpace: keySpace,
                    persistence: persistence,
                    logIdentity: logIdentity
                )
            }
        }
        let continuesToRemote = if case .validate = plan { true } else { false }
        let flight = InFlight(
            epoch: mutationEpoch,
            generation: generation,
            plan: plan,
            publicationRevision: publicationRevision,
            operationID: operationID,
            task: task,
            continuesToRemote: continuesToRemote
        )
        completedLoad = nil
        inFlight = flight
        loading = true
        return flight
    }

    private static func remoteOutcome(
        from source: RemoteSource<Space, Remote>,
        keySpace: Space,
        persistence: LocalPersistenceCoordinator<Space>,
        logIdentity: BucketLogIdentity
    ) async throws -> LoadOutcome {
        continuumDebug(.remoteSourceStarted(logIdentity))
        try Task.checkCancellation()
        let remote = try await source.operation()
        try Task.checkCancellation()
        let snapshot = keySpace.normalized(remote.snapshot)
        try await persistence.persistBeforePublication(snapshot)
        try Task.checkCancellation()
        return LoadOutcome(
            snapshot: snapshot,
            origin: .remote,
            pages: remote.pages
        )
    }

    private func resolve(_ initialFlight: InFlight) async throws -> LoadOutcome? {
        var flight = initialFlight
        while true {
            let result = await flight.task.result
            guard mutationEpoch == initialFlight.epoch else { throw CancellationError() }
            guard generation == flight.generation else {
                if let replacement = completedLoad {
                    return try loadResult(replacement)
                }
                guard let replacement = inFlight else { throw CancellationError() }
                flight = replacement
                continue
            }

            // Consecutive local flights can share a generation.
            guard inFlight?.task == flight.task else { return try loadResult(result) }

            if flight.plan.readsLocal, case .success(let local) = result, let remoteSource,
               local == nil || inFlight?.continuesToRemote == true {
                if let local, publicationRevision == flight.publicationRevision {
                    publishCached(local.snapshot, operationID: flight.operationID)
                }
                nextGeneration(preservingWaitingEntries: true)
                cancelPageWork()
                flight = ContinuumLogContext.withOperationID(flight.operationID) {
                    makeLoadFlight(.remote(remoteSource))
                }
                continue
            }

            finishLoad(result, flight: flight)
            return try loadResult(result)
        }
    }

    private func loadResult<Value>(_ result: Result<Value, any Error>) throws -> Value {
        try Task.checkCancellation()
        return try result.get()
    }

    func nextGeneration(preservingWaitingEntries: Bool = false) {
        localInFlight?.cancel()
        localInFlight = nil
        readingLocal = false
        for (id, entry) in entryTasks where !preservingWaitingEntries || entry.isFetching {
            entry.task.cancel()
            entryTasks[id] = nil
        }
        completedLoad = nil
        generation &+= 1
    }

    func supersedeSourceWork() {
        inFlight?.task.cancel()
        nextGeneration()
        inFlight = nil
        cancelPageWork()
    }

    private func publishCached(_ snapshot: Space.Snapshot, operationID: String) {
        publishLocalHit(snapshot)
        ContinuumLogContext.withOperationID(operationID) {
            continuumDebug(
                .cachedSnapshotPublished(
                    logIdentity,
                    count: snapshotCount(snapshot)
                )
            )
        }
    }

    private func finishLoad(_ result: Result<LoadOutcome?, any Error>, flight: InFlight) {
        inFlight = nil
        completedLoad = result
        loading = false

        ContinuumLogContext.withOperationID(flight.operationID) {
            // Entry reconciliation or a page can claim publication during the local read.
            if flight.plan.readsLocal, publicationRevision != flight.publicationRevision {
                if case .failure(let error) = result { logLoadFailure(error, operation: "load") }
                return
            }
            switch result {
            case .success(.some(let outcome)):
                if outcome.origin == .remote {
                    persistence.persistWithPublication(outcome.snapshot)
                    hasUnpersistedConfirmation = false
                    lastRemoteLoad = now()
                    paginationCheckpoint = outcome.pages
                    loadFailure = nil
                    latestUpdate = .result(.success(outcome.snapshot))
                } else {
                    publishLocalHit(outcome.snapshot)
                }
                continuumDebug(.loadCompleted(
                    logIdentity,
                    origin: outcome.origin.debugName,
                    count: snapshotCount(outcome.snapshot),
                    hasNextPage: outcome.pages?.next != nil
                ))
            case .success(nil):
                publishLocalMiss()
            case .failure(let error):
                publishFailure(flight.plan.readsLocal ? .local(error) : .remote(error))
                logLoadFailure(error, operation: "load")
            }
        }
    }

    func logLoadFailure(_ error: any Error, operation: String) {
        if error is CancellationError {
            continuumDebug(.operationCancelled(logIdentity, operation: operation))
        } else {
            continuumDebug(.operationFailed(logIdentity, operation: operation, error: error))
        }
    }

    func cancelPageWork() {
        pageInFlight?.task.cancel()
        setPageFlight(nil)
    }

    // Keep the task accessible to deinit while observing its active direction.
    private func setPageFlight(_ flight: PageFlight?) {
        pageInFlight = flight
        loadingPageDirection = flight?.direction
    }
}

private extension Bucket where Remote: PaginatedRemoteKind {
    private func loadPage(_ direction: PageDirection) async throws {
        try await waitForMutations()

        if let current = inFlight {
            continuumDebug(.paginationWaitingForLoad(logIdentity, activeOperationID: current.operationID))
            _ = try await resolve(current)
            try await waitForMutations()
        }

        if let current = pageInFlight, current.direction == direction {
            continuumDebug(.paginationJoined(
                logIdentity, activeOperationID: current.operationID, direction: direction.rawValue
            ))
            return try loadResult(await current.task.result)
        }

        guard let pages = paginationCheckpoint, let establishedSnapshot = snapshot else {
            let error = ContinuumError.initialPageNotLoaded(namespace: keySpace.namespace)
            recordPageFailure(error, direction: direction)
            throw error
        }

        let fetch = direction == .next ? pages.next : pages.previous
        guard let fetch else {
            continuumDebug(.paginationExhausted(
                logIdentity, count: snapshotCount(establishedSnapshot), direction: direction.rawValue
            ))
            return
        }

        if let current = pageInFlight {
            let replacementOperationID = currentOperationID
            ContinuumLogContext.withOperationID(current.operationID) {
                continuumDebug(.operationSuperseded(
                    logIdentity,
                    operation: current.direction.operation,
                    replacement: direction.operation,
                    replacementOperationID: replacementOperationID
                ))
            }
            current.task.cancel()
        }
        let flight = makePageFlight(direction, fetch: fetch, applying: pages.apply, to: establishedSnapshot)
        try loadResult(await flight.task.result)
    }

    private func makePageFlight(
        _ direction: PageDirection,
        fetch: @escaping RemotePageLinks<Space>.Fetch,
        applying apply: @escaping @Sendable (Space.Snapshot, Space.Snapshot) -> Space.Snapshot,
        to establishedSnapshot: Space.Snapshot
    ) -> PageFlight {
        pageIdentifier &+= 1
        let identifier = pageIdentifier
        let keySpace = keySpace
        let persistence = persistence
        let operationID = currentOperationID
        let task = Task<Void, any Error> { [weak self] in
            do {
                try Task.checkCancellation()
                let page = try await fetch()
                try Task.checkCancellation()
                let snapshot = keySpace.normalized(apply(establishedSnapshot, page.snapshot))
                self?.lastPersistingPage = identifier
                try await persistence.persistPage(snapshot) { [weak self] in
                    try Task.checkCancellation()
                    guard let self, pageInFlight?.identifier == identifier else { throw CancellationError() }
                    setPageFlight(nil)
                    persistence.persistWithPublication(snapshot)
                    hasUnpersistedConfirmation = false
                    paginationCheckpoint = page.pages
                    loadFailure = nil
                    latestUpdate = .result(.success(snapshot))
                    continuumDebug(.paginationCompleted(
                        logIdentity,
                        count: snapshotCount(snapshot),
                        hasNextPage: page.pages?.next != nil,
                        direction: direction.rawValue
                    ))
                }
            } catch {
                guard let self, pageInFlight?.identifier == identifier else { throw CancellationError() }
                setPageFlight(nil)
                recordPageFailure(error, direction: direction)
                throw error
            }
        }
        let flight = PageFlight(direction: direction, identifier: identifier, operationID: operationID, task: task)
        setPageFlight(flight)
        return flight
    }

    private func recordPageFailure(_ error: any Error, direction: PageDirection) {
        // A retained snapshot replay must not invalidate an overlapping read's publication.
        if inFlight != nil || localInFlight != nil {
            loadFailure = .remote(error)
        } else {
            publishFailure(.remote(error))
        }
        logLoadFailure(error, operation: direction.operation)
    }
}


extension Bucket: AsyncSequence {
    /// The result or reset emitted by this bucket.
    public typealias Element = Update<Space.Snapshot>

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

public extension Bucket where Space: IndexedKeySpace {
    /// Loads and returns one indexed entry.
    ///
    /// Checks the published snapshot, then the local source. On a miss, uses
    /// `loadEntry:` when configured. Skips storage while a confirmed mutation
    /// is unpersisted. Entry lookups leave ``loadError`` intact.
    ///
    /// - Parameter id: The index to load.
    /// - Returns: The matching value.
    /// - Throws: A missing local entry when there is no remote entry loader,
    ///   a mismatched response ID, or a source, persistence, or cancellation error.
    func load(id: Space.Input) async throws -> Space.Value {
        try await loadEntryValue(id: id, using: .automatic)
    }
}

public extension Bucket where Space: IndexedKeySpace, Remote: RemoteEntryLoadingKind {
    /// Loads and returns one indexed entry using the selected source.
    ///
    /// `.automatic` checks the published snapshot, local source, and entry
    /// loader in order. `.local` reads directly from storage. `.remote`
    /// starts with the entry loader. A fetched value replaces a matching
    /// member in storage and updates it in the published snapshot if present
    /// there as well. Entry lookups leave ``loadError`` intact.
    ///
    /// - Parameters:
    ///   - id: The index to load.
    ///   - policy: How to find the entry.
    /// - Returns: The matching value.
    /// - Throws: A missing local entry for `.local`, a mismatched response ID,
    ///   or a source, persistence, or cancellation error.
    func load(id: Space.Input, using policy: LoadPolicy) async throws -> Space.Value {
        try await loadEntryValue(id: id, using: policy)
    }
}

private extension Bucket where Space: IndexedKeySpace {
    func loadEntryValue(id: Space.Input, using policy: LoadPolicy) async throws -> Space.Value {
        try Task.checkCancellation()
        if policy == .local {
            try await waitForMutations()
            guard let value = try await readLocalEntry(id, generation: generation) else {
                throw ContinuumError.missingLocalData(namespace: keySpace.namespace)
            }
            return value
        }
        if policy == .automatic, let value = self[id] { return value }
        let task: Task<Space.Value, any Error>
        if policy == .remote { entryTasks[id]?.task.cancel() }
        if policy == .automatic, let existing = entryTasks[id]?.task {
            task = existing
        } else {
            task = Task { @MainActor [weak self] in
                try Task.checkCancellation()
                guard let self else { throw CancellationError() }
                try await waitForMutations()
                if let flight = inFlight {
                    // Settle the snapshot load before looking up the entry independently.
                    _ = try? await resolve(flight)
                    try await waitForMutations()
                }
                try Task.checkCancellation()
                let generation = generation
                if policy == .automatic {
                    if let value = self[id] { return value }
                    if !hasUnpersistedConfirmation,
                       let value = try await readLocalEntry(id, generation: generation) {
                        return value
                    }
                }
                guard let loader = remoteSource?.loadEntry else {
                    throw ContinuumError.missingLocalData(namespace: keySpace.namespace)
                }
                entryTasks[id]?.isFetching = true
                let value = try await loader(id)
                try Task.checkCancellation()
                guard self.generation == generation else { throw CancellationError() }
                guard keySpace.input(for: value) == id else {
                    throw ContinuumError.mismatchedEntryIdentity(namespace: keySpace.namespace)
                }
                let queued = enqueue(kind: .loadEntry) { [self] epoch in
                    try await replaceEntry(value, ownership: .init(epoch: epoch, generation: generation))
                }
                try await finish(queued)
                try Task.checkCancellation()
                guard self.generation == generation else { throw CancellationError() }
                return value
            }
            entryTasks[id] = EntryFlight(task: task)
        }
        defer { if entryTasks[id]?.task == task { entryTasks[id] = nil } }
        return try loadResult(await task.result)
    }

    func readLocalEntry(_ id: Space.Input, generation: UInt) async throws -> Space.Value? {
        let result: Result<Space.Snapshot?, any Error>
        do {
            result = .success(try await persistence.read())
        } catch {
            result = .failure(error)
        }
        try Task.checkCancellation()
        guard self.generation == generation else { throw CancellationError() }
        return try result.get().flatMap { keySpace.value(for: id, in: keySpace.normalized($0)) }
    }
}
