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
/// snapshot type. For ordered lookup by ID use an `IdentifiedArray` snapshot.
/// Supply a ``MutationSet`` to call named edits directly, as in `posts.create(draft)`.
/// A ``RemoteMutationSet`` requires a remote snapshot or page provider.
/// Omitting `mutations:` infers `Never` and hides that capability.
///
/// Pass `invalidationKey: { session.generation }` to reset when an equatable
/// value changes. The bucket observes dependencies and checks the key on
/// the main actor before reads, operations and publication. Use a cheap, pure
/// expression that returns a stable value. A change discards any seed and
/// performs the same storage cleanup as ``reset()`` without starting a load.
/// Use a stored generation if the key could change back between checks.
/// Return a value snapshot, such as a stored UUID or an integer. A plain
/// property is checked on access and cannot trigger an idle reset. Keep all
/// dependencies observable for automatic checks while the bucket is idle.
/// A reset cannot retract buffered updates or guarantee removal of stored rows.
///
/// Pass a bucket as `any Source<Snapshot>` to consumers that only observe
/// and load it. Add ``LocalLoading`` or ``RemoteLoading`` for explicit policies,
/// ``Paginating`` for forward navigation, ``Mutating`` for typed edits and
/// ``Resetting`` to discard the published state.
@MainActor
@Observable
public final class Bucket<Snapshot: Sendable, Operations: Sendable, Loading: BucketLoadingKind>: Sendable {
    private typealias Fetch = LoadedSnapshot<Snapshot>.Fetch
    private typealias Mutations = MutationQueue<RollbackPoint>

    // A full fetch establishes validation and, for paginated buckets,
    // a position. A missing next fetch means the last page was reached.
    private struct Checkpoint {
        let validatedAt: ContinuousClock.Instant
        let next: Fetch?
    }

    // Everything that must be restored together when an edit fails.
    private struct Publication {
        var value: Availability<Snapshot> = .unavailable
        var loadFailure: LoadFailure?
        var checkpoint: Checkpoint?
        var hasUnpersistedConfirmation = false
    }

    // A reset can take ownership while an optimistic write is suspended.
    // Share its checkpoint so the writer can record a successful commit.
    @MainActor
    private final class RollbackPoint {
        let publication: Publication
        // nil means no value captured. A stored absence is .some(.unavailable).
        var storedValue: Availability<Snapshot>?

        init(publication: Publication) {
            self.publication = publication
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

    // An automatic caller can share the read with local-only callers. Only
    // automatic callers wait for a refresh that follows or overlaps that read.
    @MainActor
    private final class LocalRead {
        let task: SharedLoad
        let operationID = ContinuumLogContext.operationID
        var mayPublish: Bool
        var automatic = false
        var refresh: FetchTask?

        init(task: SharedLoad, mayPublish: Bool) {
            self.task = task
            self.mayPublish = mayPublish
        }

        func wait(automatic: Bool) async throws {
            if automatic { self.automatic = true }
            try await task.wait()
            if automatic { try await refresh?.task.wait() }
        }
    }

    private enum FetchRequest: Equatable {
        case snapshot
        case nextPage

        var operation: String { self == .nextPage ? "next-page" : "load" }
    }

    // Identity distinguishes marks made during a fetch or reset. The mark
    // belongs to the bucket, independent of snapshot replacement and rollback.
    private final class StaleMark {}
    @ObservationIgnored private var staleMark: StaleMark?

    private struct FetchTask {
        let request: FetchRequest
        let staleMark: StaleMark?
        let operationID: String
        let task: SharedLoad
    }

    // A replacement affects every observer. An edit or a load failure can
    // also change just the value or error independently.
    @ObservationIgnored private var publication: Publication

    // Mapped values must distinguish a read inside willSet from one after
    // publication. Unlike inputRevision, this also advances on edits and pages.
    @ObservationIgnored private(set) var snapshotVersion: UInt = 0

    @ObservationIgnored private(set) var inputRevision = InputRevision()
    @ObservationIgnored private let subscribers = UpdateSubscribers<Snapshot>()

    @ObservationIgnored
    private let loader: SnapshotLoader<Snapshot>?

    @ObservationIgnored
    private let definitions: Operations?

    @ObservationIgnored
    var now: @MainActor @Sendable () -> ContinuousClock.Instant = { .now }

    @ObservationIgnored
    private let persistence: LocalPersistenceCoordinator<Snapshot>?

    @ObservationIgnored
    private let appendPage: (@Sendable (Snapshot, Snapshot) -> Snapshot)?

    var isCommitting: Bool { persistence?.isCommitting == true }

    @ObservationIgnored
    private let logIdentity: BucketLogIdentity

    @ObservationIgnored private var localRead: LocalRead?
    @ObservationIgnored private var activeFetch: FetchTask?
    @ObservationIgnored private var notifying = false

    @ObservationIgnored
    private var mutationQueue = Mutations()

    @ObservationIgnored
    private let invalidationKey: InvalidationKey?

    var invalidationKeys: [InvalidationKey] { invalidationKey.map { [$0] } ?? [] }

    // The public initializers in Bucket+Construction check the source and operation types.
    init(
        name: String?,
        invalidationKey: (@MainActor @Sendable () -> any Equatable)?,
        storage local: LocalSource<Snapshot>,
        loader: SnapshotLoader<Snapshot>? = nil,
        mutations: Operations?
    ) {
        let logIdentity = BucketLogIdentity(namespace: name ?? String(describing: Snapshot.self))
        self.logIdentity = logIdentity
        self.invalidationKey = invalidationKey.map(InvalidationKey.init)
        appendPage = local.appendPage
        self.loader = loader
        definitions = mutations
        persistence = local.access.map {
            LocalPersistenceCoordinator(access: $0, logIdentity: logIdentity)
        }
        publication = Publication(value: local.initialValue)

        continuumDebug(
            .bucketConfigured(
                logIdentity,
                customStorage: persistence != nil,
                hasRemote: hasRemoteSource,
                paginated: Self.isPaginated,
                invalidates: invalidationKey != nil,
                staleAfter: loader?.staleAfter
            )
        )
        self.invalidationKey?.observe { [weak self] in self?.invalidate() }
    }

    isolated deinit {
        localRead?.task.cancel()
        activeFetch?.task.cancel()
    }

    // MARK: - Observation

    /// Whether a full snapshot load is active for this bucket.
    /// Reset clears this flag immediately, even while storage cleanup continues.
    public var isLoading: Bool {
        validateKey()
        access(keyPath: \.isLoading)
        return localRead != nil || activeFetch?.request == .snapshot
    }

    /// The latest snapshot load failure, including persistence errors.
    ///
    /// Publishing a local hit clears a local read error and preserves a remote
    /// load error. A successful remote refresh or a reset clears the error.
    /// A snapshot source throwing `CancellationError` leaves the error unchanged.
    /// Loading a subsequent page leaves it unchanged.
    /// Compositions collect snapshot load failures in ``Composition/error``.
    /// Page and endpoint failures throw to the caller. The full refresh after
    /// a successful `.remote` mutation reports load failures here.
    public var error: (any Error)? {
        validateKey()
        access(keyPath: \.publication)
        access(keyPath: \.error)
        return publication.loadFailure?.error
    }

    /// The snapshot value, tracked separately from load errors.
    /// A changed invalidation key clears the snapshot before this read returns.
    public private(set) var value: Availability<Snapshot> {
        get {
            validateKey()
            trackPublication(includingError: false)
            return publication.value
        }
        set {
            change(\.value) {
                publication.value = newValue
                snapshotVersion &+= 1
            }
        }
    }

    // Internal observers track publications separately from validation.
    // A dependency of the key can change without changing the key itself.
    func trackPublication(includingError: Bool) {
        access(keyPath: \.publication)
        access(keyPath: \.value)
        if includingError { access(keyPath: \.error) }
    }

    // MARK: - Operations

    /// Loads the complete snapshot using automatic source selection.
    ///
    /// Joins a snapshot fetch unless it predates an explicit stale mark.
    /// Otherwise reuses a fresh snapshot or refreshes a stale one. An unloaded bucket
    /// reads local storage first and can fetch remotely on a miss or when
    /// validation is due. A local page query reads page one on first load.
    ///
    /// Observe ``value`` for the snapshot and ``error`` for read, fetch or
    /// persistence failures. A published local miss clears both. An empty
    /// collection is a present snapshot. Cancellation ends this caller's
    /// wait promptly. An active load can still publish its result.
    public func load() async {
        await loadSnapshot(using: .automatic)
    }

    func load(in context: SourceLoadContext) async {
        let policy: LoadPolicy = switch context.policy {
        case .automatic: .automatic
        case .local: .local
        case .remoteWhenAvailable: hasRemoteSource ? .remote : .local
        }
        await loadSnapshot(using: policy)
    }

    private var hasRemoteSource: Bool { Loading.self is any RemoteLoadingKind.Type }
    private static var isPaginated: Bool { Loading.self is any PaginatedLoadingKind.Type }

    /// Clears the snapshot, load error, freshness and pagination.
    ///
    /// A custom store receives `.reset` and can retain or delete its data.
    /// In-memory storage discards the snapshot, including any seed.
    ///
    /// Reset clears the publication and cancels outstanding loads as soon
    /// as it starts. A change to `invalidationKey` does the same, even when
    /// detected by a read. Reserved writes finish without republishing.
    /// Queued edits throw `CancellationError`. A running endpoint can still
    /// return its output, but loses the right to publish or start a refresh.
    /// New loads and edits wait for cleanup, then follow their normal policies.
    ///
    /// Failure or cancellation after clearing leaves the publication empty.
    /// A later load can read data still present in the store.
    ///
    /// - Throws: A storage error, cancellation or supersession by another reset.
    public func reset() async throws {
        try Task.checkCancellation()
        // A pending observation of this same key must not reset twice.
        _ = invalidationKey?.hasChanged()
        let task = ContinuumLogContext.withOperation { beginReset() }
        try await waitForMutation(task)
    }
}

// MARK: - Source capabilities

extension Bucket: Source, CompositionSource, Resetting {}

extension Bucket: Mutating where Operations: MutationSet, Operations.Snapshot == Snapshot {
    /// Binds a declaration from any isolation context. The callable retains
    /// this bucket and submits the edit on the main actor when invoked.
    public nonisolated subscript<Input, Output>(
        dynamicMember key: KeyPath<Operations, Operations.Mutation<Input, Output>>
    ) -> BoundMutation<Input, Output> {
        guard let definitions else { preconditionFailure("Missing mutation set") }
        let definition = definitions[keyPath: key]
        let kind = BucketMutationKind.binding(key)
        return BoundMutation { [self] input in
            try await runMutation(kind) { [self] queue in
                try await performMutation(definition, input: input, kind: kind, in: queue)
            }
        }
    }
}

extension Bucket: LocalLoading where Loading: LocalLoadingKind {}
extension Bucket: RemoteLoading where Loading: RemoteLoadingKind {}
extension Bucket: Paginating where Loading: PaginatedLoadingKind {}

public extension Bucket where Loading: LocalLoadingKind {
    /// Loads the snapshot from memory or local storage.
    ///
    /// Use `.local` to pick up changes made outside this bucket. For local
    /// pages, this restarts the query at the first page. A failed read
    /// publishes ``error`` and keeps the previous snapshot and cursor.
    /// Cancelling the caller ends its wait and leaves an active read running.
    ///
    /// - Parameter policy: Whether to reuse the publication or read local storage.
    func load(using policy: LocalLoadPolicy) async {
        await loadSnapshot(using: policy == .local ? .local : .automatic)
    }
}

public extension Bucket where Loading: RemoteLoadingKind {
    /// Makes the next automatic load validate remotely, even with unlimited cache reuse.
    ///
    /// This starts no work and emits no update. Local reads, subsequent pages and
    /// optimistic edits leave the mark in place. A failed refresh keeps it for retry.
    /// A successful full fetch started after the mark or a successful reset clears it.
    func markStale() {
        validateKey()
        staleMark = StaleMark()
        continuumDebug(.markedStale(logIdentity))
    }

    /// Loads the complete snapshot with an explicit source policy.
    ///
    /// A local hit preserves the last remote validation time and page cursor.
    /// A published miss clears both.
    /// A local read can publish during a remote snapshot fetch. It cannot
    /// replace a page's base, a newer snapshot or an unpersisted confirmation.
    /// A forced refresh joins a snapshot fetch and supersedes a page fetch.
    /// If the snapshot fetch predates a stale mark, a new fetch follows it.
    /// Once the load reserves its local write, a forced refresh waits for
    /// the commit and starts a separate load. Observe ``value`` for the
    /// published snapshot and ``error`` for any load failure.
    /// Cancelling the caller ends its wait and leaves an active load running.
    ///
    /// - Parameter policy: How to select and refresh the snapshot.
    func load(using policy: LoadPolicy) async {
        await loadSnapshot(using: policy)
    }
}

public extension Bucket where Loading: PaginatedLoadingKind {
    /// The current page navigation state.
    var pagination: PaginationState {
        validateKey()
        access(keyPath: \.publication)
        access(keyPath: \.isLoading)
        return PaginationState(
            isLoadingNextPage: activeFetch?.request == .nextPage,
            hasNextPage: publication.checkpoint?.next != nil
        )
    }

    /// Loads the next page and publishes the updated snapshot.
    ///
    /// Concurrent calls for the same cursor share one source operation. Page
    /// work waits for pending mutations and resets before capturing its base
    /// snapshot. A mutation, reset or refresh can supersede a page fetch.
    /// Reset discards a committing page. Other operations wait for its snapshot and cursor.
    /// At the end of the collection, the current snapshot stays published.
    ///
    /// Load the first page before calling this method. Reading cached rows
    /// alone cannot establish a remote cursor. This method waits for an
    /// initial load or refresh, then checks the last committed cursor.
    /// Cancelling a caller ends its wait. An active page can still commit
    /// and advance the cursor even if every caller cancels.
    ///
    /// - Throws: ``ContinuumError/initialPageNotLoaded(namespace:)`` before an initial
    ///   page, `CancellationError` for cancellation or supersession,
    ///   or a page fetch or persistence error. Page failures leave ``error``
    ///   and the cursor unchanged so the caller can retry.
    func loadNext() async throws {
        try await ContinuumLogContext.withOperation {
            continuumDebug(.paginationRequested(logIdentity))
            do {
                try await loadPage()
            } catch {
                if Task.isCancelled {
                    continuumDebug(.operationCancelled(logIdentity, operation: "next-page wait"))
                }
                throw error
            }
        }
    }
}

// MARK: - Publication and ownership

extension Bucket {
    // A willSet callback can change the key and read this bucket synchronously.
    // Recheck ownership after the callback and send any reset notification
    // outside the original callback to avoid recursively entering it.
    private func change<Member>(_ path: KeyPath<Bucket, Member>, _ update: () -> Void) {
        let queue = mutationQueue
        notifying = true
        withMutation(keyPath: path) {
            guard currentQueue === queue else { return }
            update()
        }
        notifying = false
        if mutationQueue !== queue { notifyReset() }
    }

    private func notifyReset() {
        guard !notifying else { return }
        notifying = true
        withMutation(keyPath: \.publication) {}
        withMutation(keyPath: \.isLoading) {}
        notifying = false
    }

    private func publish(_ next: Publication) {
        localRead?.mayPublish = false
        change(\.publication) {
            publication = next
            snapshotVersion &+= 1
        }
    }

    private func setLoadFailure(_ failure: LoadFailure?) {
        // A source can cancel its own request while the shared task is still active.
        if let failure, failure.error is CancellationError { return }
        change(\.error) { publication.loadFailure = failure }
    }

    private var currentOperationID: String {
        ContinuumLogContext.operationID
            ?? ContinuumLogContext.makeIdentifier()
    }

    private var countPublishedValues: Int {
        guard case .available(let snapshot) = publication.value else { return 0 }
        return snapshotCount(snapshot)
    }

    private func supersedeSourceWork(replacement: String) {
        localRead?.task.cancel()
        if localRead != nil { change(\.isLoading) { localRead = nil } }
        supersedeFetch(replacement: replacement)
    }

    private func supersedeFetch(replacement: String) {
        guard let current = activeFetch else { return }
        cancel(current, replacement: replacement)
        change(\.isLoading) { activeFetch = nil }
    }

    private func cancel(_ current: FetchTask, replacement: String) {
        let replacementID = currentOperationID
        ContinuumLogContext.withOperationID(current.operationID) {
            continuumDebug(.operationSuperseded(
                logIdentity, operation: current.request.operation,
                replacement: replacement, replacementOperationID: replacementID
            ))
        }
        current.task.cancel()
    }

    // Page requests wait only for mutations here. They handle active fetches in loadPage().
    private func waitForLoadTurn(snapshot policy: LoadPolicy? = nil) async throws {
        let queue = currentQueue
        while true {
            try Task.checkCancellation()
            guard currentQueue === queue else {
                if policy == nil { continuumDebug(.operationCancelled(logIdentity, operation: "next-page wait")) }
                throw CancellationError()
            }
            if let pending = queue.idle {
                try await pending.waitUnlessCancelled()
                continue
            }
            guard let policy else { return }
            if policy != .local, let staleMark, let current = activeFetch,
               current.request == .snapshot, current.staleMark !== staleMark {
                // An older response can publish but cannot satisfy this caller.
                // Recheck ownership and share any new fetch after the wait.
                try await current.task.wait()
            } else if let commit = persistence?.commit,
                      policy != .automatic || activeFetch?.request == .nextPage {
                try await commit.waitUnlessCancelled()
            } else {
                return
            }
        }
    }

    // MARK: - Mutations and reset

    // Key validation can replace the queue. Check ownership after each
    // suspension before using an old result, even without Observation.
    private var currentQueue: Mutations {
        validateKey()
        return mutationQueue
    }

    private func validateKey() {
        if invalidationKey?.hasChanged() == true { invalidate() }
    }

    private func invalidate() {
        ContinuumLogContext.withOperation {
            continuumDebug(.invalidationKeyChanged(logIdentity))
            _ = beginReset()
        }
    }

    private func beginReset() -> Task<Void, any Error> {
        let mark = staleMark
        let previous = mutationQueue
        let queue = Mutations(rollback: previous.rollback)
        mutationQueue = queue
        // Install the whole reset before cancellation handlers or Observation
        // can read a snapshot, loading flag or mapped cache for the new key.
        let read = localRead
        let fetch = activeFetch
        localRead = nil
        activeFetch = nil
        publication = Publication()
        snapshotVersion &+= 1
        inputRevision.reset &+= 1
        previous.revoke()
        persistence?.cancelReads()
        read?.task.cancel()
        if let fetch { cancel(fetch, replacement: BucketMutationKind.resetLocal.label) }
        notifyReset()

        return enqueueMutation(.resetLocal, in: queue) { [self] queue in
            try await resetStorage(in: queue)
            if staleMark === mark { staleMark = nil }
        }
    }

    private func runMutation<Value: Sendable>(
        _ kind: BucketMutationKind,
        operation: @escaping @MainActor (Mutations) async throws -> Value
    ) async throws -> Value {
        let task = ContinuumLogContext.withOperation {
            enqueueMutation(kind, in: currentQueue, operation: operation)
        }
        return try await waitForMutation(task)
    }

    private func waitForMutation<Value: Sendable>(_ task: Task<Value, any Error>) async throws -> Value {
        try await withTaskCancellationHandler {
            try await task.value
        } onCancel: {
            task.cancel()
        }
    }

    private func enqueueMutation<Value: Sendable>(
        _ kind: BucketMutationKind, in queue: Mutations,
        operation: @escaping @MainActor (Mutations) async throws -> Value
    ) -> Task<Value, any Error> {
        continuumDebug(.mutationRequested(logIdentity, kind: kind, queued: queue.idle != nil))
        return queue.enqueue { [self] in
            do {
                // A cancelled reset may still need to undo an optimistic write.
                if kind != .resetLocal {
                    try Task.checkCancellation()
                    validateKey()
                }
                guard mutationQueue === queue else { throw CancellationError() }
                let result = try await operation(queue)
                continuumDebug(.mutationCompleted(
                    logIdentity, kind: kind, count: countPublishedValues, established: publication.value.isAvailable
                ))
                return result
            } catch {
                logFailure(error, operation: kind.label)
                throw error
            }
        }
    }

    private func resetStorage(in queue: Mutations) async throws {
        await persistence?.waitForCommit()
        guard mutationQueue === queue else { throw CancellationError() }
        // A store may retain rows on reset. Undo an interrupted optimistic
        // write even if the caller cancelled while waiting for it to finish.
        if let original = queue.rollback?.storedValue {
            try await persistence?.restore(original)
            queue.rollback?.storedValue = nil
        }
        try Task.checkCancellation()
        guard mutationQueue === queue else { throw CancellationError() }
        try await persistence?.persist(.reset)
        try Task.checkCancellation()
        guard mutationQueue === queue else { throw CancellationError() }
    }

    private func performMutation<Input, Output>(
        _ definition: MutationDefinition<Operations, Input, Output>,
        input: Input,
        kind: BucketMutationKind,
        in queue: Mutations
    ) async throws -> Output where Operations: MutationSet, Operations.Snapshot == Snapshot {
        let execution = MutationExecution<Snapshot>(
            read: { self.value },
            beforeEdit: { await self.persistence?.waitForCommit() },
            ownsState: { self.currentQueue === queue },
            publish: { publication in
                guard self.currentQueue === queue else { throw CancellationError() }
                try await self.apply(publication, kind: kind, in: queue)
            },
            step: { [logIdentity] in continuumDebug(.mutationStep(logIdentity, $0)) },
            remoteStarted: { [logIdentity] in
                continuumDebug(.remoteMutationStarted(logIdentity, kind: kind))
            },
            reload: { [self] in
                // A public load would wait for this mutation. Start a fresh fetch
                // here so a read begun before the endpoint cannot satisfy it.
                guard currentQueue === queue else { return }
                await persistence?.waitForCommit()
                guard currentQueue === queue else { return }
                continuumDebug(.mutationStep(logIdentity, .reload))
                supersedeSourceWork(replacement: kind.label)
                guard currentQueue === queue else { return }
                // A failed reload must leave the next load eligible to retry.
                staleMark = StaleMark()
                await refreshSnapshot().task.waitUntilFinished()
            }
        )

        do {
            let result = try await definition.execute(execution, input)
            try Task.checkCancellation()
            return result
        } catch {
            let failure: any Error = Task.isCancelled ? CancellationError() : error
            if currentQueue === queue, let checkpoint = queue.rollback {
                queue.rollback = nil
                await rollback(to: checkpoint)
            }
            throw failure
        }
    }

    private func apply(
        _ change: MutationExecution<Snapshot>.Publication,
        kind: BucketMutationKind,
        in queue: Mutations
    ) async throws {
        let snapshot: Availability<Snapshot>
        let storedBeforeEdit: Availability<Snapshot>?
        switch change {
        case .acknowledged:
            continuumDebug(.mutationStep(logIdentity, .acknowledged))
            queue.rollback = nil
            return
        case .optimistic(let edit):
            try Task.checkCancellation()
            supersedeSourceWork(replacement: kind.label)
            guard currentQueue === queue else { throw CancellationError() }
            let checkpoint = RollbackPoint(publication: publication)
            storedBeforeEdit = try await persistence?.read()
            try Task.checkCancellation()
            guard currentQueue === queue else { throw CancellationError() }
            queue.rollback = checkpoint
            snapshot = edit
            publishMutation(edit)
            continuumDebug(.mutationStep(logIdentity, .optimistic))
        case .confirmed(let edit):
            storedBeforeEdit = nil
            snapshot = edit
            publication.hasUnpersistedConfirmation = true
            publishMutation(edit, restoring: queue.rollback?.publication)
            continuumDebug(.mutationStep(logIdentity, .confirmed))
            queue.rollback = nil
        }

        guard currentQueue === queue else { throw CancellationError() }
        if let persistence {
            let committed: Availability<Snapshot>
            do {
                committed = try await persistence.persist(.replace(snapshot))
            } catch {
                guard case .confirmed = change else { throw error }
                PersistenceFailure.confirmation.report(logIdentity, error: error)
                guard currentQueue === queue else { return }
                // The endpoint succeeded. Keep its confirmation protected from
                // older storage until a later write or refresh reconciles it.
                staleMark = StaleMark()
                return
            }
            queue.rollback?.storedValue = storedBeforeEdit
            guard currentQueue === queue else { return }
            adoptStoredEdit(committed, proposed: snapshot)
        }
        publication.hasUnpersistedConfirmation = false
    }

    private func adoptStoredEdit(_ committed: Availability<Snapshot>, proposed: Availability<Snapshot>) {
        // A store may return an equal but distinct instance. Invalidate mapped
        // reads without sending a second notification for the same value.
        if (proposed as? any Equatable)?.matches(committed) == true {
            publication.value = committed
            snapshotVersion &+= 1
        } else if committed.isAvailable {
            value = committed
        }
    }

    private func publishMutation(_ snapshot: Availability<Snapshot>, restoring previous: Publication? = nil) {
        if !snapshot.isAvailable {
            inputRevision.reset &+= 1
            publish(Publication(hasUnpersistedConfirmation: publication.hasUnpersistedConfirmation))
        } else if let previous, !value.isAvailable {
            // A confirmed replacement restores the load state hidden by an optimistic clear.
            publish(Publication(
                value: snapshot,
                loadFailure: previous.loadFailure,
                checkpoint: previous.checkpoint,
                hasUnpersistedConfirmation: true
            ))
        } else {
            value = snapshot
        }
    }

    private func rollback(to previous: RollbackPoint) async {
        publish(previous.publication)
        continuumDebug(.mutationStep(logIdentity, .rollback))
        if let stored = previous.storedValue {
            // The store reports restoration failures. Preserve the original error.
            try? await persistence?.restore(stored)
        }
    }

    // MARK: - Load policy

    private func checkLoadCancellation() throws {
        validateKey()
        try Task.checkCancellation()
    }

    private func loadSnapshot(using policy: LoadPolicy) async {
        // Snapshot tasks publish their failures. Cancellation and supersession are silent.
        await ContinuumLogContext.withOperation {
            continuumDebug(
                .loadRequested(
                    logIdentity,
                    policy: policy,
                    established: isLoaded
                )
            )
            do {
                try await waitForLoadTurn(snapshot: policy)
                switch policy {
                case .automatic:
                    try await loadAutomatic()
                case .local where Loading.self != LoadingKind.LocalPaginated.self:
                    try await loadLocal(automatic: false)
                case .local, .remote:
                    // A forced load from the page provider restarts navigation.
                    try await refreshSnapshot().task.wait()
                }
            } catch {
                // The source reports its own errors. Only this caller stopped waiting.
                continuumDebug(.operationCancelled(logIdentity, operation: "load wait"))
            }
        }
    }

    private func loadAutomatic() async throws {
        if let current = activeFetch, current.request == .snapshot {
            continuumDebug(.loadJoined(logIdentity, activeOperationID: current.operationID))
            return try await current.task.wait()
        }

        let freshness = snapshotFreshness
        let validate = freshness.requiresRemoteValidation
        if validate { continuumDebug(.loadRequiresValidation(logIdentity, freshness: freshness)) }

        // A confirmed clear still owns the snapshot after a failed write.
        let hasPublication = isLoaded || publication.hasUnpersistedConfirmation
        if !hasPublication, persistence != nil {
            return try await loadLocal(automatic: true)
        }
        if localRead != nil, activeFetch == nil, !validate && !publication.hasUnpersistedConfirmation {
            return try await loadLocal(automatic: true)
        }
        if hasPublication && !validate {
            continuumDebug(.loadReturnedMemory(logIdentity, count: countPublishedValues, freshness: freshness))
            return
        }
        if loader != nil {
            try await refreshSnapshot().task.wait()
        } else {
            publishLocalMiss()
        }
    }

    // MARK: - Local reads

    private func loadLocal(automatic: Bool) async throws {
        guard let persistence else {
            if !isLoaded && activeFetch != nil {
                continuumDebug(.localReadSkipped(logIdentity))
            } else if !isLoaded {
                publishLocalMiss()
            } else {
                continuumDebug(.loadReturnedMemory(logIdentity, count: countPublishedValues, freshness: snapshotFreshness))
            }
            return
        }
        if let active = localRead?.operationID {
            continuumDebug(.loadJoined(logIdentity, activeOperationID: active))
        }
        let read = localRead ?? startLocalRead(persistence)
        try await read.wait(automatic: automatic)
    }

    private func startLocalRead(_ persistence: LocalPersistenceCoordinator<Snapshot>) -> LocalRead {
        let task = SharedLoad { [weak self] in
            try Task.checkCancellation()
            guard let self, let read = localRead else { throw CancellationError() }
            try checkLoadCancellation()
            defer {
                if localRead === read { change(\.isLoading) { localRead = nil } }
            }

            let result: Result<Availability<Snapshot>, any Error>
            do {
                result = .success(try await persistence.read())
            } catch {
                result = .failure(error)
            }
            try checkLoadCancellation()
            // A page owns its base until it finishes. A snapshot fetch can
            // accept a local publication until it reserves its write.
            guard read.mayPublish, !isCommitting, activeFetch?.request != .nextPage else {
                continuumDebug(.localReadSkipped(logIdentity))
                return
            }
            switch result {
            case .failure(let error):
                setLoadFailure(.local(error))
                logFailure(error, operation: "load")
            case .success(let local):
                let refresh = read.automatic && hasRemoteSource
                    && (!local.isAvailable || snapshotFreshness.requiresRemoteValidation)
                if case .available(let snapshot) = local {
                    try publishLocalHit(snapshot)
                    if refresh || activeFetch != nil {
                        continuumDebug(.cachedSnapshotPublished(logIdentity, count: countPublishedValues))
                    } else {
                        continuumDebug(.loadCompleted(
                            logIdentity, origin: "local", count: countPublishedValues,
                            hasNextPage: publication.checkpoint?.next != nil
                        ))
                    }
                } else if !refresh {
                    publishLocalMiss()
                }
                try checkLoadCancellation()
                if refresh && read.refresh == nil {
                    _ = refreshSnapshot()
                }
            }
        }
        let read = LocalRead(
            task: task,
            mayPublish: activeFetch?.request != .nextPage && !publication.hasUnpersistedConfirmation
        )
        change(\.isLoading) { localRead = read }
        if localRead !== read { task.cancel() }
        return read
    }

    private func publishLocalHit(_ snapshot: Snapshot) throws {
        if case .local? = publication.loadFailure {
            setLoadFailure(nil)
            try checkLoadCancellation()
        }
        value = .available(snapshot)
    }

    private func publishLocalMiss() {
        continuumDebug(.localUnavailable(logIdentity))
        if value.isAvailable {
            publishMutation(.unavailable)
        } else {
            setLoadFailure(nil)
        }
    }

    // MARK: - Snapshot and page fetches

    private var snapshotFreshness: SnapshotFreshness {
        if staleMark != nil { return .explicitlyStale }
        guard let staleAfter = loader?.staleAfter else { return .unlimited }
        guard let checkpoint = publication.checkpoint else { return .unvalidated(staleAfter: staleAfter) }
        return .validated(age: checkpoint.validatedAt.duration(to: now()), staleAfter: staleAfter)
    }

    private func refreshSnapshot() -> FetchTask {
        if let current = activeFetch, current.request == .snapshot {
            continuumDebug(.loadJoined(logIdentity, activeOperationID: current.operationID))
            return current
        }
        guard let loader else { preconditionFailure("A refresh requires a configured loader.") }
        let load = startFetch(fetch: loader.fetch)
        if let localRead, localRead.automatic, localRead.refresh == nil {
            localRead.refresh = load
        }
        return load
    }

    private func startFetch(
        fetch: @escaping Fetch,
        continuing base: (snapshot: Snapshot, validatedAt: ContinuousClock.Instant)? = nil
    ) -> FetchTask {
        let request: FetchRequest = base == nil ? .snapshot : .nextPage
        let origin = hasRemoteSource ? "remote" : "local"
        let queue = mutationQueue
        supersedeFetch(replacement: request == .nextPage ? request.operation : "\(origin)-load")
        let task = SharedLoad { [weak self] in
            try Task.checkCancellation()
            guard let self, let current = activeFetch else { throw CancellationError() }
            try checkLoadCancellation()
            defer {
                if activeFetch?.task === current.task { change(\.isLoading) { activeFetch = nil } }
            }
            do {
                if request == .snapshot {
                    continuumDebug(hasRemoteSource
                        ? .remoteSourceStarted(logIdentity)
                        : .localSourceStarted(logIdentity))
                }
                let response = try await fetch()
                try checkLoadCancellation()
                let snapshot = try await storeFetchedSnapshot(response.snapshot, appendingTo: base?.snapshot)
                try checkLoadCancellation()
                if request == .snapshot {
                    if staleMark === current.staleMark { staleMark = nil }
                    inputRevision.refresh &+= 1
                }
                publish(Publication(
                    value: .available(snapshot),
                    loadFailure: request == .snapshot ? nil : publication.loadFailure,
                    checkpoint: Checkpoint(validatedAt: base?.validatedAt ?? now(), next: response.next)
                ))
                switch request {
                case .snapshot:
                    continuumDebug(.loadCompleted(
                        logIdentity, origin: origin, count: snapshotCount(snapshot), hasNextPage: response.next != nil
                    ))
                case .nextPage:
                    continuumDebug(.paginationCompleted(
                        logIdentity, count: snapshotCount(snapshot), hasNextPage: response.next != nil
                    ))
                }
            } catch {
                try checkLoadCancellation()
                logFailure(error, operation: request.operation)
                switch request {
                case .snapshot: setLoadFailure(hasRemoteSource ? .remote(error) : .local(error))
                case .nextPage: throw error
                }
            }
        }
        let load = FetchTask(request: request, staleMark: staleMark, operationID: currentOperationID, task: task)
        if mutationQueue === queue { change(\.isLoading) { activeFetch = load } }
        if activeFetch?.task !== task { task.cancel() }
        return load
    }

    private func storeFetchedSnapshot(_ incoming: Snapshot, appendingTo base: Snapshot?) async throws -> Snapshot {
        guard let persistence else {
            if let base, let appendPage { return appendPage(base, incoming) }
            return incoming
        }
        guard let base else {
            let write: PaginatedLocalWrite<Snapshot> = Self.isPaginated
                ? .initialPage(incoming) : .replace(.available(incoming))
            return try await persistence.persistLoad(write).get()
        }
        // A page is applied to storage. Bring it up to date first so merging
        // the page cannot undo a server-confirmed edit.
        if publication.hasUnpersistedConfirmation {
            let committed = try await persistence.persistLoad(.replace(.available(base)))
            try checkLoadCancellation()
            adoptStoredEdit(committed, proposed: .available(base))
            try checkLoadCancellation()
            publication.hasUnpersistedConfirmation = false
        }
        return try await persistence.persistLoad(.nextPage(incoming)).get()
    }

    private func logFailure(_ error: any Error, operation: String) {
        if error is CancellationError {
            continuumDebug(.operationCancelled(logIdentity, operation: operation))
        } else {
            continuumDebug(.operationFailed(logIdentity, operation: operation, error: error))
        }
    }
}

private extension Bucket where Loading: PaginatedLoadingKind {
    private func loadPage() async throws {
        let queue = currentQueue
        while true {
            guard currentQueue === queue else { throw CancellationError() }
            try await waitForLoadTurn()
            if let current = activeFetch, current.request == .snapshot {
                continuumDebug(.paginationWaitingForLoad(logIdentity, activeOperationID: current.operationID))
                try await current.task.wait()
            } else if let read = localRead, read.automatic && !isLoaded {
                try await read.wait(automatic: true)
            } else {
                break
            }
        }
        if let current = activeFetch, current.request == .nextPage {
            continuumDebug(.paginationJoined(
                logIdentity, activeOperationID: current.operationID
            ))
            return try await current.task.wait()
        }

        guard let checkpoint = publication.checkpoint, case .available(let establishedSnapshot) = value else {
            let error = ContinuumError.initialPageNotLoaded(namespace: logIdentity.namespace)
            logFailure(error, operation: "next-page before initial load")
            throw error
        }

        guard let fetch = checkpoint.next else {
            continuumDebug(.paginationExhausted(
                logIdentity, count: snapshotCount(establishedSnapshot)
            ))
            return
        }

        let load = startFetch(fetch: fetch, continuing: (establishedSnapshot, checkpoint.validatedAt))
        try await load.task.wait()
    }
}

// MARK: - Iteration

extension Bucket: AsyncSequence {
    /// The result or reset emitted by this bucket.
    public typealias Element = Update<Snapshot>

    /// An independent subscription to a bucket or selected partition.
    public typealias AsyncIterator = AsyncStream<Element>.Iterator

    /// Observes outcomes without starting a load.
    ///
    /// Each iterator receives the current value or error, if present.
    /// After a prior outcome, it receives a clearing update on reset even
    /// if Observation coalesces the reset with a replacement. Other changes
    /// may coalesce. Each iterator has an independent, unbounded buffer and
    /// retains its bucket until cancelled or released.
    nonisolated public func makeAsyncIterator() -> AsyncIterator {
        subscribers.makeIterator(for: self) { $0.trackPublication(includingError: true) }
    }
}

extension Equatable {
    func matches(_ other: Any) -> Bool {
        guard let other = other as? Self else { return false }
        return self == other
    }
}
