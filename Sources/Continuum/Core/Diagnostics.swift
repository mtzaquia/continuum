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

import Foundation
import OSLog
import os

/// Process-wide configuration for Continuum.
nonisolated public enum Continuum {
    /// The amount of optional diagnostic detail emitted by Continuum.
    ///
    /// Diagnostic events are available only in debug builds. Both enabled
    /// levels omit bucket values, inputs, partition values, pagination cursors,
    /// and free-form error descriptions.
    public enum DebugLogLevel: Equatable, Sendable {
        /// Disables optional diagnostic events.
        case off

        /// Emits operation requests, decisions, waits, failures, and outcomes.
        case normal

        /// Adds source, queue, and persistence lifecycle details.
        case trace
    }

    private static let debugLock =
        OSAllocatedUnfairLock(initialState: DebugLogLevel.off)

    /// The process-wide diagnostic level.
    ///
    /// The default is ``DebugLogLevel/off``. Set this property during app or
    /// test startup. Reads and writes are safe from any concurrency domain.
    /// Enabled levels emit optional events only in debug builds. Failed
    /// confirmation and rollback writes always emit a unified-log error.
    public static var debug: DebugLogLevel {
        get { debugLock.withLock { $0 } }
        set { debugLock.withLock { $0 = newValue } }
    }
}

// Count entries in arrays and identified arrays and treat all other snapshots as one value.
private nonisolated protocol CountedSnapshot {
    var count: Int { get }
}

extension IdentifiedArray: CountedSnapshot {}
extension Array: CountedSnapshot {}

nonisolated func snapshotCount<Snapshot>(_ snapshot: Snapshot) -> Int {
    (snapshot as? any CountedSnapshot)?.count ?? 1
}

nonisolated struct BucketLogIdentity: Equatable, Sendable {
    let namespace: String
    let instanceID: String

    init(
        namespace: String,
        instanceID: String = ContinuumLogContext.makeIdentifier()
    ) {
        self.namespace = namespace
        self.instanceID = instanceID
    }

    var rendered: String {
        """
        bucket="\(continuumEscaped(namespace))" \
        instance=\(continuumShortIdentifier(instanceID))
        """
    }
}

nonisolated enum BucketMutationKind: Equatable, Sendable {
    case mutate
    case named(String)
    case resetLocal

    var label: String {
        switch self {
        case .mutate: "mutate"
        case .named(let name): name
        case .resetLocal: "reset-local"
        }
    }

    // Swift has no public property-name API. Only accept a simple stored
    // property spelling. Never print a path, subscript argument or address.
    static func binding<Root, Value>(_ key: KeyPath<Root, Value>) -> Self {
        #if DEBUG
        guard MemoryLayout<Root>.offset(of: key) != nil,
              let name = String(describing: key).split(separator: ".").last,
              name.first?.isLetter == true || name.first == "_",
              name.allSatisfy({ $0.isLetter || $0.isNumber || $0 == "_" }) else { return .mutate }
        return .named(String(name))
        #else
        return .mutate
        #endif
    }
}

nonisolated enum MutationStep: String {
    case skippedSnapshot = "skipped edit reason=missing-snapshot"
    case skippedEntry = "skipped edit reason=missing-entry"
    case noChange = "skipped edit reason=no-change"
    case optimistic = "published optimistic edit"
    case acknowledged = "acknowledged optimistic edit"
    case confirmed = "published confirmation"
    case reload = "refreshing after endpoint success"
    case rollback = "restored prior publication"
}

nonisolated enum StorageWrite: String {
    case replace, reset, rollback
    case initialPage = "initial-page"
    case nextPage = "next-page"
}

// These failures can leave disk out of sync with the published snapshot.
// Keep the public, always-on message independent of user-provided names.
nonisolated enum PersistenceFailure: String {
    case confirmation = "persist-confirmation"
    case rollback = "rollback"

    func message(_ bucket: BucketLogIdentity, error: any Error) -> String {
        var context = "[persistence]"
        #if DEBUG
        if let id = ContinuumLogContext.operationID { context += "[\(continuumShortIdentifier(id))]" }
        #endif
        context += " ✗ \(rawValue) failed"
        #if DEBUG
        context += " instance=\(continuumShortIdentifier(bucket.instanceID))"
        #endif
        return "\(context) error=\(continuumErrorName(error))"
    }

    func report(_ bucket: BucketLogIdentity, error: any Error) {
        let message = message(bucket, error: error)
        Logger(subsystem: "eu.lelfe.continuum", category: "persistence").error("\(message, privacy: .public)")
    }
}

private nonisolated extension SnapshotFreshness {
    var rendered: String {
        switch self {
        case .explicitlyStale:
            return "freshness=stale reason=explicit"
        case .unlimited:
            return "freshness=unlimited"
        case .unvalidated(let staleAfter):
            return "freshness=unvalidated stale-after=\(continuumSeconds(staleAfter))"
        case .validated(let age, let staleAfter):
            let status = requiresRemoteValidation ? "stale" : "fresh"
            return "freshness=\(status) age=\(continuumSeconds(age)) stale-after=\(continuumSeconds(staleAfter))"
        }
    }
}

nonisolated enum ContinuumLogEvent {
    case bucketConfigured(
        BucketLogIdentity,
        customStorage: Bool,
        hasRemote: Bool,
        paginated: Bool,
        invalidates: Bool,
        staleAfter: Duration?
    )
    case loadRequested(
        BucketLogIdentity,
        policy: LoadPolicy,
        established: Bool
    )
    case loadReturnedMemory(BucketLogIdentity, count: Int, freshness: SnapshotFreshness)
    case loadRequiresValidation(BucketLogIdentity, freshness: SnapshotFreshness)
    case loadJoined(BucketLogIdentity, activeOperationID: String)
    case localSourceStarted(BucketLogIdentity)
    case localSourceMissed(BucketLogIdentity)
    case localSourceHit(BucketLogIdentity, count: Int)
    case remoteSourceStarted(BucketLogIdentity)
    case cachedSnapshotPublished(BucketLogIdentity, count: Int)
    case loadCompleted(
        BucketLogIdentity,
        origin: String,
        count: Int,
        hasNextPage: Bool
    )
    case operationSuperseded(
        BucketLogIdentity,
        operation: String,
        replacement: String,
        replacementOperationID: String
    )
    case operationCancelled(BucketLogIdentity, operation: String)
    case operationFailed(
        BucketLogIdentity,
        operation: String,
        error: any Error
    )
    case mutationRequested(
        BucketLogIdentity,
        kind: BucketMutationKind,
        queued: Bool
    )
    case remoteMutationStarted(
        BucketLogIdentity,
        kind: BucketMutationKind
    )
    case mutationCompleted(
        BucketLogIdentity,
        kind: BucketMutationKind,
        count: Int,
        established: Bool
    )
    case persistenceStarted(BucketLogIdentity, StorageWrite)
    case persistenceCompleted(BucketLogIdentity, StorageWrite)
    case mutationStep(BucketLogIdentity, MutationStep)
    case localReadSkipped(BucketLogIdentity)
    case localUnavailable(BucketLogIdentity)
    case markedStale(BucketLogIdentity)
    case compositionRequested(String, CompositionLoadPolicy)
    case compositionFinished(String, cancelled: Bool, available: Bool, errors: Int)
    case compositionEvaluated(String, available: Bool, errors: Int)
    case transformFailed(String, any Error)
    case lookupStarted(String, retry: Bool)
    case lookupFinished(String, error: (any Error)?)
    case paginationRequested(BucketLogIdentity)
    case paginationWaitingForLoad(
        BucketLogIdentity,
        activeOperationID: String
    )
    case paginationJoined(
        BucketLogIdentity,
        activeOperationID: String
    )
    case paginationExhausted(BucketLogIdentity, count: Int)
    case paginationCompleted(
        BucketLogIdentity,
        count: Int,
        hasNextPage: Bool
    )
    case invalidationReceived(BucketLogIdentity)
    case invalidationStreamFailed(BucketLogIdentity, error: any Error)

    var minimumLevel: Continuum.DebugLogLevel {
        switch self {
        case .bucketConfigured,
             .localSourceStarted,
             .localSourceMissed,
             .remoteSourceStarted,
             .remoteMutationStarted,
             .persistenceStarted,
             .persistenceCompleted,
             .mutationStep,
             .compositionEvaluated,
             .lookupStarted,
             .lookupFinished(_, nil):
            .trace
        case .localReadSkipped,
             .localUnavailable,
             .markedStale,
             .compositionRequested,
             .compositionFinished,
             .transformFailed,
             .lookupFinished,
             .loadRequested,
             .loadReturnedMemory,
             .loadRequiresValidation,
             .loadJoined,
             .localSourceHit,
             .cachedSnapshotPublished,
             .loadCompleted,
             .operationSuperseded,
             .operationCancelled,
             .operationFailed,
             .mutationRequested,
             .mutationCompleted,
             .paginationRequested,
             .paginationWaitingForLoad,
             .paginationJoined,
             .paginationExhausted,
             .paginationCompleted,
             .invalidationReceived,
             .invalidationStreamFailed:
            .normal
        }
    }

    var category: String {
        switch self {
        case .bucketConfigured:
            "lifecycle"
        case .compositionRequested, .compositionFinished, .compositionEvaluated, .transformFailed:
            "composition"
        case .lookupStarted, .lookupFinished:
            "relationship"
        case .localReadSkipped, .localUnavailable, .markedStale, .loadRequested,
             .loadReturnedMemory,
             .loadRequiresValidation,
             .loadJoined,
             .localSourceStarted,
             .localSourceMissed,
             .localSourceHit,
             .remoteSourceStarted,
             .cachedSnapshotPublished,
             .loadCompleted:
            "load"
        case .operationSuperseded,
             .operationCancelled,
             .operationFailed:
            "operation"
        case .mutationStep, .mutationRequested,
             .remoteMutationStarted,
             .mutationCompleted:
            "mutation"
        case .persistenceStarted,
             .persistenceCompleted:
            "persistence"
        case .paginationRequested,
             .paginationWaitingForLoad,
             .paginationJoined,
             .paginationExhausted,
             .paginationCompleted:
            "pagination"
        case .invalidationReceived,
             .invalidationStreamFailed:
            "invalidation"
        }
    }

    var marker: String {
        switch self {
        case .mutationStep(_, .skippedSnapshot), .mutationStep(_, .skippedEntry),
             .mutationStep(_, .noChange), .localReadSkipped, .localUnavailable:
            "⊘"
        case .lookupFinished(_, .some(let error)), .transformFailed(_, let error):
            error is CancellationError ? "•" : "✗"
        case .compositionFinished(_, let cancelled, let available, let errors):
            if cancelled { "•" }
            else if errors > 0 { "✗" }
            else { available ? "✓" : "⊘" }
        case .lookupFinished(_, nil):
            "✓"
        case .bucketConfigured, .mutationStep, .markedStale, .compositionEvaluated:
            "•"
        case .compositionRequested, .lookupStarted, .loadRequested,
             .localSourceStarted,
             .remoteSourceStarted,
             .mutationRequested,
             .remoteMutationStarted,
             .persistenceStarted,
             .paginationRequested,
             .invalidationReceived:
            "⇢"
        case .loadReturnedMemory,
             .localSourceHit,
             .cachedSnapshotPublished,
             .loadCompleted,
             .mutationCompleted,
             .persistenceCompleted,
             .paginationCompleted:
            "✓"
        case .loadJoined,
             .paginationWaitingForLoad,
             .paginationJoined:
            "⏳"
        case .localSourceMissed,
             .paginationExhausted:
            "⊘"
        case .operationSuperseded, .loadRequiresValidation:
            "↻"
        case .operationCancelled:
            "•"
        case .operationFailed,
             .invalidationStreamFailed:
            "✗"
        }
    }

    func renderedMessage(operationID: String?) -> String {
        let trace = operationID.map {
            "[\(continuumShortIdentifier($0))]"
        } ?? ""
        return "[\(category)]\(trace) \(marker) \(body)"
    }

    private var body: String {
        switch self {
        case .bucketConfigured(
            let bucket,
            let customStorage,
            let hasRemote,
            let paginated,
            let invalidates,
            let staleAfter
        ):
            """
            configured \(bucket.rendered) local=\(customStorage ? "custom" : "memory") \
            remote=\(hasRemote) \
            paginated=\(paginated) invalidation=\(invalidates) \
            stale-after=\(staleAfter.map(continuumSeconds) ?? "unlimited")
            """
        case .loadRequested(let bucket, let policy, let established):
            """
            requested \(bucket.rendered) policy=\(policy.debugName) \
            established=\(established)
            """
        case .loadReturnedMemory(let bucket, let count, let freshness):
            "returned established memory \(bucket.rendered) count=\(count) \(freshness.rendered)"
        case .loadRequiresValidation(let bucket, let freshness):
            "requires remote validation \(bucket.rendered) \(freshness.rendered)"
        case .loadJoined(let bucket, let activeOperationID):
            """
            joined active load \(bucket.rendered) \
            active=\(continuumShortIdentifier(activeOperationID))
            """
        case .localSourceStarted(let bucket):
            "reading local source \(bucket.rendered)"
        case .localSourceMissed(let bucket):
            "local source missed \(bucket.rendered)"
        case .localSourceHit(let bucket, let count):
            "local source resolved \(bucket.rendered) count=\(count)"
        case .localUnavailable(let bucket):
            "no local snapshot \(bucket.rendered)"
        case .localReadSkipped(let bucket):
            "skipped local publication \(bucket.rendered)"
        case .markedStale(let bucket):
            "marked stale \(bucket.rendered)"
        case .remoteSourceStarted(let bucket):
            "requesting remote source \(bucket.rendered)"
        case .cachedSnapshotPublished(let bucket, let count):
            """
            published cached snapshot while refreshing \(bucket.rendered) \
            count=\(count)
            """
        case .loadCompleted(
            let bucket,
            let origin,
            let count,
            let hasNextPage
        ):
            """
            loaded \(bucket.rendered) origin=\(origin) count=\(count) \
            next-page=\(hasNextPage)
            """
        case .operationSuperseded(
            let bucket,
            let operation,
            let replacement,
            let replacementOperationID
        ):
            """
            superseded \(operation) \(bucket.rendered) by=\(replacement) \
            replacement=\(continuumShortIdentifier(replacementOperationID))
            """
        case .operationCancelled(let bucket, let operation):
            "cancelled \(operation) \(bucket.rendered)"
        case .operationFailed(let bucket, let operation, let error):
            """
            \(operation) failed \(bucket.rendered) \
            error=\(continuumErrorName(error))
            """
        case .mutationRequested(let bucket, let kind, let queued):
            """
            requested \(kind.label) \(bucket.rendered) queued=\(queued)
            """
        case .remoteMutationStarted(let bucket, let kind):
            "requesting remote \(kind.label) \(bucket.rendered)"
        case .mutationCompleted(
            let bucket,
            let kind,
            let count,
            let established
        ):
            """
            completed \(kind.label) \(bucket.rendered) count=\(count) \
            established=\(established)
            """
        case .mutationStep(let bucket, let step):
            "\(step.rawValue) \(bucket.rendered)"
        case .persistenceStarted(let bucket, let write):
            "writing \(write.rawValue) \(bucket.rendered)"
        case .persistenceCompleted(let bucket, let write):
            "wrote \(write.rawValue) \(bucket.rendered)"
        case .compositionRequested(let id, let policy):
            "requested instance=\(continuumShortIdentifier(id)) policy=\(policy)"
        case .compositionFinished(let id, let cancelled, let available, let errors):
            """
            \(cancelled ? "cancelled" : "finished") load instance=\(continuumShortIdentifier(id)) \
            available=\(available) errors=\(errors)
            """
        case .compositionEvaluated(let id, let available, let errors):
            "evaluated instance=\(continuumShortIdentifier(id)) available=\(available) errors=\(errors)"
        case .transformFailed(let id, let error):
            """
            transform \(error is CancellationError ? "cancelled" : "failed") \
            instance=\(continuumShortIdentifier(id)) error=\(continuumErrorName(error))
            """
        case .lookupStarted(let id, let retry):
            "resolving lookup=\(continuumShortIdentifier(id)) retry=\(retry)"
        case .lookupFinished(let id, let error):
            if let error {
                """
                lookup \(error is CancellationError ? "cancelled" : "failed") \
                lookup=\(continuumShortIdentifier(id)) error=\(continuumErrorName(error))
                """
            } else {
                "resolved lookup=\(continuumShortIdentifier(id))"
            }
        case .paginationRequested(let bucket):
            "requested next page \(bucket.rendered)"
        case .paginationWaitingForLoad(let bucket, let activeOperationID):
            """
            waiting for initial load \(bucket.rendered) \
            active=\(continuumShortIdentifier(activeOperationID))
            """
        case .paginationJoined(let bucket, let activeOperationID):
            """
            joined active next page \(bucket.rendered) \
            active=\(continuumShortIdentifier(activeOperationID))
            """
        case .paginationExhausted(let bucket, let count):
            """
            skipped next page because pagination is exhausted \
            \(bucket.rendered) count=\(count)
            """
        case .paginationCompleted(let bucket, let count, let hasNextPage):
            """
            loaded next page \(bucket.rendered) count=\(count) \
            next-page=\(hasNextPage)
            """
        case .invalidationReceived(let bucket):
            "received invalidation \(bucket.rendered)"
        case .invalidationStreamFailed(let bucket, let error):
            """
            invalidation stream failed \(bucket.rendered) \
            error=\(continuumErrorName(error))
            """
        }
    }
}

nonisolated enum ContinuumLogContext {
    @TaskLocal
    static var operationID: String?

    static func makeIdentifier() -> String {
        #if DEBUG
        UUID().uuidString
        #else
        ""
        #endif
    }

    static func withOperation<Result>(
        _ operation: () throws -> Result
    ) rethrows -> Result {
        #if DEBUG
        if operationID != nil {
            return try operation()
        }
        return try $operationID.withValue(makeIdentifier(), operation: operation)
        #else
        return try operation()
        #endif
    }

    static func withOperation<Result>(
        _ operation: () async throws -> Result
    ) async rethrows -> Result {
        #if DEBUG
        if operationID != nil {
            return try await operation()
        }
        return try await $operationID.withValue(
            makeIdentifier(),
            operation: operation
        )
        #else
        return try await operation()
        #endif
    }

    static func withOperationID<Result>(
        _ identifier: String,
        _ operation: () throws -> Result
    ) rethrows -> Result {
        #if DEBUG
        try $operationID.withValue(identifier, operation: operation)
        #else
        try operation()
        #endif
    }

    static func withOperationID<Result>(
        _ identifier: String,
        _ operation: () async throws -> Result
    ) async rethrows -> Result {
        #if DEBUG
        try await $operationID.withValue(
            identifier,
            operation: operation
        )
        #else
        try await operation()
        #endif
    }
}

nonisolated func continuumDebug(
    _ event: @autoclosure () -> ContinuumLogEvent
) {
    #if DEBUG
    let level = Continuum.debug
    guard level != .off else { return }

    let event = event()
    guard level.includes(event.minimumLevel) else { return }

    let message = event.renderedMessage(
        operationID: ContinuumLogContext.operationID
    )
    Logger(
        subsystem: "eu.lelfe.continuum",
        category: event.category
    ).debug("\(message, privacy: .public)")
    #endif
}

private nonisolated func continuumEscaped(_ value: String) -> String {
    value
        .replacingOccurrences(of: "\\", with: "\\\\")
        .replacingOccurrences(of: "\"", with: "\\\"")
        .replacingOccurrences(of: "\n", with: "\\n")
        .replacingOccurrences(of: "\r", with: "\\r")
        .replacingOccurrences(of: "\t", with: "\\t")
}

private nonisolated func continuumShortIdentifier(_ identifier: String) -> String {
    String(identifier.prefix(8)).uppercased()
}

private nonisolated func continuumSeconds(_ duration: Duration) -> String {
    let (seconds, attoseconds) = duration.components
    return "\(Double(seconds) + Double(attoseconds) / 1e18)s"
}

private nonisolated func continuumErrorName(_ error: any Error) -> String {
    String(reflecting: type(of: error))
        .split(separator: ".")
        .last
        .map(String.init)
        ?? "Error"
}

nonisolated extension Continuum.DebugLogLevel {
    func includes(_ minimumLevel: Self) -> Bool {
        switch (self, minimumLevel) {
        case (.normal, .normal),
             (.trace, .normal),
             (.trace, .trace):
            true
        case (.off, _),
             (.normal, .trace),
             (_, .off):
            false
        }
    }
}

private nonisolated extension LoadPolicy {
    var debugName: String {
        switch self {
        case .automatic:
            "automatic"
        case .local:
            "local"
        case .remote:
            "remote"
        }
    }
}
