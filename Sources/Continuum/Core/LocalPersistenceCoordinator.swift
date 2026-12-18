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

/// Reserves local reads and writes in bucket-call order. The task chain, rather
/// than actor isolation alone, keeps suspended source operations serialized.
@MainActor
final class LocalPersistenceCoordinator<Snapshot: Sendable> {
    private let readStored: @Sendable @concurrent () async throws -> Availability<Snapshot>
    private let writeStored: @Sendable @concurrent (PaginatedLocalWrite<Snapshot>) async throws -> Availability<Snapshot>
    private let logIdentity: BucketLogIdentity
    private var tail: Task<Void, Never>?

    init(
        access: LocalSource<Snapshot>.Access,
        logIdentity: BucketLogIdentity
    ) {
        readStored = access.read
        writeStored = { proposed in
            let stored = try await access.write(proposed)
            guard stored.isAvailable == proposed.payload.isAvailable else {
                throw ContinuumError.inconsistentStoredAvailability(namespace: logIdentity.namespace)
            }
            return stored
        }
        self.logIdentity = logIdentity
    }

    // Reserving a write in the serial I/O queue commits the operation to
    // finishing it. Resume superseding work on the main actor after the writer
    // has returned to its caller for synchronous publication.
    private var writes = 0
    private(set) var commit: OperationCompletion?

    var isCommitting: Bool { writes > 0 }

    func waitForCommit() async {
        while let commit { await commit.waitUntilFinished() }
    }

    func restore(_ stored: Availability<Snapshot>, ignoringCancellation: Bool) async throws {
        do {
            _ = try await write(.replace(stored), kind: .rollback, ignoringCancellation: ignoringCancellation)
        } catch {
            PersistenceFailure.rollback.report(logIdentity, error: error)
            throw error
        }
    }

    @discardableResult
    func persist(_ proposal: PaginatedLocalWrite<Snapshot>) async throws -> Availability<Snapshot> {
        let kind: StorageWrite = switch proposal {
        case .replace: .replace
        case .reset: .reset
        case .initialPage: .initialPage
        case .nextPage: .nextPage
        }
        return try await write(proposal, kind: kind, ignoringCancellation: false)
    }

    private func write(
        _ proposal: PaginatedLocalWrite<Snapshot>, kind: StorageWrite, ignoringCancellation: Bool
    ) async throws -> Availability<Snapshot> {
        if !isCommitting { commit = OperationCompletion() }
        writes += 1
        defer {
            writes -= 1
            if !isCommitting {
                commit?.finish()
                commit = nil
            }
        }
        let write = writeStored
        let logIdentity = logIdentity
        return try await enqueue(ignoringCancellation: ignoringCancellation) {
            continuumDebug(.persistenceStarted(logIdentity, kind))
            // A successful return means storage changed. Let the owner record
            // that commit before checking cancellation and deciding on rollback.
            let stored = try await write(proposal)
            continuumDebug(.persistenceCompleted(logIdentity, kind))
            return stored
        }
    }

    func read() async throws -> Availability<Snapshot> {
        let logIdentity = logIdentity
        let read = readStored
        return try await enqueue {
            continuumDebug(.localSourceStarted(logIdentity))
            let snapshot = try await read()
            try Task.checkCancellation()
            if case .available(let snapshot) = snapshot {
                continuumDebug(.localSourceHit(logIdentity, count: snapshotCount(snapshot)))
            } else {
                continuumDebug(.localSourceMissed(logIdentity))
            }
            return snapshot
        }
    }

    private func enqueue<Value: Sendable>(
        ignoringCancellation: Bool = false,
        operation: @escaping @Sendable () async throws -> Value
    ) async throws -> Value {
        let predecessor = tail
        // Local I/O has no main-actor work. Queue registration above is atomic
        // with bucket publication; the source closures execute off this actor.
        let task = Task { @concurrent in
            if let predecessor { await predecessor.value }
            try Task.checkCancellation()
            return try await operation()
        }
        let completion = Task { @concurrent in
            _ = await task.result
        }
        tail = completion
        defer {
            if tail == completion { tail = nil }
        }
        // Rollback must remain able to restore disk after caller cancellation.
        // It is still ordered before every subsequently submitted operation.
        if ignoringCancellation { return try await task.value }
        return try await withTaskCancellationHandler {
            try await task.value
        } onCancel: {
            task.cancel()
        }
    }
}
