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
    private let readStored: @Sendable () async throws -> Availability<Snapshot>
    private let writeStored: @Sendable (Availability<Snapshot>) async throws -> Availability<Snapshot>
    private let logIdentity: BucketLogIdentity
    private let count: @Sendable (Snapshot) -> Int
    private var tail: Task<Void, Never>?

    init(
        access: LocalSource<Snapshot>.Access,
        normalize: @escaping @Sendable (Snapshot) -> Snapshot,
        count: @escaping @Sendable (Snapshot) -> Int,
        logIdentity: BucketLogIdentity
    ) {
        readStored = access.read
        writeStored = { proposed in
            let stored = try await access.write(proposed)
            guard stored.isAvailable == proposed.isAvailable else {
                throw ContinuumError.inconsistentStoredAvailability(namespace: logIdentity.namespace)
            }
            return stored.map(normalize)
        }
        self.count = count
        self.logIdentity = logIdentity
    }

    // Reserving a write in the serial I/O queue commits the operation to
    // finishing it. Resume superseding work on the main actor after the writer
    // has returned to its caller for synchronous publication.
    private var writes = 0
    private var waiters: [CheckedContinuation<Void, Never>] = []

    var isCommitting: Bool { writes > 0 }

    func waitForCommit() async {
        while isCommitting {
            await withCheckedContinuation { waiters.append($0) }
        }
    }

    enum WritePurpose {
        case snapshot, page, rollback
    }

    @discardableResult
    func persist(
        _ snapshot: Availability<Snapshot>,
        purpose: WritePurpose = .snapshot
    ) async throws -> Availability<Snapshot> {
        writes += 1
        defer {
            writes -= 1
            if !isCommitting {
                for waiter in waiters { waiter.resume() }
                waiters.removeAll()
            }
        }
        let write = writeStored
        let read = readStored
        let logIdentity = logIdentity
        return try await enqueue(ignoringCancellation: purpose == .rollback) {
            let previous = purpose == .page ? try await read() : nil
            try Task.checkCancellation()
            continuumDebug(.persistenceStarted(logIdentity, destinations: 1))
            do {
                let stored = try await write(snapshot)
                try Task.checkCancellation()
                continuumDebug(.persistenceCompleted(logIdentity, destinations: 1))
                return stored
            } catch {
                if let previous {
                    do { _ = try await write(previous) } catch {
                        continuumDebug(.operationFailed(logIdentity, operation: "page-rollback", error: error))
                    }
                }
                throw error
            }
        }
    }

    func read() async throws -> Availability<Snapshot> {
        let logIdentity = logIdentity
        let count = count
        let read = readStored
        return try await enqueue {
            continuumDebug(.localSourceStarted(logIdentity, index: 1, total: 1))
            let snapshot = try await read()
            try Task.checkCancellation()
            if case .available(let snapshot) = snapshot {
                continuumDebug(.localSourceHit(logIdentity, index: 1, count: count(snapshot)))
            } else {
                continuumDebug(.localSourceMissed(logIdentity, index: 1))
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
