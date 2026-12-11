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
final class LocalPersistenceCoordinator<Space: ContinuumKeySpace> {
    private let access: LocalSource<Space>.Access
    private let logIdentity: BucketLogIdentity
    private let keySpace: Space
    private var tail: Task<Void, Never>?

    init(access: LocalSource<Space>.Access, keySpace: Space, logIdentity: BucketLogIdentity) {
        self.access = access
        self.keySpace = keySpace
        self.logIdentity = logIdentity
    }

    func persist(
        _ snapshot: Availability<Space.Snapshot>,
        restoring: Bool = false
    ) async throws {
        let write = access.write
        let logIdentity = logIdentity
        try await enqueue(ignoringCancellation: restoring) {
            continuumDebug(.persistenceStarted(logIdentity, destinations: 1))
            try await write(snapshot)
            try Task.checkCancellation()
            continuumDebug(.persistenceCompleted(logIdentity, destinations: 1))
        }
    }

    // Custom storage needs to finish its write first. Memory can commit in
    // the same main-actor turn as publication, after the caller checks ownership.
    func persistBeforePublication(_ snapshot: Space.Snapshot) async throws {
        if access.memory == nil {
            try await persist(.available(snapshot))
        }
    }

    // Keep the write, publication, and any rollback in one place in the I/O queue.
    // An opposite page request can cancel the write while the source is suspended.
    func persistPage(
        _ snapshot: Space.Snapshot,
        publish: @escaping @MainActor @Sendable () throws -> Void
    ) async throws {
        if access.memory != nil {
            try publish()
            return
        }

        let access = access
        let logIdentity = logIdentity
        try await enqueue {
            let previous = try await access.read()
            try Task.checkCancellation()
            do {
                continuumDebug(.persistenceStarted(logIdentity, destinations: 1))
                try await access.write(.available(snapshot))
                try Task.checkCancellation()
                continuumDebug(.persistenceCompleted(logIdentity, destinations: 1))
                try await publish()
            } catch {
                // The cancelled write may already have reached the store.
                // Restore it before another queued operation reads or writes.
                let rollback = Task { @concurrent in try await access.write(previous) }
                if case .failure(let error) = await rollback.result {
                    continuumDebug(.operationFailed(logIdentity, operation: "page-rollback", error: error))
                }
                throw error
            }
        }
    }

    func persistWithPublication(_ snapshot: Space.Snapshot) {
        guard let memory = access.memory else { return }
        continuumDebug(.persistenceStarted(logIdentity, destinations: 1))
        memory.withLock { $0 = .available(snapshot) }
        continuumDebug(.persistenceCompleted(logIdentity, destinations: 1))
    }

    var inMemorySnapshot: Availability<Space.Snapshot> {
        access.memory?.withLock { $0 } ?? .unavailable
    }

    func read() async throws -> Availability<Space.Snapshot> {
        let logIdentity = logIdentity
        let keySpace = keySpace
        let read = access.read
        return try await enqueue {
            continuumDebug(.localSourceStarted(logIdentity, index: 1, total: 1))
            let snapshot = try await read()
            try Task.checkCancellation()
            if case .available(let snapshot) = snapshot {
                continuumDebug(.localSourceHit(logIdentity, index: 1, count: keySpace.values(in: snapshot).count))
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
