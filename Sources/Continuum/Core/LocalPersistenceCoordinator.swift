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
    let usesLegacyPublication: Bool
    let sourceCount: Int
    let writableCount: Int
    private var tail: Task<Void, Never>?

    init(accesses: [LocalSource<Space>.Access], keySpace: Space, logIdentity: BucketLogIdentity) {
        let writers = accesses.compactMap(\.write)
        sourceCount = accesses.count
        writableCount = writers.count
        usesLegacyPublication = accesses.count > 1 || writers.isEmpty
        access = accesses.count == 1 ? accesses[0] : Self.combineLegacySources(accesses, writers: writers)
        self.keySpace = keySpace
        self.logIdentity = logIdentity
    }

    func persist(
        _ snapshot: Space.Snapshot?,
        restoring: Bool = false
    ) async throws {
        guard let write = access.write else { return }
        let logIdentity = logIdentity
        let writableCount = writableCount
        try await enqueue(ignoringCancellation: restoring) {
            continuumDebug(.persistenceStarted(logIdentity, destinations: writableCount))
            try await write(snapshot)
            try Task.checkCancellation()
            continuumDebug(.persistenceCompleted(logIdentity, destinations: writableCount))
        }
    }

    // Custom storage needs to finish its write first. Memory can commit in
    // the same main-actor turn as publication, after the caller checks ownership.
    func persistBeforePublication(_ snapshot: Space.Snapshot) async throws {
        if access.memory == nil {
            try await persist(snapshot)
        }
    }

    func persistWithPublication(_ snapshot: Space.Snapshot) {
        guard let memory = access.memory else { return }
        continuumDebug(.persistenceStarted(logIdentity, destinations: writableCount))
        memory.withLock { $0 = snapshot }
        continuumDebug(.persistenceCompleted(logIdentity, destinations: writableCount))
    }

    var inMemorySnapshot: Space.Snapshot? {
        access.memory?.withLock { $0 }
    }

    func read() async throws -> Space.Snapshot? {
        let logIdentity = logIdentity
        let keySpace = keySpace
        let read = access.read
        return try await enqueue {
            continuumDebug(.localSourceStarted(logIdentity, index: 1, total: 1))
            let snapshot = try await read()
            try Task.checkCancellation()
            if let snapshot {
                continuumDebug(.localSourceHit(logIdentity, index: 1, count: keySpace.values(in: snapshot).count))
            } else {
                continuumDebug(.localSourceMissed(logIdentity, index: 1))
            }
            return snapshot
        }
    }

    // Existing configurations can still combine sources. New configurations
    // use one read/write pair through the same serialization and load paths.
    private static func combineLegacySources(
        _ accesses: [LocalSource<Space>.Access],
        writers: [@Sendable (Space.Snapshot?) async throws -> Void]
    ) -> LocalSource<Space>.Access {
        let write: (@Sendable (Space.Snapshot?) async throws -> Void)?
        if writers.isEmpty {
            write = nil
        } else {
            write = { snapshot in
                for writer in writers {
                    try Task.checkCancellation()
                    try await writer(snapshot)
                }
            }
        }
        return .init(read: {
            for access in accesses {
                try Task.checkCancellation()
                if let snapshot = try await access.read() { return snapshot }
            }
            return nil
        }, write: write)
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
