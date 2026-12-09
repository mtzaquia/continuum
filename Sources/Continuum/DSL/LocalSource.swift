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

import os

/// The backing store for one atomic ``Bucket`` snapshot.
///
/// Omit the source for an independent in-memory store per bucket or partition.
/// A custom source supplies reads and writes for the whole snapshot. The
/// published snapshot supplies synchronous observation and local mutation input.
/// Local operations are serialized per bucket across suspension points.
public struct LocalSource<Space: ContinuumKeySpace>: Sendable {
    struct Access: Sendable {
        let read: @Sendable () async throws -> Space.Snapshot?
        let write: (@Sendable (Space.Snapshot?) async throws -> Void)?
        let memory: OSAllocatedUnfairLock<Space.Snapshot?>?

        init(
            read: @escaping @Sendable () async throws -> Space.Snapshot?,
            write: (@Sendable (Space.Snapshot?) async throws -> Void)?,
            memory: OSAllocatedUnfairLock<Space.Snapshot?>? = nil
        ) {
            self.read = read
            self.write = write
            self.memory = memory
        }
    }

    typealias Binding = (access: Access, initialSnapshot: Space.Snapshot?)

    let bind: @Sendable (Space) -> Binding
    let invalidationSignal: InvalidationSignal?

    private init(
        invalidationSignal: InvalidationSignal? = nil,
        bind: @escaping @Sendable (Space) -> Binding
    ) {
        self.invalidationSignal = invalidationSignal
        self.bind = bind
    }

    /// Creates a read-only source with legacy bucket publication behavior.
    @available(*, deprecated, message: "Supply a persist: closure for a custom store, or use LocalSource.inMemory(initialValue:) for an in-memory seed.")
    public init(
        _ operation: @escaping @Sendable () async throws -> Space.Snapshot?
    ) {
        self.init { _ in (Access(read: operation, write: nil), nil) }
    }

    /// Creates a custom store for the bucket's complete snapshot.
    ///
    /// Return `nil` for absence and `[]` for a stored empty collection. Writes
    /// replace the complete normalized snapshot. A write of `nil` clears it.
    /// Subsequent reads should reflect successful writes.
    ///
    /// - Parameters:
    ///   - operation: Reads the currently stored snapshot.
    ///   - persistence: Replaces or removes the entire stored snapshot.
    public init(
        _ operation: @escaping @Sendable () async throws -> Space.Snapshot?,
        persist persistence:
            @escaping @Sendable (Space.Snapshot?) async throws -> Void
    ) {
        self.init { _ in (Access(read: operation, write: persistence), nil) }
    }

    /// Creates an independent memory store for each bucket using this source.
    ///
    /// - Parameter initialValue: The snapshot to normalize, store, and publish at construction.
    public static func inMemory(initialValue: Space.Snapshot? = nil) -> Self {
        memory(initialValue: initialValue, invalidationSignal: nil)
    }

    /// Creates a memory store that resets the bucket on each event.
    ///
    /// - Parameters:
    ///   - initialValue: The snapshot to normalize, store, and publish at construction.
    ///   - invalidationSignal: Creates a sequence for each bucket's lifetime.
    public static func inMemory<Events: AsyncSequence & Sendable>(
        initialValue: Space.Snapshot? = nil,
        invalidationSignal: @escaping @Sendable () -> Events
    ) -> Self {
        memory(initialValue: initialValue, invalidationSignal: InvalidationSignal(invalidationSignal))
    }

    private static func memory(
        initialValue: Space.Snapshot?,
        invalidationSignal: InvalidationSignal?
    ) -> Self {
        Self(invalidationSignal: invalidationSignal) { keySpace in
            let snapshot = initialValue.map(keySpace.normalized)
            let storage = OSAllocatedUnfairLock(initialState: snapshot)
            let access = Access(
                read: { storage.withLock { $0 } },
                write: { snapshot in storage.withLock { $0 = snapshot } },
                memory: storage
            )
            return (access, snapshot)
        }
    }
}
