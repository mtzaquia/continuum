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

/// The backing store for one atomic snapshot in a ``ValueBucket`` or ``IndexedBucket``.
///
/// Omit the source for an independent in-memory store per bucket or partition.
/// A custom source supplies reads and writes for the whole snapshot. The
/// published snapshot supplies synchronous observation and local mutation input.
/// Local operations are serialized per bucket across suspension points.
public struct LocalSource<Snapshot: Sendable>: Sendable {
    struct Access: Sendable {
        let read: @Sendable () async throws -> Availability<Snapshot>
        let write: @Sendable (Availability<Snapshot>) async throws -> Availability<Snapshot>
    }

    let access: Access?
    let initialValue: Availability<Snapshot>
    let invalidationSignal: InvalidationSignal?

    private init(initialValue: Availability<Snapshot>, invalidationSignal: InvalidationSignal?) {
        self.initialValue = initialValue
        self.invalidationSignal = invalidationSignal
        access = nil
    }

    /// Creates a store that returns the snapshot it committed.
    ///
    /// The bucket uses the write result for publication. A store can sort, filter,
    /// or otherwise transform the proposed snapshot. Return the value a subsequent
    /// read would see, ideally from the same transaction. An empty collection and
    /// an optional `nil` payload are both available snapshots. If the store
    /// saves the input unchanged, return the input after the write succeeds.
    ///
    /// - Parameters:
    ///   - operation: Reads the currently stored snapshot.
    ///   - persistence: Replaces the snapshot and returns the stored value. A clear
    ///     must return `.unavailable`. All other writes must return `.available`.
    public init(
        _ operation: @escaping @Sendable () async throws -> Availability<Snapshot>,
        persist persistence: @escaping @Sendable (Availability<Snapshot>) async throws -> Availability<Snapshot>
    ) {
        access = Access(read: operation, write: persistence)
        initialValue = .unavailable
        invalidationSignal = nil
    }

    /// Uses each bucket’s published snapshot as its local store.
    ///
    /// Reset clears the value without reapplying the seed.
    ///
    /// - Parameter initialValue: The snapshot to normalize and publish at construction.
    public static func inMemory(initialValue: Availability<Snapshot> = .unavailable) -> Self {
        Self(initialValue: initialValue, invalidationSignal: nil)
    }

    /// Creates a memory store that resets the bucket on each event.
    ///
    /// - Parameters:
    ///   - initialValue: The snapshot to normalize and publish at construction.
    ///   - invalidationSignal: Creates a sequence for each bucket's lifetime.
    public static func inMemory<Events: AsyncSequence & Sendable>(
        initialValue: Availability<Snapshot> = .unavailable,
        invalidationSignal: @escaping @Sendable () -> Events
    ) -> Self {
        Self(initialValue: initialValue, invalidationSignal: InvalidationSignal(invalidationSignal))
    }
}
