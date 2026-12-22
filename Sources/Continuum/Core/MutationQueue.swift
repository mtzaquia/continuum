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

/// Serializes mutations across suspension points. Each reset replaces the
/// queue, so the bucket can check ownership by comparing queue identities.
@MainActor
final class MutationQueue<Checkpoint> {
    // Only the operation at the head can own a rollback point.
    var rollback: Checkpoint?
    private var tail: OperationCompletion?
    private(set) var idle: OperationCompletion?

    init(rollback: Checkpoint? = nil) {
        self.rollback = rollback
    }

    // Wake loads waiting on the old queue so they can check ownership
    // without waiting for a running endpoint to return.
    func revoke() {
        idle?.finish()
    }

    func run<Value: Sendable>(
        _ kind: BucketMutationKind,
        operation: @escaping @MainActor () async throws -> Value
    ) async throws -> Value {
        if tail == nil { idle = OperationCompletion() }
        let predecessor = tail
        let completion = OperationCompletion()
        tail = completion
        let task = Task { @MainActor in
            defer { finish(completion) }
            await predecessor?.waitUntilFinished()
            // A cancelled reset may still need to undo an optimistic write.
            if kind != .resetLocal { try Task.checkCancellation() }
            return try await operation()
        }

        return try await withTaskCancellationHandler {
            try await task.value
        } onCancel: {
            task.cancel()
        }
    }

    private func finish(_ completion: OperationCompletion) {
        rollback = nil
        if tail === completion {
            tail = nil
            idle?.finish()
            idle = nil
        }
        completion.finish()
    }
}
