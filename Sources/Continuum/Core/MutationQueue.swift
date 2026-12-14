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
    private(set) var tail: OperationCompletion?
    private var cancelResetTask: (() -> Void)?

    init(rollback: Checkpoint? = nil) {
        self.rollback = rollback
    }

    // Superseding a reset cancels its pending read. An endpoint already in
    // progress can still deliver its result to its own caller.
    func cancelReset() {
        cancelResetTask?()
    }

    func run<Value: Sendable>(
        _ kind: BucketMutationKind,
        operation: @escaping @MainActor () async throws -> Value
    ) async throws -> Value {
        let predecessor = tail
        let completion = OperationCompletion()
        tail = completion
        let task = Task { @MainActor in
            defer { finish(completion) }
            await predecessor?.waitUntilFinished()
            // Reset has already cleared memory and must handle its own rollback.
            if kind != .resetLocal { try Task.checkCancellation() }
            return try await operation()
        }
        if kind == .resetLocal { cancelResetTask = { task.cancel() } }

        return try await withTaskCancellationHandler {
            try await task.value
        } onCancel: {
            task.cancel()
        }
    }

    private func finish(_ completion: OperationCompletion) {
        // A reset is always the first operation in its queue.
        cancelResetTask = nil
        rollback = nil
        if tail === completion { tail = nil }
        completion.finish()
    }
}
