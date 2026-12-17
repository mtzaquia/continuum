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

/// A one-shot signal. Ordered work must wait for its predecessor, while a
/// load caller can stop waiting without cancelling the operation it joined.
@MainActor
final class OperationCompletion {
    private var finished = false
    private var nextID = 0
    private var waiters: [Int: CheckedContinuation<Void, Never>] = [:]

    func waitUntilFinished() async {
        nextID += 1
        await suspend(id: nextID, cancellable: false)
    }

    func waitUnlessCancelled() async throws {
        try Task.checkCancellation()
        guard !finished else { return }
        nextID += 1
        let id = nextID
        await withTaskCancellationHandler {
            await suspend(id: id, cancellable: true)
        } onCancel: {
            // Registration, removal and finish all run on the same actor.
            Task { @MainActor in self.waiters.removeValue(forKey: id)?.resume() }
        }
        try Task.checkCancellation()
    }

    private func suspend(id: Int, cancellable: Bool) async {
        // Check at registration in case cancellation preceded the handler.
        await withCheckedContinuation { continuation in
            if finished || (cancellable && Task.isCancelled) {
                continuation.resume()
            } else {
                waiters[id] = continuation
            }
        }
    }

    func finish() {
        finished = true
        for waiter in waiters.values { waiter.resume() }
        waiters.removeAll()
    }
}

/// The bucket owns the task. Its result is shared even if all callers leave.
@MainActor
final class SharedLoad {
    private let completion = OperationCompletion()
    private let task: Task<Void, any Error>

    init(_ operation: @escaping @MainActor () async throws -> Void) {
        task = Task { [completion] in
            defer { completion.finish() }
            try await operation()
        }
    }

    func wait() async throws {
        try await completion.waitUnlessCancelled()
        let result = await task.result
        try Task.checkCancellation()
        try result.get()
    }

    // A confirmed mutation must keep its queue slot through the refresh,
    // even if its caller cancels. The load publishes its own errors.
    func waitUntilFinished() async {
        await completion.waitUntilFinished()
    }

    func cancel() { task.cancel() }
}
