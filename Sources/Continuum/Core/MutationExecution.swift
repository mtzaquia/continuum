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

@MainActor
struct MutationExecution<Snapshot: Sendable> {
    enum Publication {
        case optimistic(Availability<Snapshot>)
        case confirmed(Availability<Snapshot>)
        case acknowledged
    }

    struct Edit<Response> {
        let snapshot: Availability<Snapshot>
        let confirmed: (Availability<Snapshot>, Response) -> Availability<Snapshot>
    }

    let read: () -> Availability<Snapshot>
    let beforeEdit: () async -> Void
    let ownsState: () -> Bool
    let publish: (Publication) async throws -> Void
    let remoteStarted: () -> Void
    let reload: () async -> Void

    func apply<Response>(_ prepare: (Snapshot) throws -> Edit<Response>?) async throws -> Edit<Response>? {
        await beforeEdit()
        try requireOwnership()
        let edit: Edit<Response>?
        switch read() {
        case .available(let snapshot): edit = try prepare(snapshot)
        case .unavailable: edit = nil
        }
        if let edit {
            try await publish(.optimistic(edit.snapshot))
            try requireOwnership()
        }
        return edit
    }

    func confirm<Value, Output>(
        _ edit: Edit<Value>?,
        remote: @MainActor () async throws -> MutationConfirmation<Value, Output>
    ) async throws -> MutationResult<Output> {
        let outcome = try await runRemote(remote)
        // A missing entry or a reset can prevent publication without losing the endpoint's output.
        guard ownsState(), let edit else {
            try Task.checkCancellation()
            return (outcome.output, nil)
        }
        let publication: Publication
        if let value = outcome.replacement {
            publication = .confirmed(edit.confirmed(read(), value))
        } else {
            publication = .acknowledged
        }
        return (outcome.output, try await publishConfirmation(publication))
    }

    private func publishConfirmation(_ publication: Publication) async throws -> (any Error)? {
        do {
            try await publish(publication)
            return nil
        } catch {
            try Task.checkCancellation()
            guard ownsState() else { return nil }
            // A store can cancel its own write after the endpoint succeeded.
            // Only cancellation of this task cancels the caller's operation.
            return error
        }
    }

    func runRemote<Response>(_ remote: @MainActor () async throws -> Response) async throws -> Response {
        try requireOwnership()
        remoteStarted()
        return try await remote()
    }

    private func requireOwnership() throws {
        try Task.checkCancellation()
        guard ownsState() else { throw CancellationError() }
    }
}
