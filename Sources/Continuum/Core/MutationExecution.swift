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
    let step: (MutationStep) -> Void
    let remoteStarted: () -> Void
    let reload: () async -> Void

    func apply<Response>(_ prepare: (Snapshot) throws -> Edit<Response>?) async throws -> Edit<Response>? {
        await beforeEdit()
        try requireOwnership()
        let edit: Edit<Response>?
        switch read() {
        case .available(let snapshot):
            edit = try prepare(snapshot)
            if edit == nil { step(.skippedEntry) }
        case .unavailable:
            step(.skippedSnapshot)
            edit = nil
        }
        if let edit {
            try await publish(.optimistic(edit.snapshot))
            try requireOwnership()
        }
        return edit
    }

    func confirm<Value, Input: Sendable, Output>(
        _ edit: Edit<Value>?,
        input: Input,
        remote: @Sendable @concurrent (Input) async throws -> MutationConfirmation<Value, Output>
    ) async throws -> Output {
        let outcome = try await runRemote(remote, input: input)
        // A missing entry or a reset can prevent publication without losing the endpoint's output.
        guard ownsState(), let edit else { return outcome.output }
        if let value = outcome.replacement {
            try await publish(.confirmed(edit.confirmed(read(), value)))
        } else {
            try await publish(.acknowledged)
        }
        return outcome.output
    }

    func runRemote<Input: Sendable, Response: Sendable>(
        _ remote: @Sendable @concurrent (Input) async throws -> Response,
        input: Input
    ) async throws -> Response {
        try requireOwnership()
        remoteStarted()
        return try await remote(input)
    }

    private func requireOwnership() throws {
        try Task.checkCancellation()
        guard ownsState() else { throw CancellationError() }
    }
}
