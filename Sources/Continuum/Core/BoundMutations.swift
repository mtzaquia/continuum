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

/// The output of a successful operation and any failure saving its confirmed edit.
///
/// A remote refresh reports failures on the bucket and leaves `persistenceError` nil.
/// For optimistic edits, a non-nil `persistenceError` is the original storage error.
/// Retrying the endpoint can repeat an action that already succeeded.
public typealias MutationResult<Output> = (output: Output, persistenceError: (any Error)?)

@MainActor
protocol MutationOwner<Operations>: AnyObject, Sendable {
    associatedtype Operations: MutationSet

    func submit<Input, Output>(
        _ definition: MutationDefinition<Operations, Input, Output>, input: Input
    ) async throws -> MutationResult<Output>
}

/// The callable mutations of one bucket. Retaining this value retains the bucket.
///
/// Access a stored declaration by name, for example `posts.mutations.create(draft)`.
/// Only declarations from the bucket's mutation set participate in lookup.
@dynamicMemberLookup
public struct BoundMutations<Operations: MutationSet>: Sendable {
    let definitions: Operations
    let owner: any MutationOwner<Operations>

    /// Binds a declaration to this bucket. The call itself enters the queue.
    public subscript<Input, Output>(
        dynamicMember key: KeyPath<Operations, MutationDefinition<Operations, Input, Output>>
    ) -> BoundMutation<Input, Output> {
        let definition = definitions[keyPath: key]
        return BoundMutation { [owner] input in
            try await owner.submit(definition, input: input)
        }
    }
}

/// A named operation that retains its bucket and uses its current queue on each call.
public struct BoundMutation<Input: Sendable, Output: Sendable>: Sendable {
    let run: @MainActor @Sendable (Input) async throws -> MutationResult<Output>

    /// Runs the operation in submission order. Reset can revoke an in-flight
    /// edit while its endpoint still returns a result to the caller.
    ///
    /// - Returns: The output and any error persisting a confirmed change.
    /// - Throws: An edit, endpoint or pre-confirmation storage failure, or cancellation.
    @MainActor
    @discardableResult
    public func callAsFunction(_ input: Input) async throws -> MutationResult<Output> {
        try await run(input)
    }

    /// Runs an input-free operation with the same result and failure rules.
    @MainActor
    @discardableResult
    public func callAsFunction() async throws -> MutationResult<Output> where Input == Void {
        try await run(())
    }
}
