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
protocol MutationOwner<Operations>: AnyObject, Sendable {
    associatedtype Operations: MutationSet

    func submit<Input, Output>(
        _ definition: MutationDefinition<Operations, Input, Output>, input: Input, kind: BucketMutationKind
    ) async throws -> Output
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
        let kind = BucketMutationKind.binding(key)
        return BoundMutation { [owner] input in
            try await owner.submit(definition, input: input, kind: kind)
        }
    }
}

/// A named operation that retains its bucket and uses its current queue on each call.
public struct BoundMutation<Input: Sendable, Output: Sendable>: Sendable {
    let run: @MainActor @Sendable (Input) async throws -> Output

    /// Adapts each argument on the main actor before submitting the original operation.
    /// The returned callable retains the same bucket and uses its current queue.
    public func mapInput<NewInput: Sendable>(
        _ transform: @escaping @MainActor @Sendable (NewInput) -> Input
    ) -> BoundMutation<NewInput, Output> {
        BoundMutation<NewInput, Output> { try await self(transform($0)) }
    }

    /// Converts the successful return value on the main actor after the operation finishes.
    /// The transform leaves the stored snapshot unchanged and skips failed calls.
    public func mapOutput<NewOutput: Sendable>(
        _ transform: @escaping @MainActor @Sendable (Output) -> NewOutput
    ) -> BoundMutation<Input, NewOutput> {
        BoundMutation<Input, NewOutput> { input in
            let output = try await self(input)
            return transform(output)
        }
    }

    /// Runs the operation in submission order. Reset can revoke an in-flight
    /// edit while its endpoint still returns a result to the caller.
    ///
    /// If saving a server confirmation fails, the bucket keeps the confirmed
    /// snapshot and validates it on the next automatic load.
    ///
    /// - Returns: The declared output, even if the confirmation could not be saved.
    /// - Throws: An edit, endpoint or pre-confirmation storage failure, or cancellation.
    @MainActor
    @discardableResult
    public func callAsFunction(_ input: Input) async throws -> Output {
        try await run(input)
    }

    /// Runs an input-free operation with the same result and failure rules.
    @MainActor
    @discardableResult
    public func callAsFunction() async throws -> Output where Input == Void {
        try await run(())
    }
}
