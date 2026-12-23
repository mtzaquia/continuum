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

/// An observed source or expression. Required inputs gate the transform.
@MainActor
public struct Input<Value: Sendable> {
    typealias State = (value: Availability<Value>, revision: InputRevision, errors: [any Error])
    let read: @MainActor () -> State
    let loadSource: SourceLoad?
    let invalidationKeys: [InvalidationKey]

    /// Observes a bucket, composition or other loadable source.
    ///
    /// Built-in sources share the composition policy and deduplicate work by identity.
    /// Other conformers receive `load()`. To handle the requested policy in
    /// an external dependency, use `Input(id:update:load:)`.
    ///
    /// - Parameters:
    ///   - source: The source to observe, even when loading is skipped.
    ///   - loadForwarding: When to forward a load request. `.ifUnavailable`
    ///     checks the source on each load, before any `.optional()` conversion.
    ///     Other inputs can independently request a load of the same source.
    public init(_ source: any Source<Value>, loadForwarding: LoadForwarding = .always) {
        let builtIn = source as? any CompositionSource
        let child = source as? Composition<Value>
        invalidationKeys = builtIn?.invalidationKeys ?? []
        read = {
            // Reading a keyed child can synchronously replace its errors.
            let value = source.value
            let errors = child?.underlyingErrors ?? source.error.map { [$0] } ?? []
            return (value, builtIn?.inputRevision ?? .init(), errors)
        }
        guard loadForwarding != .skip else {
            loadSource = nil
            return
        }
        loadSource = SourceLoad(source, shouldLoad: {
            loadForwarding == .always || !source.isLoaded
        }) { context in
            if let builtIn { await builtIn.load(in: context) }
            else { await source.load() }
        }
    }

    /// Observes external availability and failures without requiring a source conformance.
    ///
    /// - Parameters:
    ///   - id: An optional object shared by inputs that should load once per composition
    ///     load. Omit it for an independent load per input.
    ///   - update: Reads observable state synchronously. Return an unavailable value
    ///     with no error to signal a reset.
    ///   - load: Optional work that updates the observed state using the requested policy.
    public init(
        id: AnyObject? = nil,
        update: @escaping @MainActor () -> Update<Value>,
        load: (@MainActor (CompositionLoadPolicy) async -> Void)? = nil
    ) {
        read = {
            let result = update()
            return (result.value, .init(), result.error.map { [$0] } ?? [])
        }
        invalidationKeys = []
        loadSource = load.map { perform in SourceLoad(id) { await perform($0.policy) } }
    }

    /// Reads an observable expression. A domain `nil` is an available value.
    public init(_ read: @escaping @MainActor () -> Value) {
        self.init(read: { (.available(read()), .init(), []) })
    }

    init(
        read: @escaping @MainActor () -> State,
        loadSource: SourceLoad? = nil,
        invalidationKeys: [InvalidationKey] = []
    ) {
        self.invalidationKeys = invalidationKeys
        self.read = read
        self.loadSource = loadSource
    }

    /// Supplies the available value or `nil` if the source is unavailable.
    ///
    /// - Parameter ignoringErrors: Pass `true` to omit this input's errors from
    ///   the composition. The source keeps its errors and any retained value.
    @_disfavoredOverload
    public func optional(ignoringErrors: Bool = false) -> Input<Value?> {
        optional(ignoringErrors: ignoringErrors) { $0 }
    }

    /// Supplies `nil` for an unavailable optional snapshot without adding another optional layer.
    ///
    /// - Parameter ignoringErrors: Pass `true` to omit this input's errors from
    ///   the composition. The source keeps its errors and any retained value.
    public func optional<Wrapped: Sendable>(ignoringErrors: Bool = false) -> Input<Wrapped?> where Value == Wrapped? {
        optional(ignoringErrors: ignoringErrors) { $0 }
    }

    private func optional<Wrapped: Sendable>(
        ignoringErrors: Bool,
        _ wrap: @escaping @MainActor (Value) -> Wrapped?
    ) -> Input<Wrapped?> {
        Input<Wrapped?>(read: {
            let state = read()
            let value: Wrapped? = switch state.value {
            case .available(let value): wrap(value)
            case .unavailable: nil
            }
            return (.available(value), .init(), ignoringErrors ? [] : state.errors)
        }, loadSource: loadSource, invalidationKeys: invalidationKeys)
    }
}

/// Typed dependencies accumulated by ``CompositionBuilder``.
@MainActor
public struct CompositionInputs<each Value: Sendable> {
    let inputs: (repeat Input<each Value>)
}

/// Combines typed dependencies, selecting conditional branches at construction.
@MainActor
@resultBuilder
public enum CompositionBuilder {
    /// Converts one input into a single transform parameter.
    public static func buildExpression<T>(_ input: Input<T>) -> CompositionInputs<T> {
        .init(inputs: input)
    }

    /// Starts a list of inputs.
    public static func buildPartialBlock<each T>(
        first: CompositionInputs<repeat each T>
    ) -> CompositionInputs<repeat each T> { first }

    /// Appends inputs while preserving their individual transform parameters.
    public static func buildPartialBlock<each A, each B>(
        accumulated: CompositionInputs<repeat each A>,
        next: CompositionInputs<repeat each B>
    ) -> CompositionInputs<repeat each A, repeat each B> {
        let a = accumulated.inputs
        let b = next.inputs
        return .init(inputs: (repeat each a, repeat each b))
    }

    /// Selects the first branch with a matching output shape.
    public static func buildEither<each T>(
        first: CompositionInputs<repeat each T>
    ) -> CompositionInputs<repeat each T> { first }

    /// Selects the second branch with a matching output shape.
    public static func buildEither<each T>(
        second: CompositionInputs<repeat each T>
    ) -> CompositionInputs<repeat each T> { second }

    /// Supplies optional parameters for conditionally included inputs.
    public static func buildOptional<each T>(
        _ component: CompositionInputs<repeat each T>?
    ) -> CompositionInputs<repeat (each T)?> {
        if let component {
            let inputs = component.inputs
            return .init(inputs: (repeat (each inputs).optional()))
        }
        return .init(inputs: (repeat absent((each T).self)))
    }

    private static func absent<T: Sendable>(_: T.Type) -> Input<T?> {
        Input { Optional<T>.none }
    }
}
