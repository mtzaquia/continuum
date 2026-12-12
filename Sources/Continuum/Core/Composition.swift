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

import Foundation
import Observation

/// The default aggregate for errors reported by a composition.
nonisolated public struct CompositionError: LocalizedError {
    /// The underlying errors in input declaration order.
    public let errors: [any Error]

    /// Creates an aggregate, expanding nested aggregates in place.
    public init(_ errors: [any Error]) {
        self.errors = errors.flatMap { ($0 as? CompositionError)?.errors ?? [$0] }
    }

    /// The description of the first underlying error.
    public var errorDescription: String? { errors.first?.localizedDescription }
}

@MainActor
struct CompositionInputState<Value: Sendable> {
    let value: Availability<Value>
    var revision = InputRevision()
    // Read operation errors separately from the transform's dependencies.
    var errors: @MainActor () -> [any Error] = { [] }

    func requireValue() -> Value {
        guard case .available(let value) = value else {
            preconditionFailure("A composition can only transform available inputs.")
        }
        return value
    }
}

@MainActor
struct CompositionEvaluation<Output: Sendable> {
    struct ErrorReport {
        let underlying: [any Error]
        let mapped: (any Error)?
        let unavailableWithoutError: [Bool]
    }

    let inputRevisions: [InputRevision]
    let value: Availability<Output>
    let reportErrors: @MainActor () -> ErrorReport
}

/// Combines observed inputs into a live result on the main actor.
///
/// Each iterator independently receives the current result followed by updates.
/// Initial unavailability is silent. Required reset transitions clear prior
/// outcomes before any accompanying failure. Errors never end observation.
/// Iterators retain the composition and buffer emitted updates independently.
/// Input changes can coalesce before an update is emitted.
///
/// Use `Input(composition)` as an input to another composition. Required
/// reset transitions propagate even when observation coalesces a reset and its
/// following result. Optional inputs consume that invalidation as `nil`.
@MainActor
@Observable
public final class Composition<Output: Sendable>: AsyncSequence {
    /// The availability and error delivered to each subscriber.
    public typealias Element = Update<Output>

    /// The current availability and error.
    public var latest: Element { .init(value: availability, error: error) }

    /// The composed value's availability, tracked separately from errors.
    public var availability: Availability<Output> { publishedValue }

    /// The current errors from inputs and the transform, mapped by `mapFailures`.
    ///
    /// Includes optional and nested input errors. The same mapped error is
    /// available in ``latest`` and in elements delivered by the sequence.
    public var error: (any Error)? { currentError }

    /// Whether any composition load is still waiting for its sources.
    public var isLoading: Bool { activeLoads > 0 }

    private(set) var inputRevision = InputRevision()
    private var publishedValue: Availability<Output> = .unavailable
    private(set) var underlyingErrors: [any Error] = []
    private var currentError: (any Error)?
    private var activeLoads = 0
    @ObservationIgnored private let evaluate: @MainActor () -> CompositionEvaluation<Output>
    @ObservationIgnored private let loadSources: [any LoadableSource]
    @ObservationIgnored private var subscribers: [UUID: AsyncStream<Element>.Continuation] = [:]
    @ObservationIgnored private var previousInputRevisions: [InputRevision] = []
    @ObservationIgnored private var previousUnavailableInputs: [Bool] = []
    @ObservationIgnored private let observation = ObservationSubscription()
    @ObservationIgnored private let errorObservation = ObservationSubscription()
    @ObservationIgnored private var reportErrors: (@MainActor () -> CompositionEvaluation<Output>.ErrorReport)?

    init(
        loadSources: [any LoadableSource],
        evaluate: @escaping @MainActor () -> CompositionEvaluation<Output>
    ) {
        self.loadSources = loadSources
        self.evaluate = evaluate
        recompute()
    }

    /// Loads participating sources and processes pending input observations.
    ///
    /// Each source loads once per call, including across nested compositions.
    /// Independent sources load concurrently. Observe failures through
    /// ``error`` or ``latest``.
    ///
    /// - Parameter policy: How to load each input using its available sources.
    public func load(using policy: CompositionLoadPolicy = .automatic) async {
        await SourceLoadContext.load(self, using: policy)
    }

    func load(in context: SourceLoadContext) async {
        activeLoads += 1
        defer { activeLoads -= 1 }
        await context.loadAll(loadSources)
        flushObservations()
    }

    private func flushObservations() {
        if !observation.change.isCurrent {
            recompute()
        } else if !errorObservation.change.isCurrent {
            let hadErrors = !underlyingErrors.isEmpty
            previousUnavailableInputs = recomputeErrors()
            if hadErrors || !underlyingErrors.isEmpty { yieldToSubscribers(latest) }
        }
    }

    private func recompute() {
        let wasIdle = latest.isIdle
        let state = observation.track { evaluate() } onChange: { [weak self] in
            self?.flushObservations()
        }
        reportErrors = state.reportErrors
        let unavailableInputs = recomputeErrors()
        publishedValue = state.value
        let revisions = zip(state.inputRevisions, previousInputRevisions)
        if revisions.contains(where: { $0.refresh != $1.refresh }) {
            inputRevision.refresh &+= 1
        }
        let invalidated = revisions.contains { $0.reset != $1.reset }
            || zip(unavailableInputs, previousUnavailableInputs).contains { $0 && !$1 }
        previousInputRevisions = state.inputRevisions
        previousUnavailableInputs = unavailableInputs
        let update = latest
        if invalidated || (!wasIdle && update.isIdle) {
            inputRevision.reset &+= 1
        }
        if invalidated, !wasIdle, !update.isIdle {
            yieldToSubscribers(.init(value: .unavailable))
        }
        if !wasIdle || !update.isIdle {
            yieldToSubscribers(update)
        }
    }

    private func recomputeErrors() -> [Bool] {
        guard let reportErrors else { return [] }
        let errors = errorObservation.track { reportErrors() } onChange: { [weak self] in
            self?.flushObservations()
        }
        if !underlyingErrors.isEmpty || !errors.underlying.isEmpty {
            underlyingErrors = errors.underlying
            currentError = errors.mapped
        }
        return errors.unavailableWithoutError
    }

    private func yieldToSubscribers(_ update: Element) {
        for continuation in subscribers.values { continuation.yield(update) }
    }

    /// Creates an independent subscription with unbounded buffering.
    /// Changes to availability or error can produce an element.
    nonisolated public func makeAsyncIterator() -> AsyncIterator {
        let id = UUID()
        let (stream, continuation) = AsyncStream<Element>.makeStream()
        let registration = Task { @MainActor in
            guard !Task.isCancelled else { continuation.finish(); return }
            subscribers[id] = continuation
            let update = latest
            if !update.isIdle { continuation.yield(update) }
        }
        continuation.onTermination = { [weak self] _ in
            registration.cancel()
            Task { @MainActor [weak self] in self?.subscribers[id] = nil }
        }
        return AsyncIterator(iterator: stream.makeAsyncIterator(), lifetime: BucketObservationLifetime {
            continuation.finish()
        }, owner: self)
    }

    /// Iterates outcomes while retaining the composition and its subscription.
    nonisolated public struct AsyncIterator: AsyncIteratorProtocol {
        private var iterator: AsyncStream<Element>.Iterator
        private let lifetime: BucketObservationLifetime
        private let owner: Composition

        fileprivate nonisolated init(
            iterator: AsyncStream<Element>.Iterator,
            lifetime: BucketObservationLifetime,
            owner: Composition
        ) {
            self.iterator = iterator
            self.lifetime = lifetime
            self.owner = owner
        }

        /// Waits for the next outcome, or returns `nil` after cancellation.
        @concurrent public mutating func next() async -> Element? {
            await iterator.next()
        }
    }
}

final class BucketObservationLifetime: Sendable {
    let finish: @Sendable () -> Void
    init(_ finish: @escaping @Sendable () -> Void) { self.finish = finish }
    deinit { finish() }
}


extension Composition: UpdateSource, LoadableSource, CompositionRevisionSource {}

public extension Composition {
    /// Creates a live, observable and asynchronously iterable snapshot composition.
    ///
    /// Required unavailability or a thrown transform leaves the output unavailable.
    /// Optional unavailable inputs supply `nil` and still contribute their errors.
    ///
    /// Construction selects conditional inputs and starts observing their
    /// current values. Call ``Composition/load(using:)`` to load sources.
    ///
    /// - Parameters:
    ///   - inputs: The snapshot and observable dependencies in transform order.
    ///   - mapFailures: Combines the full list of errors in declaration order,
    ///     followed by any thrown transform error. The default creates a
    ///     ``CompositionError``. Each evaluation maps the list once and shares
    ///     the result between ``error`` and ``latest``. Keep the
    ///     closure free of side effects.
    ///   - transform: Produces an output when all required inputs succeed.
    ///     Keep the closure free of side effects because observation can
    ///     reevaluate it.
    convenience init<each Value: Sendable>(
        @CompositionBuilder _ inputs: () -> CompositionInputs<repeat each Value>,
        mapFailures: @escaping @MainActor ([any Error]) -> any Error = { CompositionError($0) },
        transform: @escaping @MainActor (repeat each Value) throws -> Output
    ) {
        let inputs = inputs().inputs
        var loadSources: [any LoadableSource] = []
        for input in repeat each inputs {
            if let source = input.loadSource { loadSources.append(source) }
        }
        self.init(loadSources: loadSources) {
            let states = (repeat (each inputs).read())
            var inputRevisions: [InputRevision] = []
            var inputAvailability: [Bool] = []
            var reports: [@MainActor () -> [any Error]] = []
            for state in repeat each states {
                inputRevisions.append(state.revision)
                inputAvailability.append(state.value.isAvailable)
                reports.append(state.errors)
            }
            let value: Availability<Output>
            var transformError: (any Error)?
            if inputAvailability.contains(false) {
                value = .unavailable
            } else {
                do {
                    value = .available(try transform(repeat (each states).requireValue()))
                } catch {
                    value = .unavailable
                    transformError = error
                }
            }
            return .init(inputRevisions: inputRevisions, value: value) {
                let inputErrors = reports.map { $0() }
                var errors = inputErrors.flatMap { $0 }
                if let transformError { errors.append(transformError) }
                return .init(
                    underlying: errors,
                    mapped: errors.isEmpty ? nil : mapFailures(errors),
                    unavailableWithoutError: zip(inputAvailability, inputErrors).map { !$0 && $1.isEmpty }
                )
            }
        }
    }
}
