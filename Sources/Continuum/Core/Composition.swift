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

// Keep enough history to recognize a reset even if Observation coalesces
// the clear with another publication or a sibling's failure.
private struct InputStatus {
    let revision: InputRevision
    let isIdle: Bool

    func wasReset(since previous: Self) -> Bool {
        revision.reset != previous.revision.reset || (isIdle && !previous.isIdle)
    }
}

/// Combines observed inputs into a live result on the main actor.
///
/// Each iterator independently receives the current result followed by updates.
/// An initial state with neither value nor error is silent. Required resets
/// clear prior outcomes before any accompanying failure. Errors never end observation.
/// Iterators retain the composition and buffer emitted updates independently.
/// Input changes can coalesce before an update is emitted.
///
/// Use `Input(composition)` as an input to another composition. Required
/// reset transitions propagate even when observation coalesces a reset and its
/// following result. Optional inputs consume that invalidation as `nil`.
/// Reading ``value`` or ``error`` checks the invalidation keys of built-in
/// source inputs before returning cached output, including through nested compositions.
@MainActor
@Observable
public final class Composition<Output: Sendable>: AsyncSequence {
    /// The availability and error delivered to each subscriber.
    public typealias Element = Update<Output>

    /// The current output, unavailable when a required input is missing or the transform fails.
    public var value: Availability<Output> {
        if !checkpoint.isCurrent { recompute() }
        access(keyPath: \.current)
        return current.value
    }

    /// The mapped input and transform errors, even when an output is available.
    public var error: (any Error)? {
        if !checkpoint.isCurrent { recompute() }
        access(keyPath: \.current)
        return current.error
    }

    /// Whether any composition load is still waiting for its sources.
    public var isLoading: Bool { activeLoads > 0 }

    var invalidationKeys: [InvalidationKey] { checkpoint.keys }
    @ObservationIgnored private var checkpoint: InvalidationCheckpoint
    @ObservationIgnored private(set) var inputRevision = InputRevision()
    @ObservationIgnored private(set) var underlyingErrors: [any Error] = []
    @ObservationIgnored private var notifying = false
    @ObservationIgnored private var current = Element(value: .unavailable)
    private var activeLoads = 0
    private let logID = ContinuumLogContext.makeIdentifier()
    @ObservationIgnored private let evaluate: @MainActor (Composition) -> Void
    @ObservationIgnored private let loadSources: [SourceLoad]
    @ObservationIgnored private let observation = ObservationSubscription()
    @ObservationIgnored private let subscribers = UpdateSubscribers<Output>()
    @ObservationIgnored private var previousInputs: [InputStatus] = []

    /// Creates a live, observable and asynchronously iterable snapshot composition.
    ///
    /// Required unavailability or a thrown transform leaves the output unavailable.
    /// Unavailable optional inputs supply `nil`. Optional inputs contribute
    /// their errors unless declared with `.optional(ignoringErrors: true)`.
    ///
    /// Construction selects conditional inputs and starts observing their
    /// current values. Call ``Composition/load(using:)`` to load sources.
    ///
    /// - Parameters:
    ///   - inputs: The snapshot and observable dependencies in transform order.
    ///   - mapFailures: Combines the input errors in declaration order, excluding
    ///     ignored errors, followed by any thrown transform error. The default creates a
    ///     ``CompositionError``. Each evaluation maps the list once and shares
    ///     the result between ``error`` and the emitted update. Keep the
    ///     closure free of side effects.
    ///   - transform: Runs when all required values are available, even if an
    ///     input also reports an error. Throwing makes the output unavailable.
    ///     Value and error changes can rerun this closure. Declare observable
    ///     dependencies with `Input` and keep the transform free of side effects.
    public init<each Value: Sendable>(
        @CompositionBuilder _ inputs: () -> CompositionInputs<repeat each Value>,
        mapFailures: @escaping @MainActor ([any Error]) -> any Error = { CompositionError($0) },
        transform: @escaping @MainActor (repeat each Value) throws -> Output
    ) {
        let inputs = inputs().inputs
        var sources: [SourceLoad] = []
        var keys: [InvalidationKey] = []
        for input in repeat each inputs {
            if let source = input.loadSource { sources.append(source) }
            for key in input.invalidationKeys where !keys.contains(where: { $0 === key }) {
                keys.append(key)
            }
        }
        loadSources = sources
        checkpoint = InvalidationCheckpoint(keys)

        evaluate = { composition in
            let states = composition.observation.track {
                (repeat (each inputs).read())
            } onChange: { [weak composition] in
                composition?.recompute()
            }

            composition.checkpoint.record()
            var statuses: [InputStatus] = []
            var errors: [any Error] = []
            var ready = true
            for state in repeat each states {
                let available = state.value.isAvailable
                if !available { ready = false }
                statuses.append(InputStatus(revision: state.revision, isIdle: !available && state.errors.isEmpty))
                errors.append(contentsOf: state.errors)
            }

            var value: Availability<Output> = .unavailable
            if ready {
                do {
                    value = .available(try transform(repeat (each states).value.get()))
                } catch {
                    continuumDebug(.transformFailed(composition.logID, error))
                    errors.append(error)
                }
            }
            let update = Update(value: value, error: errors.isEmpty ? nil : mapFailures(errors))
            composition.publish(update, errors: errors, inputs: statuses)
        }
        recompute()
    }

    /// Loads participating sources and processes pending input observations.
    ///
    /// Each participating source loads once per call, including across nested
    /// compositions. Each input applies its own ``LoadForwarding`` rule.
    /// Independent sources load concurrently. Cancellation propagates to
    /// participating sources. Bucket waits end promptly while shared fetches
    /// continue. Custom input closures must cooperate with cancellation.
    /// Observe failures through ``error``.
    ///
    /// - Parameter policy: Forwarded to buckets, nested compositions and
    ///   explicit `Input` load closures. A custom ``Source`` passed directly
    ///   to `Input` receives only `load()`, even for `.local`.
    public func load(using policy: CompositionLoadPolicy) async {
        await ContinuumLogContext.withOperation {
            await load(in: SourceLoadContext(policy: policy))
        }
    }

    /// Loads participating inputs using automatic source selection.
    public func load() async {
        await load(using: .automatic)
    }

    func load(in context: SourceLoadContext) async {
        continuumDebug(.compositionRequested(logID, context.policy))
        activeLoads += 1
        defer { activeLoads -= 1 }
        await withDiscardingTaskGroup { group in
            for source in loadSources {
                group.addTask { await context.load(source) }
            }
        }
        if !observation.change.isCurrent || !checkpoint.isCurrent { recompute() }
        continuumDebug(.compositionFinished(
            logID, cancelled: Task.isCancelled, available: current.value.isAvailable, errors: underlyingErrors.count
        ))
    }

    private func recompute() {
        ContinuumLogContext.withOperation { evaluate(self) }
    }

    private func publish(_ update: Element, errors: [any Error], inputs: [InputStatus]) {
        let changes = zip(inputs, previousInputs)
        if changes.contains(where: { $0.revision.refresh != $1.revision.refresh }) {
            inputRevision.refresh &+= 1
        }
        if changes.contains(where: { $0.wasReset(since: $1) })
            || (!current.isIdle && update.isIdle) {
            inputRevision.reset &+= 1
        }
        continuumDebug(.compositionEvaluated(logID, available: update.value.isAvailable, errors: errors.count))
        previousInputs = inputs
        underlyingErrors = errors
        current = update
        subscribers.publish(update, reset: inputRevision.reset)
        // The checkpoint already reflects the new key. A synchronous
        // observer must see its matching outcome, even on a nested read.
        guard !notifying else { return }
        notifying = true
        withMutation(keyPath: \.current) {}
        notifying = false
    }

    /// An independent subscription to composed outcomes.
    public typealias AsyncIterator = AsyncStream<Element>.Iterator

    /// Creates an independent subscription with unbounded buffering.
    nonisolated public func makeAsyncIterator() -> AsyncIterator {
        subscribers.makeIterator(for: self)
    }
}

extension Composition: Source, CompositionSource {}

/// Two inputs referring to the same source share its load, even if they
/// expose different values to their transforms.
@MainActor
final class SourceLoad {
    private let owner: AnyObject?
    var id: ObjectIdentifier { ObjectIdentifier(owner ?? self) }
    let shouldLoad: @MainActor () -> Bool
    let perform: @MainActor (SourceLoadContext) async -> Void

    init(
        _ source: AnyObject?,
        shouldLoad: @escaping @MainActor () -> Bool = { true },
        perform: @escaping @MainActor (SourceLoadContext) async -> Void
    ) {
        owner = source
        self.shouldLoad = shouldLoad
        self.perform = perform
    }
}

/// One top-level call shares completion across all its branches. Each first
/// visit runs in the caller's task group, which also owns cancellation.
@MainActor
final class SourceLoadContext {
    let policy: CompositionLoadPolicy
    private var completions: [ObjectIdentifier: OperationCompletion] = [:]

    init(policy: CompositionLoadPolicy) { self.policy = policy }

    func load(_ source: SourceLoad) async {
        // A skipped input must leave the identity free for a sibling that forwards.
        guard !Task.isCancelled, source.shouldLoad() else { return }
        let id = source.id
        if let completion = completions[id] {
            try? await completion.waitUnlessCancelled()
            return
        }

        let completion = OperationCompletion()
        completions[id] = completion
        await source.perform(self)
        completion.finish()
    }
}
