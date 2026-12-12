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

import Observation
import os

/// A failure to retrieve a value from ``Availability``.
nonisolated public enum AvailabilityError: Error {
    /// There is no available value.
    case unavailable
}

/// Whether a value exists, including an available optional payload of `nil`.
nonisolated public enum Availability<Value: Sendable>: Sendable {
    /// The current value.
    case available(Value)
    /// No value is available.
    case unavailable

    /// Whether this instance contains a value.
    public var isAvailable: Bool {
        if case .available = self { return true }
        return false
    }

    /// Returns the available value, including `nil` for an available optional payload.
    ///
    /// - Throws: ``AvailabilityError/unavailable`` when there is no value.
    public func get() throws(AvailabilityError) -> Value {
        guard case .available(let value) = self else { throw .unavailable }
        return value
    }

    /// Transforms an available value and propagates unavailability.
    public func map<Mapped: Sendable>(_ transform: (Value) throws -> Mapped) rethrows -> Availability<Mapped> {
        switch self {
        case .available(let value): .available(try transform(value))
        case .unavailable: .unavailable
        }
    }

    func flatMap<Mapped: Sendable>(_ transform: (Value) -> Availability<Mapped>) -> Availability<Mapped> {
        switch self {
        case .available(let value): transform(value)
        case .unavailable: .unavailable
        }
    }
}

extension Availability: Equatable where Value: Equatable {}

/// The availability and current error reported by an observable source.
nonisolated public struct Update<Snapshot: Sendable>: Sendable {
    /// The current snapshot availability.
    public let value: Availability<Snapshot>

    /// The current error, if any, regardless of snapshot availability.
    public let error: (any Error)?

    /// Creates an update with independent availability and error.
    public init(value: Availability<Snapshot>, error: (any Error)? = nil) {
        self.value = value
        self.error = error
    }

    var isIdle: Bool { !value.isAvailable && error == nil }
}

/// The public observation and loading contract for inputs to a composition.
///
/// Buckets and compositions conform to this protocol. Apps and libraries can
/// pass their own observable sources to ``Input``. Each source owns its loading,
/// reset, and subscription lifecycle.
@MainActor
public protocol UpdateSource<Snapshot>: AnyObject, Observable {
    /// The value published when the source succeeds.
    associatedtype Snapshot: Sendable

    /// The current snapshot availability and error.
    var latest: Update<Snapshot> { get }
    /// The availability from ``latest``. Sources with separate storage can
    /// provide this property for observation that tracks only the value.
    var availability: Availability<Snapshot> { get }
    /// The current error from ``latest``.
    var error: (any Error)? { get }

    /// Loads or refreshes the source as an input to a composition.
    ///
    /// The default for external sources is a no-op. Implement this method to
    /// participate in composition loads. Honor the policy using the sources
    /// available to this input. Include failures in the error field of ``latest``.
    func loadForComposition(using policy: CompositionLoadPolicy) async
}

public extension UpdateSource {
    var availability: Availability<Snapshot> { latest.value }
    var error: (any Error)? { latest.error }

    func loadForComposition(using policy: CompositionLoadPolicy) async {
        if let source = self as? any LoadableSource {
            await SourceLoadContext.load(source, using: policy)
        }
    }
}

// Preserve resets and successful snapshot refreshes across coalesced observations.
// Pages and edits keep the same revision so relationships can reuse matching IDs.
struct InputRevision: Equatable, Sendable {
    var reset: UInt = 0
    var refresh: UInt = 0
}

@MainActor
protocol CompositionRevisionSource: AnyObject {
    var inputRevision: InputRevision { get }
}

/// A participant in a composition load.
@MainActor
protocol LoadableSource: AnyObject, Sendable {
    var loadIdentity: ObjectIdentifier { get }
    func load(in context: SourceLoadContext) async
}

extension LoadableSource {
    var loadIdentity: ObjectIdentifier { ObjectIdentifier(self) }
}

/// Shares dependent loads for the duration of a single top-level load.
final class SourceLoadContext: Sendable {
    private struct State: Sendable {
        var isCancelled = false
        var loads: [ObjectIdentifier: Task<Void, Never>] = [:]
    }

    let policy: CompositionLoadPolicy
    private let state = OSAllocatedUnfairLock(initialState: State())

    private init(policy: CompositionLoadPolicy) { self.policy = policy }

    @MainActor
    static func load(_ source: any LoadableSource, using policy: CompositionLoadPolicy) async {
        let context = Self(policy: policy)
        await withTaskCancellationHandler {
            await source.load(in: context)
        } onCancel: {
            context.cancel()
        }
    }

    @MainActor
    func loadAll(_ sources: [any LoadableSource]) async {
        await withTaskGroup(of: Void.self) { group in
            for source in sources {
                group.addTask { await self.load(source) }
            }
        }
    }

    @MainActor
    func load(_ source: any LoadableSource) async {
        guard !Task.isCancelled else { return }
        let id = source.loadIdentity
        let task = state.withLock { state -> Task<Void, Never>? in
            guard !state.isCancelled else { return nil }
            if let task = state.loads[id] { return task }
            let task = Task { @MainActor in
                guard !Task.isCancelled else { return }
                await source.load(in: self)
            }
            state.loads[id] = task
            return task
        }
        await task?.value
    }

    private func cancel() {
        // The top-level call owns shared work, even if an individual branch stops waiting.
        let tasks = state.withLock { state in
            state.isCancelled = true
            return state.loads.values
        }
        for task in tasks { task.cancel() }
    }
}

func makeSourceObservation<Source: UpdateSource & Sendable>(
    _ source: Source
) -> (stream: AsyncStream<Update<Source.Snapshot>>, cancel: @Sendable () -> Void) {
    let (stream, continuation) = AsyncStream<Update<Source.Snapshot>>.makeStream(
        bufferingPolicy: .unbounded
    )
    let producer = Task { @MainActor in
        let (changes, changeContinuation) = AsyncStream<UInt>.makeStream(
            bufferingPolicy: .unbounded
        )
        var changeIterator = changes.makeAsyncIterator()
        var observationID: UInt = 0
        var emittedUpdate = false

        @MainActor func read(_ id: UInt) -> Update<Source.Snapshot> {
            withObservationTracking {
                source.latest
            } onChange: {
                changeContinuation.yield(id)
            }
        }

        defer {
            changeContinuation.finish()
            continuation.finish()
        }

        while Task.isCancelled == false {
            observationID &+= 1
            var observedID = observationID
            var update = read(observedID)

            if update.isIdle, emittedUpdate {
                await Task.yield()
                observationID &+= 1
                observedID = observationID
                update = read(observedID)
            }

            if !update.isIdle || emittedUpdate {
                emittedUpdate = !update.isIdle
                if case .terminated = continuation.yield(update) {
                    return
                }
            }

            var observedChange = false
            while let changedObservationID = await changeIterator.next() {
                if changedObservationID >= observedID {
                    observedChange = true
                    break
                }
            }
            guard observedChange else { return }
        }
    }
    continuation.onTermination = { @Sendable _ in
        producer.cancel()
    }
    return (stream, {
        continuation.finish()
        producer.cancel()
    })
}
