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
    var value: Availability<Snapshot> { get }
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
    var value: Availability<Snapshot> { latest.value }
    var error: (any Error)? { latest.error }

    func loadForComposition(using policy: CompositionLoadPolicy) async {}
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

@MainActor
final class UpdateSubscribers<Snapshot: Sendable> {
    private typealias Continuation = AsyncStream<Update<Snapshot>>.Continuation
    private var subscribers: [UUID: Continuation] = [:]
    private var observation: ObservationSubscription?
    private var lastReset: UInt = 0
    private var wasIdle = true

    nonisolated func makeIterator<Source: UpdateSource<Snapshot> & CompositionRevisionSource & Sendable>(
        for source: Source, observing: Bool = false
    ) -> AsyncStream<Update<Snapshot>>.Iterator {
        let id = UUID()
        let (stream, continuation) = AsyncStream<Update<Snapshot>>.makeStream()
        let registration = Task { @MainActor in
            guard !Task.isCancelled else { return }
            // Flush pending changes to existing subscribers before joining.
            if observing, observation?.change.isCurrent != true { observe(source) }
            let current = source.latest
            if subscribers.isEmpty {
                lastReset = source.inputRevision.reset
                wasIdle = current.isIdle
            }
            subscribers[id] = continuation
            if !current.isIdle { continuation.yield(current) }
        }
        // The stream retains its source until cancellation or iterator release.
        continuation.onTermination = { [weak self, source] _ in
            withExtendedLifetime(source) { registration.cancel() }
            Task { @MainActor [weak self] in
                guard let self else { return }
                self.subscribers[id] = nil
                if self.subscribers.isEmpty { self.observation = nil }
            }
        }
        return stream.makeAsyncIterator()
    }

    // Buckets expose their state through Observation. Compositions already
    // evaluate on change and publish directly so no evaluated result is lost.
    private func observe<Source: UpdateSource<Snapshot> & CompositionRevisionSource & Sendable>(_ source: Source) {
        let observation = self.observation ?? ObservationSubscription()
        self.observation = observation
        let (update, reset) = observation.track {
            (source.latest, source.inputRevision.reset)
        } onChange: { [weak self, weak source] in
            guard let source else { return }
            self?.observe(source)
        }
        publish(update, reset: reset)
    }

    func publish(_ update: Update<Snapshot>, reset: UInt) {
        guard !subscribers.isEmpty else { return }
        if !wasIdle && (update.isIdle || reset != lastReset) {
            for subscriber in subscribers.values { subscriber.yield(.init(value: .unavailable)) }
        }
        if !update.isIdle {
            for subscriber in subscribers.values { subscriber.yield(update) }
        }
        lastReset = reset
        wasIdle = update.isIdle
    }
}
