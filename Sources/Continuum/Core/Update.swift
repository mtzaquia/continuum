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

/// A loadable snapshot observed directly or as a sequence of paired updates.
///
/// Use `any Source<Profile>` to accept a bucket or composition without specifying
/// its storage or mutation types. Iteration through an existential uses
/// `for try await`. Iteration alone never starts a load. An update pairs
/// availability and error. Observe progress separately through ``isLoading``.
///
/// You can pass the source to a child task. Reads and loads remain
/// isolated to the main actor.
///
/// A custom conformer passed to `Input(source)` receives ``load()`` for
/// every composition policy. Use `Input(id:update:load:)` to handle the
/// requested ``CompositionLoadPolicy`` explicitly.
@MainActor
public protocol Source<Snapshot>: AnyObject, Observable, AsyncSequence, Sendable
where AsyncIterator == AsyncStream<Update<Snapshot>>.Iterator {
    /// The payload of an available snapshot.
    associatedtype Snapshot: Sendable

    /// The current snapshot, or `.unavailable` before a value is established.
    var value: Availability<Snapshot> { get }

    /// The current failure, which can coexist with an available snapshot.
    var error: (any Error)? { get }

    /// Whether a full load is in progress, excluding subsequent pages.
    var isLoading: Bool { get }

    /// Loads using automatic source selection and reports failures through ``error``.
    /// Cancelling a bucket caller ends its wait while shared work can continue.
    func load() async
}

public extension Source {
    /// Whether a snapshot is available, including an empty collection or optional `nil`.
    var isLoaded: Bool { value.isAvailable }
}

/// Loads a local-only bucket with an explicit policy.
///
/// Use `any Source<Profile> & LocalLoading` to also observe the result.
/// Buckets with a remote use ``RemoteLoading`` even for local reads.
@MainActor
public protocol LocalLoading: Sendable {
    /// Reuses a published snapshot with `.automatic` or rereads storage with `.local`.
    func load(using policy: LocalLoadPolicy) async
}

/// Loads a remote-backed bucket with an explicit policy.
///
/// Accept `any RemoteLoading` to request a refresh without naming the snapshot.
/// Add ``Source`` to observe the value and any load failure.
@MainActor
public protocol RemoteLoading: Sendable {
    /// Selects automatic loading, a local read or a remote refresh.
    func load(using policy: LoadPolicy) async
}

// A bucket can return the outcome of the exact operation the caller joined.
// Keep this separate from the public, snapshot-independent loading protocols.
protocol SnapshotLoading<Snapshot>: Source {
    func loadSnapshotValue(using policy: LoadPolicy) async throws -> Snapshot
}

public extension Source where Self: RemoteLoading {
    /// Returns the snapshot selected by the policy, including an empty or nil payload.
    ///
    /// A bucket shares work with ``load()``. A required refresh throws its own
    /// failure even when an older value remains visible. Cancellation ends only
    /// this caller's wait. Superseded work throws `CancellationError`.
    /// A missing snapshot throws ``AvailabilityError/unavailable``.
    /// Custom sources report their current error first, then their value.
    func loadValue(using policy: LoadPolicy = .automatic) async throws -> Snapshot {
        try await loadResult(using: policy) { await load(using: policy) }
    }
}

public extension Source where Self: LocalLoading {
    /// Returns the published snapshot or reads local storage. Use `.local` to reread.
    ///
    /// Throws the read error, ``AvailabilityError/unavailable`` on a miss, or
    /// `CancellationError` for cancellation or supersession of a bucket read.
    /// Custom sources report their current error first, then their value.
    func loadValue(using policy: LocalLoadPolicy = .automatic) async throws -> Snapshot {
        try await loadResult(using: policy == .local ? .local : .automatic) { await load(using: policy) }
    }
}

private extension Source {
    func loadResult(using policy: LoadPolicy, fallback: () async -> Void) async throws -> Snapshot {
        try Task.checkCancellation()
        if let bucket = self as? any SnapshotLoading<Snapshot> {
            return try await bucket.loadSnapshotValue(using: policy)
        }
        await fallback()
        try Task.checkCancellation()
        if let error { throw error }
        return try value.get()
    }
}

/// Advances a local or remote collection in forward order.
///
/// Use `any Source<Posts> & Paginating` to also load and observe the snapshot.
@MainActor
public protocol Paginating: Sendable {
    /// The current cursor availability and next-page progress.
    var pagination: PaginationState { get }

    /// Loads the next page, leaving the snapshot error unchanged.
    ///
    /// At the end of the collection this returns without fetching. A failed
    /// page retains its cursor for an explicit retry. Cancelling a caller
    /// can leave an active page running for other observers.
    ///
    /// - Throws: A missing initial page, cancellation, or a page fetch or write failure.
    func loadNext() async throws
}

/// Exposes a set of named edits independently of observation and loading.
///
/// Use `any Mutating<PostMutations>` to give a caller just the edit capability.
@MainActor
public protocol Mutating<Operations>: Sendable {
    /// The declarations that determine the available calls.
    associatedtype Operations: MutationSet

    /// Edits that execute on the owning bucket.
    var mutations: BoundMutations<Operations> { get }
}

/// Clears a bucket's published state without requiring access to its snapshot.
///
/// Pass `any Resetting` to a caller that owns invalidation. A custom store
/// can retain data for the next load.
@MainActor
public protocol Resetting: Sendable {
    /// Discards the snapshot, error, freshness and pagination while preserving subscriptions.
    ///
    /// - Throws: A storage error, cancellation or supersession by another reset.
    func reset() async throws
}

// Preserve resets and successful snapshot refreshes across coalesced observations.
// Pages and edits keep the same revision so relationships can reuse matching IDs.
struct InputRevision: Equatable, Sendable {
    var reset: UInt = 0
    var refresh: UInt = 0
}

@MainActor
protocol CompositionSource: AnyObject {
    func load(in context: SourceLoadContext) async
    var inputRevision: InputRevision { get }
}

@MainActor
final class UpdateSubscribers<Snapshot: Sendable> {
    private typealias Continuation = AsyncStream<Update<Snapshot>>.Continuation
    private var subscribers: [UUID: Continuation] = [:]
    private var observation: ObservationSubscription?
    private var lastReset: UInt = 0
    private var wasIdle = true

    nonisolated func makeIterator<S: Source<Snapshot> & CompositionSource>(
        for source: S, observing: Bool = false
    ) -> AsyncStream<Update<Snapshot>>.Iterator {
        let id = UUID()
        let (stream, continuation) = AsyncStream<Update<Snapshot>>.makeStream()
        let registration = Task { @MainActor in
            guard !Task.isCancelled else { return }
            // Flush pending changes to existing subscribers before joining.
            if observing, observation?.change.isCurrent != true { observe(source) }
            let current = Update(value: source.value, error: source.error)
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
    private func observe<S: Source<Snapshot> & CompositionSource>(_ source: S) {
        let observation = self.observation ?? ObservationSubscription()
        self.observation = observation
        let (update, reset) = observation.track {
            (Update(value: source.value, error: source.error), source.inputRevision.reset)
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
