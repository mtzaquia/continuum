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

import IdentifiedCollections
import Observation

/// A root collection and its resolved entries, published together.
public struct ResolvedSnapshot<Root: Collection & Sendable, ID: Hashable & Sendable, Related: Sendable>: Sendable {
    /// Root entries in snapshot order.
    public let root: Root
    /// The related entry for each distinct ID in the root.
    public let related: [ID: Related]
}

@MainActor
@Observable
private final class RelationshipInput<Root: Collection & Sendable, ID: Hashable & Sendable, Related: Sendable> {
    typealias Snapshot = ResolvedSnapshot<Root, ID, Related>
    typealias Resolver = @Sendable @concurrent (ID) async throws -> Related

    // A lookup belongs to one ID and one attempt. Dropping it cancels
    // pending work, including when a refresh reuses the same ID.
    @MainActor
    private final class Lookup: Identifiable {
        nonisolated let id: ID
        private(set) var result: Result<Related, any Error>?
        private var task: Task<Void, Never>?

        var failed: Bool {
            if case .failure = result { return true }
            return false
        }

        init(
            id: ID,
            retry: Bool,
            resolve: @escaping Resolver,
            canStart: @escaping @MainActor () -> Bool,
            completed: @escaping @MainActor (Lookup) -> Void
        ) {
            self.id = id
            task = Task { [weak self] in
                guard canStart(), !Task.isCancelled else { return }
                let logID = ContinuumLogContext.makeIdentifier()
                continuumDebug(.lookupStarted(logID, retry: retry))
                let outcome: Result<Related, any Error>
                do {
                    outcome = .success(try await resolve(id))
                    continuumDebug(.lookupFinished(logID, error: nil))
                } catch {
                    continuumDebug(.lookupFinished(logID, error: error))
                    outcome = .failure(error)
                }
                guard let self else { return }
                result = outcome
                task = nil
                completed(self)
            }
        }

        deinit { task?.cancel() }
    }

    private var latest = Update<Snapshot>(value: .unavailable)
    private var revision = InputRevision()

    private let root: Input<Root>
    private let key: KeyPath<Root.Element, ID>
    private let resolve: Resolver
    private let observation = ObservationSubscription()
    @ObservationIgnored private var checkpoint: InvalidationCheckpoint
    @ObservationIgnored private var rootRevision = InputRevision()
    @ObservationIgnored private var elements: Root?
    @ObservationIgnored private var lookups: IdentifiedArrayOf<Lookup> = []
    @ObservationIgnored private var pendingCount = 0
    @ObservationIgnored private var completion: OperationCompletion?

    init(
        root: Input<Root>,
        key: KeyPath<Root.Element, ID>,
        resolve: @escaping Resolver
    ) {
        self.root = root
        checkpoint = InvalidationCheckpoint(root.invalidationKeys)
        self.key = key
        self.resolve = resolve
        observeRoot()
    }

    private var rootErrors: [any Error] = []

    func read() -> Input<Snapshot>.State {
        if !checkpoint.isCurrent { observeRoot() }
        var errors = rootErrors
        if let error = latest.error { errors.append(error) }
        return (latest.value, revision, errors)
    }

    func load(in context: SourceLoadContext) async {
        guard !Task.isCancelled else { return }
        // A refresh or another caller can replace an attempt while the root loads.
        let failures = latest.error == nil ? [] : lookups.elements.filter(\.failed)
        if let source = root.loadSource { await context.load(source) }
        guard !Task.isCancelled else { return }
        if !observation.change.isCurrent || !checkpoint.isCurrent { observeRoot() }
        for failed in failures where lookups[id: failed.id] === failed {
            lookups[id: failed.id] = startLookup(failed.id, retry: true)
            pendingCount += 1
        }
        guard pendingCount > 0 else { return }

        // A page can add more IDs while this load waits. Cancelling a caller
        // ends only its wait, leaving the observed input alive.
        if completion == nil { completion = OperationCompletion() }
        try? await completion?.waitUnlessCancelled()
    }

    private func observeRoot() {
        let state = observation.track(root.read) { [weak self] in
            self?.observeRoot()
        }
        // An optional input can absorb a reset and immediately produce the
        // same IDs. Results still belong to the previous key in that case.
        let invalidated = !checkpoint.isCurrent
        checkpoint.record()
        if !rootErrors.isEmpty || !state.errors.isEmpty { rootErrors = state.errors }
        let reset = invalidated || rootRevision.reset != state.revision.reset || !state.value.isAvailable
        if state.revision != rootRevision || reset { lookups.removeAll() }
        rootRevision = state.revision
        pendingCount = 0
        if reset {
            elements = nil
            latest = .init(value: .unavailable)
            revision.reset &+= 1
            finishWaiting()
        }
        guard case .available(let elements) = state.value else { return }
        self.elements = elements

        // Rebuild in first-occurrence order, retaining the attempts for IDs
        // still present after a page or an edit.
        var next: IdentifiedArrayOf<Lookup> = []
        for element in elements {
            let id = element[keyPath: key]
            guard next[id: id] == nil else { continue }
            let lookup = lookups[id: id] ?? startLookup(id)
            next.append(lookup)
            if lookup.result == nil { pendingCount += 1 }
        }
        lookups = next
        publishIfReady()
    }

    private func startLookup(_ id: ID, retry: Bool = false) -> Lookup {
        ContinuumLogContext.withOperation {
            Lookup(id: id, retry: retry, resolve: resolve) { [weak self] in
                // The root may have changed between scheduling and dispatch.
                guard let self else { return false }
                guard checkpoint.isCurrent else {
                    observeRoot()
                    return false
                }
                return true
            } completed: { [weak self] lookup in
                guard let self else { return }
                if !checkpoint.isCurrent {
                    // Rebuilding already counts every remaining lookup.
                    observeRoot()
                    return
                }
                guard lookups[id: id] === lookup else { return }
                pendingCount -= 1
                publishIfReady()
            }
        }
    }

    private func publishIfReady() {
        guard let elements, pendingCount == 0, observation.change.isCurrent else { return }
        // Preserve the last complete pair if any lookup failed. Iterating in
        // root order makes the reported error independent of completion order.
        do {
            var related = [ID: Related](minimumCapacity: lookups.count)
            for lookup in lookups {
                guard let result = lookup.result else { return }
                related.updateValue(try result.get(), forKey: lookup.id)
            }
            revision.refresh = rootRevision.refresh
            latest = .init(value: .available(.init(root: elements, related: related)))
        } catch {
            latest = .init(value: latest.value, error: error)
        }
        finishWaiting()
    }

    private func finishWaiting() {
        completion?.finish()
        completion = nil
    }
}

public extension Input where Value: Collection {
    /// Resolves each distinct ID in this collection and publishes the root and related values together.
    ///
    /// The input observes the root. Reads inside `resolve` do not establish dependencies.
    /// Pages and local or optimistic edits reuse results for IDs still present.
    /// A successful full refresh, including one triggered by a `.remote` mutation,
    /// or a local page restart resolves all IDs again. Resetting the root discards the pair.
    /// A changed root key also invalidates pending and cached lookups, even
    /// if an optional input immediately supplies the same IDs.
    ///
    /// A failed lookup preserves the last complete pair. The first failure in
    /// root order contributes to the composition's errors. Loading the composition
    /// retries failed attempts that are still current after the root loads.
    /// ``LoadForwarding`` controls the root load. Even `.skip` lets the
    /// resolver run for observed IDs and retry failures on a composition load.
    ///
    /// - Parameters:
    ///   - key: The related ID on each root element.
    ///   - resolve: Looks up one ID off the main actor. Distinct IDs can resolve
    ///     concurrently. Use `await` to read another bucket's published value.
    func resolving<ID, Related>(
        _ key: KeyPath<Value.Element, ID>,
        _ resolve: @escaping @Sendable @concurrent (ID) async throws -> Related
    ) -> Input<ResolvedSnapshot<Value, ID, Related>> {
        let relationship = RelationshipInput(root: self, key: key, resolve: resolve)
        return Input<ResolvedSnapshot<Value, ID, Related>>(
            read: relationship.read,
            loadSource: SourceLoad(relationship, perform: relationship.load),
            invalidationKeys: invalidationKeys
        )
    }
}
