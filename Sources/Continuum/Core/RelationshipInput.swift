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

/// A root collection and its resolved entries, published together.
public struct ResolvedSnapshot<Element: Sendable, ID: Hashable & Sendable, Related: Sendable>: Sendable {
    /// Root entries in snapshot order.
    public let root: [Element]
    /// The related entry for each distinct ID in the root.
    public let related: [ID: Related]
}

@MainActor
@Observable
private final class RelationshipInput<Element: Sendable, ID: Hashable & Sendable, Related: Sendable>: LoadableSource {
    typealias Snapshot = ResolvedSnapshot<Element, ID, Related>

    private var availability: Availability<Snapshot> = .unavailable
    private var resolutionError: (any Error)?
    private var revision = InputRevision()

    private let root: Input<[Element]>
    private let key: KeyPath<Element, ID>
    private let resolve: @MainActor @Sendable (ID) async throws -> Related
    private let observation = ObservationSubscription()
    @ObservationIgnored private var rootRevision = InputRevision()
    @ObservationIgnored private var readRootErrors: @MainActor () -> [any Error] = { [] }
    @ObservationIgnored private var results: [ID: Result<Related, any Error>] = [:]
    @ObservationIgnored private var pending: [ID: Task<Void, Never>] = [:]
    @ObservationIgnored private var waiters: [UUID: AsyncStream<Void>.Continuation] = [:]

    init(
        root: Input<[Element]>,
        key: KeyPath<Element, ID>,
        resolve: @escaping @MainActor @Sendable (ID) async throws -> Related
    ) {
        self.root = root
        self.key = key
        self.resolve = resolve
        reconcile()
    }

    func read() -> CompositionInputState<Snapshot> {
        .init(value: availability, revision: revision, errors: {
            let rootErrors = self.readRootErrors()
            if let resolutionError = self.resolutionError { return rootErrors + [resolutionError] }
            return rootErrors
        })
    }

    func load(in context: SourceLoadContext) async {
        guard !Task.isCancelled else { return }
        // Only retry failures from before this load. The root can publish and
        // start new lookups while its own load is still running.
        let retry = resolutionError != nil
        let previous = rootRevision
        if let source = root.loadSource { await context.load(source) }
        guard !Task.isCancelled else { return }
        if retry || !observation.change.isCurrent {
            reconcile(retryFailures: retry && previous == rootRevision)
        }
        guard !pending.isEmpty else { return }

        // A page can add more IDs while this load waits. Cancelling a caller
        // ends only its wait, leaving the observed input alive.
        let id = UUID()
        let (stream, continuation) = AsyncStream<Void>.makeStream()
        waiters[id] = continuation
        defer { waiters[id] = nil }
        for await _ in stream {}
    }

    private func reconcile(retryFailures: Bool = false) {
        let state = observation.track(root.read) { [weak self] in
            self?.reconcile()
        }
        readRootErrors = state.errors
        let reset = rootRevision.reset != state.revision.reset
        if state.revision != rootRevision || !state.value.isAvailable {
            for task in pending.values { task.cancel() }
            pending.removeAll()
            results.removeAll()
        }
        rootRevision = state.revision
        if reset || !state.value.isAvailable {
            availability = .unavailable
            resolutionError = nil
            revision.reset &+= 1
            finishWaiting()
        }
        guard case .available(let elements) = state.value else { return }

        var seen: Set<ID> = []
        let ids = elements.map { $0[keyPath: key] }.filter { seen.insert($0).inserted }
        for (id, task) in pending where !seen.contains(id) {
            task.cancel()
            pending[id] = nil
        }
        results = results.filter { seen.contains($0.key) }

        var related: [ID: Related] = [:]
        var firstError: (any Error)?
        for id in ids {
            switch results[id] {
            case .success(let value):
                related.updateValue(value, forKey: id)
            case .failure(let error) where !retryFailures:
                if firstError == nil { firstError = error }
            default:
                if pending[id] == nil { startLookup(id) }
            }
        }
        guard pending.isEmpty else { return }

        // Publish only complete pairs. Report the first failure in root order.
        resolutionError = firstError
        if firstError == nil {
            revision.refresh = rootRevision.refresh
            availability = .available(.init(root: elements, related: related))
        }
        finishWaiting()
    }

    private func startLookup(_ id: ID) {
        pending[id] = Task { @MainActor [weak self, resolve] in
            guard !Task.isCancelled else { return }
            let result: Result<Related, any Error>
            do {
                result = .success(try await resolve(id))
            } catch {
                result = .failure(error)
            }
            guard let self, !Task.isCancelled else { return }
            pending[id] = nil
            results[id] = result
            if pending.isEmpty { reconcile() }
        }
    }

    private func finishWaiting() {
        for waiter in waiters.values { waiter.finish() }
        waiters.removeAll()
    }

    deinit {
        for task in pending.values { task.cancel() }
    }
}

public extension Input {
    /// Resolves each distinct ID in this array and publishes the root and related values together.
    ///
    /// The input observes the root. Reads inside `resolve` do not establish dependencies.
    /// Pages and edits reuse results for IDs still present. A successful full remote
    /// refresh resolves all IDs again. Resetting the root discards the pair.
    ///
    /// A failed lookup preserves the last complete pair. Load the composition to retry
    /// failed IDs. Load policies and `loads: false` only control loading the root.
    ///
    /// - Parameters:
    ///   - key: The related ID on each root element.
    ///   - resolve: Returns a value for one ID. Distinct lookups can run concurrently.
    func resolving<Element, ID, Related>(
        _ key: KeyPath<Element, ID>,
        _ resolve: @escaping @MainActor @Sendable (ID) async throws -> Related
    ) -> Input<ResolvedSnapshot<Element, ID, Related>> where Value == [Element] {
        let relationship = RelationshipInput(root: self, key: key, resolve: resolve)
        return Input<ResolvedSnapshot<Element, ID, Related>>(
            read: relationship.read,
            loadSource: relationship
        )
    }
}
