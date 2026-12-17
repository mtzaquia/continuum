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

import Continuum
import Observation
import Testing

@Suite("Mapped sources", .timeLimit(.minutes(1)))
struct MappedSourceTests {
    @Test("A mapped source loads, marks stale and resets its upstream, and publishes before returning")
    func loading() async throws {
        let server = Server()
        let names = Bucket(remote: .snapshot { await server.fetch() })
        let labels: any Source<[Label]> & RemoteLoading & Resetting = MappedSource(names) { $0.map(Label.init) }

        #expect(labels.value == .unavailable)
        await labels.load()
        #expect(labels.value == .available([Label("a")]))
        #expect(!labels.isLoading)

        server.names = ["b"]
        await labels.load()
        #expect(labels.value == .available([Label("a")]))
        labels.markStale()
        await labels.load()
        #expect(labels.value == .available([Label("b")]))

        server.names = ["c"]
        await labels.load(using: .remote)
        #expect(labels.value == .available([Label("c")]))
        #expect(server.fetches == 3)

        try await labels.reset()
        #expect(labels.value == .unavailable)
        #expect(!names.isLoaded)
    }

    @Test("An explicit load publishes even when the upstream changes without suspending")
    func synchronousUpstream() async {
        let names = InstantSource()
        let labels = MappedSource(names) { $0.map(Label.init) }

        await labels.load()
        names.next = ["b"]
        await labels.load(using: .remote)
        #expect(labels.value == .available([Label("b")]))
    }

    @Test("A local-only upstream offers local policies")
    func localLoading() async {
        let names = Bucket(local: .inMemory(initialValue: .available(["a"])))
        let labels: any Source<[Label]> & LocalLoading = MappedSource(names) { $0.map(Label.init) }
        await labels.load(using: .local)
        #expect(labels.value == .available([Label("a")]))
    }

    @Test("An upstream failure is reported unchanged beside the last mapped value")
    func upstreamFailure() async {
        let server = Server()
        let names = Bucket(remote: .snapshot { try await server.fetchOrFail() })
        let labels = MappedSource(names) { $0.map(Label.init) }

        await labels.load()
        server.failure = Offline()
        await labels.load(using: .remote)
        #expect(labels.value == .available([Label("a")]))
        #expect(labels.error is Offline)
    }

    @Test("A throwing transform leaves the mapped value unavailable and reports its error")
    func transformFailure() async {
        let names = Bucket(remote: .snapshot { ["a"] })
        let labels = MappedSource(names) { (_: [String]) throws -> [Label] in throw Offline() }

        await labels.load()
        #expect(names.isLoaded)
        #expect(labels.value == .unavailable)
        #expect(labels.error is Offline)
    }

    @Test("Pages reach the upstream cursor and a failed page throws to the caller")
    func pagination() async throws {
        let server = Server()
        let names = Bucket(remote: .initial {
            Page(value: ["a"], next: 2)
        } next: { page in
            if let failure = await server.failure { throw failure }
            return Page(value: ["page\(page)"], next: nil)
        })
        let labels: any Source<[Label]> & RemoteLoading & Paginating = MappedSource(names) { $0.map(Label.init) }

        await labels.load()
        #expect(labels.pagination.hasNextPage)
        server.failure = Offline()
        await #expect(throws: Offline.self) { try await labels.loadNext() }
        #expect(labels.error == nil)
        #expect(labels.pagination.hasNextPage)

        server.failure = nil
        try await labels.loadNext()
        #expect(labels.value == .available([Label("a"), Label("page2")]))
        #expect(!labels.pagination.hasNextPage)
    }

    @Test("A forwarded mutation leaves the edit and the single reload to the upstream mutation")
    func forwardedMutation() async throws {
        let server = Server()
        let names = Bucket(
            remote: .snapshot { await server.fetch() },
            mutations: NameMutations(add: .remote { name in
                server.names.append(name)
                return server.names.count
            })
        )
        let labels: any Source<[Label]> & Mutating<LabelMutations> = MappedSource(
            names,
            mutations: LabelMutations(add: .forward { label in
                try await names.mutations.add(label.text)
            })
        ) { $0.map(Label.init) }

        let count = try await labels.mutations.add(Label("b"))
        #expect(count == 2)
        #expect(labels.value == .available([Label("a"), Label("b")]))
        #expect(server.fetches == 1)
    }

    @Test("A remote mutation refreshes the upstream after its endpoint, and a failure skips the refresh")
    func remoteMutation() async throws {
        let server = Server()
        let names = Bucket(remote: .snapshot { await server.fetch() })
        let labels = MappedSource(
            names,
            mutations: LabelMutations(add: .remote { label in
                if let failure = server.failure { throw failure }
                server.names.append(label.text)
                return server.names.count
            })
        ) { $0.map(Label.init) }

        await labels.load()
        #expect(try await labels.mutations.add(Label("b")) == 2)
        #expect(labels.value == .available([Label("a"), Label("b")]))
        #expect(server.fetches == 2)

        server.failure = Offline()
        await #expect(throws: Offline.self) { try await labels.mutations.add(Label("c")) }
        #expect(server.fetches == 2)
    }

    @Test("An optimistic declaration skips its edit, calls the endpoint and does not reload")
    func optimisticMutation() async throws {
        let server = Server()
        let names = Bucket(remote: .snapshot { await server.fetch() })
        let labels = MappedSource(
            names,
            mutations: LabelMutations(add: .update { labels, label in
                .available(labels + [label])
            } remote: { label in
                server.names.append(label.text)
                return .updated(.available([label]), returning: server.names.count)
            })
        ) { $0.map(Label.init) }

        await labels.load()
        #expect(try await labels.mutations.add(Label("b")) == 2)
        #expect(labels.value == .available([Label("a")]))
        #expect(server.fetches == 1)
    }

    @Test("A composition loads a mapped input once with its policy and follows its updates")
    func compositionInput() async throws {
        let server = Server()
        let names = Bucket(remote: .snapshot { await server.fetch() })
        let labels = MappedSource(names) { $0.map(Label.init) }
        let summary = Composition {
            Input(labels)
            Input(names)
        } transform: { labels, names in
            "\(labels.count)/\(names.count)"
        }

        await summary.load()
        server.names = ["a", "b"]
        await summary.load(using: .remoteWhenAvailable)
        #expect(summary.value == .available("2/2"))
        #expect(server.fetches == 2)
    }

    @Test("Iteration starts with the current mapped value and follows upstream updates")
    func iteration() async throws {
        let server = Server()
        let names = Bucket(remote: .snapshot { await server.fetch() })
        let labels: any Source<[Label]> = MappedSource(names) { $0.map(Label.init) }
        await labels.load()

        var updates = labels.makeAsyncIterator()
        #expect(try await updates.next()?.value == .available([Label("a")]))
        server.names = ["b"]
        await names.load(using: .remote)
        #expect(try await updates.next()?.value == .available([Label("b")]))
    }
}

private nonisolated struct Label: Equatable, Sendable {
    let text: String

    init(_ text: String) { self.text = text }
}

private nonisolated struct Offline: Error {}

private final class Server {
    var names = ["a"]
    var failure: Offline?
    private(set) var fetches = 0

    func fetch() -> [String] {
        fetches += 1
        return names
    }

    func fetchOrFail() throws -> [String] {
        if let failure { throw failure }
        return fetch()
    }
}

@MainActor
@Observable
private final class InstantSource: Source, RemoteLoading {
    typealias Element = Update<[String]>

    var next = ["a"]
    private(set) var value: Availability<[String]> = .unavailable
    let error: (any Error)? = nil
    let isLoading = false

    func load() async { value = .available(next) }
    func load(using policy: LoadPolicy) async { value = .available(next) }
    func markStale() {}

    nonisolated func makeAsyncIterator() -> AsyncStream<Element>.Iterator {
        AsyncStream { $0.finish() }.makeAsyncIterator()
    }
}

private struct NameMutations: RemoteMutationSet {
    typealias Snapshot = [String]
    let add: Mutation<String, Int>
}

private struct LabelMutations: RemoteMutationSet {
    typealias Snapshot = [Label]
    let add: Mutation<Label, Int>
}
