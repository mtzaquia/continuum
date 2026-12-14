import Continuum
import Foundation
import Observation

nonisolated struct Product: Identifiable, Hashable, Sendable {
    let id: Int
    let name: String
    let detail: String
    let price: Int
}

typealias Products = IdentifiedArrayOf<Product>

nonisolated enum CatalogMutation: Sendable {
    case store(Product)
    case remove(Int)
}

nonisolated enum Shelf: String, CaseIterable, Identifiable, Sendable {
    case home
    case office

    var id: Self { self }
    var title: String { rawValue.capitalized }
}

nonisolated struct DemoActivity: Identifiable, Sendable {
    nonisolated enum Kind: Sendable {
        case request
        case cache
        case remote
        case mutation
        case success
        case failure
    }

    let id = UUID()
    let kind: Kind
    let title: String
    let detail: String
    let date = Date()
}

@Observable
final class DemoCatalog {
    let products: Bucket<Products, CatalogMutation, LoadingKind.RemotePaginated>
    let recommendations: Partitioned<Shelf, Bucket<Products, Never, LoadingKind.Remote>>

    private(set) var activity = [
        DemoActivity(
            kind: .cache,
            title: "Memory cache seeded",
            detail: "Two stale products are ready for the first frame."
        ),
    ]
    private(set) var isFailureQueued = false

    private let remote: DemoRemote

    init() {
        let cache = DemoCache(snapshot: .available([
            Product(id: 1, name: "Cached notebook", detail: "Available on the first frame", price: 12),
            Product(id: 2, name: "Cached pen", detail: "Replaced by the remote snapshot", price: 4),
        ]))
        let remote = DemoRemote()
        self.remote = remote

        products = Bucket(
            name: "sample.products",
            local: .read {
                await cache.load()
            } write: { write in
                try await cache.persist(write)
            },
            remote: .initial(staleAfter: .zero) {
                let page = try await remote.products(after: nil)
                return Page(value: Products(uniqueElements: page.values), next: page.next)
            } next: { cursor in
                let page = try await remote.products(after: cursor)
                return Page(value: Products(uniqueElements: page.values), next: page.next)
            },
            mutate: { (operation: CatalogMutation) in
                switch operation {
                case .store(let product):
                    return .update { items in
                        var items = items
                        items.updateOrAppend(product)
                        return .available(items)
                    } remote: {
                        _ = try await remote.store(product)
                        return .acknowledged
                    }
                case .remove(let id):
                    return .update { items in
                        var items = items
                        items.remove(id: id)
                        return .available(items)
                    } remote: {
                        try await remote.remove(id: id)
                        return .acknowledged
                    }
                }
            }
        )

        recommendations = Partitioned { shelf in
            Bucket(
                name: "sample.recommendations",
                remote: .snapshot { try await remote.recommendations(for: shelf) }
            )
        }
    }

    func loadCatalog() async {
        record(
            .request,
            title: "Refresh requested",
            detail: "An automatic load with zero freshness publishes cached data, then validates it remotely."
        )
        await products.load()
        isFailureQueued = await remote.shouldFailNextCatalogRequest
        guard !Task.isCancelled else { return }
        if let error = products.error {
            record(
                .failure,
                title: "Refresh failed",
                detail: error.localizedDescription
            )
        } else if case .available(let snapshot) = products.value {
            record(
                .success,
                title: "Catalog available",
                detail: "The current snapshot contains \(snapshot.count) products."
            )
        }
    }

    func loadNextPage() async {
        record(
            .remote,
            title: "Next page requested",
            detail: "Continuum is following the cursor while preserving the established snapshot."
        )
        do {
            try await products.loadNext()
            record(
                .success,
                title: "Page merged",
                detail: "The ordered snapshot now contains \((try? products.value.get().count) ?? 0) products."
            )
        } catch {
            isFailureQueued = await remote.shouldFailNextCatalogRequest
            record(
                .failure,
                title: "Page request failed",
                detail: "The snapshot and cursor stayed available for retry."
            )
        }
    }

    func addProduct() async {
        let product = Product(
            id: Int.random(in: 100...999),
            name: "A new server item",
            detail: "Added optimistically, then confirmed by the server",
            price: 18
        )
        record(
            .mutation,
            title: "Store mutation started",
            detail: "The bucket publishes and persists the optimistic edit before the request."
        )
        do {
            try await products.mutate(.store(product))
            record(
                .success,
                title: "Server item stored",
                detail: "The server confirmed the optimistic edit."
            )
        } catch {
            record(
                .failure,
                title: "Store mutation failed",
                detail: "The bucket rolled back the optimistic edit."
            )
        }
    }

    func remove(_ product: Product) async {
        record(
            .mutation,
            title: "Remove mutation started",
            detail: "The bucket removes \(product.name) while the request is in flight."
        )
        do {
            try await products.mutate(.remove(product.id))
            record(
                .success,
                title: "Product removed",
                detail: "The normalized snapshot now contains \((try? products.value.get().count) ?? 0) products."
            )
        } catch {
            record(
                .failure,
                title: "Remove mutation failed",
                detail: "The established snapshot was preserved."
            )
        }
    }

    func loadRecommendations(for shelf: Shelf) async {
        record(
            .remote,
            title: "\(shelf.title) partition requested",
            detail: "This shelf owns loading state and values independently."
        )
        let partition = recommendations[shelf]
        await partition.load()
        guard !Task.isCancelled else { return }
        if let error = partition.error {
            record(
                .failure,
                title: "\(shelf.title) partition failed",
                detail: error.localizedDescription
            )
        } else if partition.isLoaded {
            record(
                .success,
                title: "\(shelf.title) partition established",
                detail: "Switch shelves to see that the other partition remains untouched."
            )
        }
    }

    func failNextCatalogRequest() async {
        await remote.failNextCatalogRequest()
        isFailureQueued = true
        record(
            .failure,
            title: "Failure queued",
            detail: "Refresh to see a snapshot error or fetch the next page to see a retryable page failure."
        )
    }

    func resetCatalog() async {
        do {
            try await products.reset()
            record(
                .cache,
                title: "Catalog reset",
                detail: "Memory and writable local snapshots were cleared."
            )
        } catch {
            record(
                .failure,
                title: "Reset failed",
                detail: "The previous catalog snapshot was restored."
            )
        }
    }

    private func record(
        _ kind: DemoActivity.Kind,
        title: String,
        detail: String
    ) {
        activity.insert(
            DemoActivity(kind: kind, title: title, detail: detail),
            at: 0
        )
        activity = Array(activity.prefix(8))
    }
}

private actor DemoCache {
    private var snapshot: Availability<Products>

    init(snapshot: Availability<Products>) {
        self.snapshot = snapshot
    }

    func load() -> Availability<Products> { snapshot }

    func persist(_ write: PaginatedLocalWrite<Products>) throws -> Availability<Products> {
        switch write {
        case .initialPage(let products), .replace(.available(let products)):
            snapshot = .available(products)
        case .nextPage(let page):
            var products = try snapshot.get()
            for product in page { products.updateOrAppend(product) }
            snapshot = .available(products)
        case .reset, .replace(.unavailable):
            snapshot = .unavailable
        }
        return snapshot
    }
}

private actor DemoRemote {
    private(set) var shouldFailNextCatalogRequest = false
    private var products = [
        Product(id: 1, name: "Canvas notebook", detail: "Remote replacement for cached content", price: 14),
        Product(id: 3, name: "Desk organizer", detail: "First remote page", price: 22),
        Product(id: 4, name: "Mechanical pencil", detail: "First remote page", price: 7),
        Product(id: 5, name: "Paper clips", detail: "Second remote page", price: 3),
        Product(id: 6, name: "Weekly planner", detail: "Second remote page", price: 16),
    ]

    func products(after page: Int?) async throws -> (values: [Product], next: Int?) {
        try await pause()
        if shouldFailNextCatalogRequest {
            shouldFailNextCatalogRequest = false
            throw DemoFailure.offline
        }

        switch page {
        case nil:
            return (Array(products.prefix(3)), 1)
        default:
            return (Array(products.dropFirst(3)), nil)
        }
    }

    func store(_ product: Product) async throws -> Product {
        try await pause()
        products.removeAll { $0.id == product.id }
        products.insert(product, at: 0)
        return product
    }

    func remove(id: Int) async throws {
        try await pause()
        products.removeAll { $0.id == id }
    }

    func recommendations(for shelf: Shelf) async throws -> Products {
        try await pause()
        switch shelf {
        case .home:
            return [Product(id: 20, name: "Reading lamp", detail: "Home recommendation", price: 31)]
        case .office:
            return [Product(id: 30, name: "Monitor stand", detail: "Office recommendation", price: 42)]
        }
    }

    func failNextCatalogRequest() { shouldFailNextCatalogRequest = true }

    private func pause() async throws {
        try await Task.sleep(for: .milliseconds(450))
    }
}

nonisolated enum DemoFailure: LocalizedError, Sendable {
    case offline

    var errorDescription: String? {
        "The simulated remote service is offline. The established snapshot remains available."
    }
}
