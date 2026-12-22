# Continuum sample app

Open [SampleApp.xcodeproj](SampleApp.xcodeproj) and run the `SampleApp` scheme on an iOS simulator. The project links the parent directory as a local Swift package.

## Try the catalog

1. The first load starts when the screen appears. The cache supplies two products and the server replaces them with three. Tap **Run cached → remote** to repeat the load. With `staleAfter: .zero`, a loaded catalog refreshes directly from the server.
2. Tap **Queue failure**, then **Merge next page**. The first page stays visible. The activity log reports the failure and the same cursor remains available. Retry to see the rest of the catalog.
3. Queue another failure and refresh the catalog. This time `products.error` reports the failure alongside the last good value.
4. Use **Store item** or remove a product to exercise an [optimistic edit](../docs/remote-mutations.md#confirm-an-optimistic-edit). Both operations in `CatalogMutations` return `.acknowledged`, so the catalog keeps the edit and its current page cursor without fetching page one again. Tap **Reset** to clear the snapshot, error, cursor and sample cache. The header shows **No snapshot established yet** and the activity log reports **Catalog reset**. The snapshot stays unavailable until you load again. Other stores can [retain their data](../docs/invalidation.md#choose-what-survives-a-reset).
5. Load the Home and Office shelves to compare independent [partitions](../docs/partitioning.md).

The button calls `try await products.reset()`. For a session-driven reset, see the [runnable invalidation key example](../docs/invalidation.md#choose-an-invalidation-key).

[DemoCatalog.swift](SampleApp/DemoCatalog.swift) contains the bucket declarations, simulated service and cache. Only catalog page requests consume the queued failure. The app enables `Continuum.debug = .trace` for [Console output](../docs/diagnostics.md). UI tests cover catalog pagination, page failure and retry, and partition loads.
