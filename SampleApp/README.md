# Continuum sample app

Open [SampleApp.xcodeproj](SampleApp.xcodeproj) and run the `SampleApp` scheme on an iOS simulator. The project links the parent directory as a local Swift package.

## Try the catalog

1. Tap **Run cached → remote**. On the first load the cache supplies two products. The server replaces them with three. With `staleAfter: .zero`, later automatic loads refresh directly from the server.
2. Tap **Queue failure**, then **Merge next page**. The first page stays visible. The activity log reports the failure and the same cursor remains available. Retry to see the rest of the catalog.
3. Queue another failure and refresh the catalog. This time `products.error` reports the failure alongside the last good value.
4. Use **Store item** or remove a product to exercise an [optimistic edit](../docs/remote-mutations.md#confirm-an-optimistic-edit). Both operations in `CatalogMutations` return `.acknowledged`, so the catalog keeps the edit and its current page cursor without fetching page one again. **Reset** clears this sample’s loaded value and cache. Other stores can [retain their data](../docs/invalidation.md#choose-what-survives-a-reset).
5. Load the Home and Office shelves to compare independent [partitions](../docs/partitioning.md).

[DemoCatalog.swift](SampleApp/DemoCatalog.swift) contains the bucket declarations, simulated service and cache. Only catalog page requests consume the queued failure. The app enables `Continuum.debug = .trace` for [Console output](../docs/diagnostics.md). UI tests cover catalog pagination, page failure and retry, and partition loads.
