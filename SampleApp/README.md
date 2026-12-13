# Continuum sample app

Open [SampleApp.xcodeproj](SampleApp.xcodeproj) and run the `SampleApp` scheme on an iOS simulator. The project links the parent directory as a local Swift package.

- Load the catalog to see `.automatic` publish cached data before validating remotely with `staleAfter: .zero`. Inject a refresh failure to see `products.value` retain the snapshot while `products.error` reports the failure.
- Queue a failure before fetching the next page. The activity log shows the page failure and the same cursor remains available for retry. You can also edit the catalog with typed mutations or reset the snapshot and cache.
- Switch shelves to see separate partition snapshots and loading state.

The app enables `Continuum.debug = .trace` for Console output. The UI tests cover catalog pagination, page failure and retry, and a partition load.
