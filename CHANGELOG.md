# Changelog

## Unreleased

- Configure custom storage with `local: .read { … } write: { … }`. Use `remote: .snapshot { … }` for full snapshots and `remote: .initial { … } next: { … }` for pagination. [Source configuration](docs/loading.md#configure-sources)
- Move `staleAfter:` from `Bucket` to `RemoteSource` for snapshot and paginated loads. Buckets sharing a source keep independent freshness clocks. [Snapshot freshness](docs/loading.md#refresh-stale-snapshots)
- Custom writes must be atomic. A thrown error must leave storage unchanged. Loading another page no longer reads storage first or issues a compensating write after failure. Continuum still rolls back successful optimistic writes when needed. [Local writes](docs/persistence.md#return-the-stored-snapshot)
- Relationship inputs share a lookup per distinct ID. Overlapping loads no longer retry a newer attempt's failure, and completing a lookup no longer reads the root expression again. [Resolving relationships](docs/composition.md#resolve-related-entries)
- A composition observes its declared inputs together. Changes to values or errors rerun `transform` when all required inputs are available. Move observable reads that should trigger updates from `transform` or `mapFailures` into `Input { … }`. [Composition](docs/composition.md#declare-inputs)
- A local read can now publish during a remote snapshot fetch. Concurrent `.remote` calls share the fetch. A refresh requested during a commit waits and starts a new fetch afterward. Superseded loads throw `CancellationError` to all their callers. [Overlapping operations](docs/operation-ordering.md)
- `load()` joins an active snapshot load, reuses a fresh publication, and refreshes a stale publication directly from remote. Unloaded buckets still read local storage first. To pick up external writes, use `load(using: .local)`, now available on local-only buckets too. This also applies when rollback restores different published and stored values. [Load policies and rollback example](docs/loading.md#select-a-load-policy)
- Use `Bucket(Profile.self)` for a single value and `Bucket(IdentifiedArrayOf<Post>.self)` for identified posts. The key-space protocols are gone. Use `name:` for diagnostics and keep storage names and schema versions in the store. [Loading](docs/loading.md)
- Sources, mutations, observations and compositions share one snapshot type. For indexed collections, return `IdentifiedArray` from both sources, including in `Page(value:next:)`. Move `id:` to collection construction. Use the same ID property across sources and edits. Continuum preserves the supplied index. [Indexed access](docs/loading.md#read-indexed-items)
- Read `value` instead of `availability`. Replace `bucket.items` with `try bucket.value.get()` and `bucket.value(for: id)` with `bucket[id]`. Read `ids`, `elements`, `count` and `isEmpty` on the collection. Use `zip(items.ids, items)` for ID–item pairs.
- `LoadState` and `bucket.state` are gone. Read `bucket.isLoading` and `bucket.isLoaded` directly.
- Annotate local sources with the snapshot type, such as `LocalSource<IdentifiedArrayOf<Post>>`. Use `Bucket<Snapshot, Operation, Remote>` for typed operations. Omitting `mutate:` infers `Never` for `Operation`.
- Replace `ValueBucket` with `Bucket`. For `IndexedBucket<ID, Item, Operation, Remote>` use `Bucket<IdentifiedArray<ID, Item>, Operation, Remote>`. For `IdentifiedBucket` and `MutableIdentifiedBucket` use `IdentifiedArrayOf<Item>` as the snapshot with `Never` or your operation type. [Type annotations](docs/remote-mutations.md#annotate-a-typed-bucket)
- `LocalSource.inMemory(initialValue:invalidationSignal:)` accepts an optional event factory. Existing calls can omit either argument. If you stored a reference to `inMemory(initialValue:)`, use a closure such as `{ LocalSource<Int>.inMemory(initialValue: $0) }`.
- Use `RemoteSource<Snapshot, Kind>` for snapshot and page loaders. Move `loadEntry:` into `Input(posts).resolving(\.authorID) { id in try await api.author(id) }`. Replace `load(id:)` and `load(id:using:)` with a published lookup or a direct service call. The resolver observes only the root and runs independently of the root's load policy. [Relationships](docs/composition.md#resolve-related-entries)
- Pass a synchronous closure directly to `mutate:` and return one `MutationPlan` per typed operation. Replace `bucket.mutate { … }` with `bucket.mutate(operation)`. The `Mutate` wrapper, live `Mutation` handle and `MutationAction` alias are gone. Whole-collection edits use `IdentifiedArray<ID, Item>`. [Typed mutations](docs/remote-mutations.md#declare-a-typed-handler)
- Replace `PartitionedBucket` and the partition-specific aliases with `Partitioned<Key, BucketType>`. Construct a bucket inside the factory. [Partitioning](docs/partitioning.md)
- Pagination is forward-only. Use `RemoteKind.Paginated`, `Page(value:next:)` and `.initial { … } next: { cursor in … }`. Call `loadNext()` and observe `pagination.hasNextPage` and `pagination.isLoadingNextPage`. Full loads use `isLoading`. [Pagination](docs/pagination.md)
- Move page handling to the local source. Arrays append in memory by default. For nested collections, use `.inMemory(appending: \.posts)`. Ordinary arrays preserve duplicates and identified arrays update overlapping IDs in place. Custom stores receive raw pages through [`PaginatedLocalSource.read`](docs/pagination.md#store-pages-yourself).
- In-memory sources use the published snapshot directly. Custom stores still serialize reads and writes.
- A custom `LocalSource` must return its committed snapshot from `write:`. Migrate `Void` writes by returning the input after a successful write if the store saves it unchanged. [Local writes](docs/persistence.md#return-the-stored-snapshot)
- A fetch can still be superseded. Once a local write is reserved, competing operations wait for the commit and publication. A failed reset during an optimistic edit restores the last committed state. [Operation ordering](docs/operation-ordering.md)

## 3.0.0-beta.2

Continuum 3.0 gives buckets typed source capabilities and publishes snapshot availability and load errors together.

### Added

- Use `.local` to load a snapshot from storage on a remote-backed bucket. Indexed entry lookups can also read storage directly when an explicit entry policy is available. [Loading guide](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/loading.md)
- Use replacing pagination to navigate forward and backward through whole snapshots or nested fields. Appending pagination grows collections and preserves sibling fields when it updates a nested collection. [Pagination guide](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/pagination.md)
- Use `try availability.get()` to retrieve an available payload. An available optional payload can return `nil`, and an unavailable value throws `AvailabilityError.unavailable`. [Loading state](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/loading.md#read-loading-state)

### Changed

- Each bucket or partition has one writable local source and supports one remote source. Omitting `local:` creates an independent in-memory store. The remote source's type controls policy selection, freshness, explicit entry policies, and page navigation. [Source configuration](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/loading.md#configure-sources)
- Snapshot and page loads are asynchronous and return no value. Read the resulting state from the bucket. Indexed `load(id:)` returns the entry and throws failures directly to the caller. Automatic entry lookups check published data and local storage before using the entry loader. [Entry lookups](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/loading.md#load-one-indexed-entry)
- A failed snapshot or page load publishes its error with the current availability. An established value stays visible on refresh failure, and a failed initial load or retry publishes `.unavailable` with that attempt's error. [Loading state](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/loading.md#read-loading-state)
- A page request before the first remote page throws `initialPageNotLoaded` and preserves the current update. [Start navigation](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/pagination.md#start-or-restart-navigation)
- Cancelling a caller leaves shared load work running. The cancelled caller throws once that work settles. Automatic local hits and mutations that make no edit let concurrent reads continue. [Operation ordering](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/operation-ordering.md)

### Fixed

- Relationship inputs can publish a complete cached result during a refresh and report superseded unresolved lookups through the composition's error. A local miss on a related bucket without a snapshot preserves previously resolved entries. [Related entries](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/composition.md#resolve-related-entries)
- An edit that clears the snapshot clears its load error. Rolling back an optimistic clear restores the snapshot and its error. A server-confirmed replacement after an optimistic clear restores the earlier error and page cursor. [Mutation guide](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/remote-mutations.md)
- A server-confirmed edit stays published when its local write fails, including when it clears the snapshot. Automatic entry lookups skip stale storage while a confirmation is unpersisted. An indexed edit that gives an entry a new ID keeps its position when that ID is unused. [Mutation guide](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/remote-mutations.md)
- A failed or superseded page write attempts to restore the previous stored snapshot before queued local work resumes. A local cache hit preserves a prior remote load error. [Operation ordering](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/operation-ordering.md)

### Migration notes

- Replace bucket builders with `local:`, `remote:`, and `mutate:`. For partitions, pass factories that receive the partition key. Add the remote kind to explicit bucket type annotations. Move standalone invalidation to `.inMemory(invalidationSignal:)` or call `reset()` for custom storage. [Partitioned buckets](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/partitioning.md) · [Invalidation](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/invalidation.md)
- Use one writable `LocalSource { … } persist: { … }` for custom storage. Use `Availability` for local reads and writes, in-memory seeds, and whole-snapshot mutation edits and confirmations. Replace legacy two-argument `Mutate` handlers with a one-argument handler that returns a `MutationPlan`. [Persistence](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/persistence.md) · [Mutations](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/remote-mutations.md)
- Replace `.cached` with `.automatic`. To replace `.cachedThenRemote`, configure `staleAfter: .zero` for automatic local-first validation or call `load(using: .remote)` for a direct remote fetch. Use `load()` on a local-only bucket. For composition loads, use `.remoteWhenAvailable` in place of `.remote`. [Load policies](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/loading.md#select-a-load-policy) · [Composition policies](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/composition.md#load-the-composition)
- Switch on `Update.value` using `.available(snapshot)` and `.unavailable`. Read `Update.error` for that emission. Replace `Bucket.loadError`, `LoadState.loadError`, and `PaginationState.error` with `Bucket.error`. External `UpdateSource` conformers publish the value and error together and can implement `loadForComposition(using:)` with `CompositionLoadPolicy`. [External sources](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/composition.md#observe-an-external-source)
- Use `Availability` when reading bucket values and subscripts. Use `keys`, `values`, `elements`, `count`, and `isEmpty` on indexed buckets. For custom `ContinuumKeySpace` conformers, update `value(for:in:)`, `storing(_:in:)`, and `removing(_:from:)` to use availability, and adopt `IndexedKeySpace` if the collection supports indexed operations. [Loading state](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/loading.md#read-loading-state)
- Configure `loadEntry:` to enable explicit entry policies. An indexed lookup that misses locally without an entry loader now throws `missingLocalData`. Remote loading and pagination are checked by the bucket's type, so `missingRemoteSource`, `missingPaginatedRemoteSource`, and `missingEntrySource` have been removed. [Source configuration](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/loading.md#configure-sources)
- Replace `RemoteSource(accumulating:indexedBy:…)` with `RemoteSource(pagination: .appending(…, indexedBy: …), …)`. Use a `page:` closure for cursor requests and `.replacing` for previous-page navigation. [Pagination guide](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.2/docs/pagination.md)

[Full changelog](https://github.com/mtzaquia/continuum/compare/v2.1.0...v3.0.0-beta.2)

## 3.0.0-beta.1

Continuum 3.0 gives each bucket one writable local source, adds backward navigation for replacing pagination, and removes deprecated APIs.

### Added

- Use `.local` to read the backing store explicitly. Full snapshot loads return an optional, so a local miss can return `nil`. Indexed entry loads can also read directly from the store. [Loading guide](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.1/docs/loading.md)
- Use replacing pagination to navigate forward and backward through whole snapshots or nested fields. Appending pagination grows collections and preserves sibling fields when it updates a nested collection. [Pagination guide](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.1/docs/pagination.md)

### Changed

- Each bucket or partition uses one writable local source. With no source declared, it gets an independent in-memory store. Automatic loads use the backing source and fetch remotely on a miss or when freshness requires validation. [Persistence guide](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.1/docs/persistence.md)
- Cancelling a caller leaves shared load work running. The cancelled caller throws once that work settles. Automatic local hits and mutations that make no edit let concurrent reads continue. [Operation ordering](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.1/docs/operation-ordering.md)

### Fixed

- Relationship inputs publish a complete cached result during a refresh and surface superseded unresolved lookups through the composition’s error.
- Server-confirmed edits stay published after a local write fails, including edits that clear the snapshot. Indexed edits that change an entry’s ID preserve its position when the replacement ID is new.
- A local hit preserves a prior remote load error. A successful local load can clear a `missingRemoteSource` error so a composition can recover after a strict remote load.

### Migration notes

- Replace `.cached` with `.automatic`. Replace `.cachedThenRemote` with `.automatic` and `staleAfter: .zero` to refresh on every call while showing local data, or use `.remote` to fetch directly. Handle the optional result from `bucket.load()`. If you adopted `.localThenRemote` from an earlier development build, use `.remote` to keep its final behavior.
- Replace a read-only `LocalSource` or multiple local sources with one writable `LocalSource { … } persist: { … }`. Use `.inMemory(initialValue:)` for a seed. Move standalone invalidation into `.inMemory(invalidationSignal:)`, or call `reset()` explicitly for a custom store.
- Use `loadError` on buckets and load state. Compositions and external `UpdateSource` conformers still expose `error`. Convert two-argument `Mutate` handlers to one-argument handlers that return a `MutationPlan`.
- Replace `RemoteSource(accumulating:indexedBy:…)` with `RemoteSource(pagination: .appending(…, indexedBy: …), …)`. The first page establishes sibling fields, and later pages update the selected collection.
- `keys`, `values`, `elements`, `count`, and `isEmpty` are available on indexed buckets. For a singleton holding a collection, inspect `value?.isEmpty` or `value?.count` and use `isLoaded` to check snapshot availability.

[Full changelog](https://github.com/mtzaquia/continuum/compare/v2.1.0...v3.0.0-beta.1)

## 2.1.0

Typed mutation plans support optimistic and remote-first edits. Compositions can update error presentation while retaining the same value.

### Added

- Return one `MutationPlan` from a synchronous, nonthrowing `Mutate` handler. Use `.update { … } remote: { … }` for optimistic edits, or `.remote { … } apply: { … }` to apply the response after the endpoint succeeds. [Mutation guide](docs/remote-mutations.md)
- Return `.noChange` from the handler to skip a mutation and let active reads continue. In `apply:`, return `.noChange` to keep local data without publishing or persisting it, or `.update(value)` to apply an edit.
- `mutate(_:)` returns a discardable `MutationResult`. If a local write fails after server confirmation, the confirmed snapshot stays visible and the call returns `.completedWithPersistenceFailure(error)`.

### Changed

- `Bucket.loadError` and `LoadState.loadError` report full snapshot load failures. Entry loads and mutations throw to the caller and preserve any existing load error. Relationship inputs report lookup failures through their composition.
- A failed reset restores the previous load error and throws. Invalidation failures are reported through diagnostics.

### Fixed

- `Composition` re-sends a retained success when its reported error changes or clears. Subscribers can read the current error while handling the element. [Composition errors](docs/composition.md#observe-composition-errors)

### Migration notes

- Replace reads of `Bucket.error` and `LoadState.error` with `loadError`. Both older properties are deprecated aliases.
- Catch entry-load failures at the `load(id:using:)` call. Present failed relationship lookups through the composition's `error`.
- The two-argument `Mutate` initializer that supplies a live `Mutation` handle is deprecated. Remove the handle parameter and return one `.update`, `.update(id:)`, or `.remote` plan per operation. Move asynchronous or throwing work from the handler into the plan's closures. Call the typed operation with `bucket.mutate(operation)`.

[Full changelog](https://github.com/mtzaquia/continuum/compare/v2.0.0...v2.1.0)

## 2.0.0

- `Bucket<Space, Operation>` owns one snapshot. `PartitionedBucket` selects the same bucket type by key. `ValueBucket` replaces `DataBucket`, and indexed collections have `IdentifiedBucket` aliases for `Identifiable` models.
- Configure `RemoteSource` with a trailing snapshot or first-page closure followed by `loadEntry:` and `nextPage:` closures as needed. For nested collection pagination, specify `accumulating:` and `indexedBy:` on `RemoteSource`.
- `Mutate` and `mutate(_:)` replace `Store` and `Remove`. Edits can publish and persist optimistically, then apply an endpoint's acknowledgment or authoritative value.
- Failed collection refreshes retain usable snapshots. Collection retries keep the previous error visible until they settle. Reset clears the snapshot and error and invalidates older work.
- Debug logs show the configured `staleAfter` interval and explain when a cached load reuses memory or requires remote validation.
- `Composition` combines observable inputs, forwards load policies once per source, and exposes aggregate failures through `error` and `mapFailures:`. External `UpdateSource` conformers can implement `load(using:)` to participate in composition loads. The default is a no-op.
- Declare relationships with `Input(root).resolving(_:from:)`. The transform receives one `ResolvedSnapshot`. The input reuses matching entries and fetches distinct missing IDs concurrently. Buckets own entry loading and pagination, and the root bucket applies its own freshness policy.
- Iterate sources directly and call `try await reset()` on buckets. Deprecated iteration helpers, type aliases, and reset overloads were removed.

[v2.0.0 release notes and migration](https://github.com/mtzaquia/continuum/releases/tag/v2.0.0)
