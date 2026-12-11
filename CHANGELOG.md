# Changelog

## Unreleased

When upgrading from v2.1, also review the [beta.1 migration notes](#300-beta1).

### Migration notes

- Switch on `Update.value` using `.available(snapshot)` and `.unavailable`. Read the paired error from `Update.error` on `latest` or each sequence element. External `UpdateSource` implementations publish the same pair. Replace `Bucket.loadError` and `LoadState.loadError` with `Bucket.error`.
- Use `Availability` for local reads and writes, in-memory seeds, and whole-snapshot mutation edits and confirmations. Switch on the same cases for bucket values, subscripts, and mutation snapshots. An optional payload of `nil` is `.available(nil)`. [Persistence](docs/persistence.md) · [Mutations](docs/remote-mutations.md)
- Use `Availability.optionalValue` for convenient optional reads. Match the availability cases when an optional payload of `nil` must stay distinct from absence. [Loading guide](docs/loading.md#read-loading-state)
- Update custom `ContinuumKeySpace` conformers to return `Availability` from `value(for:in:)` and accept snapshot availability in `storing(_:in:)` and `removing(_:from:)`. Removal also returns snapshot availability.
- Move bucket builder expressions to `local:`, `remote:`, and `mutate:`. Partitioned buckets take factories that receive the partition key. Add the inferred remote kind to explicit bucket type annotations. [Source configuration](docs/loading.md#configure-sources)
- Use `load()` for automatic snapshot loading. `load(using:)` and `staleAfter:` require a remote source. After awaiting a snapshot or page load, read `latest` or a bucket accessor. A published local miss makes the snapshot unavailable. [Loading guide](docs/loading.md)
- Use `.remoteWhenAvailable` in place of `.remote` when loading a composition. Local-only inputs read local data. External inputs can adopt `loadForComposition(using:)` with `CompositionLoadPolicy`. [Composition guide](docs/composition.md#load-the-composition)
- Use the value returned by `try await bucket.load(id:)` on an indexed bucket. Configure `loadEntry:` to enable explicit entry policies. [Entry lookups](docs/loading.md#load-one-indexed-entry)
- Use the bucket's remote kind to determine which loading operations it supports. Remove handling for `missingRemoteSource` and `missingEntrySource`. An indexed lookup that misses locally and has no entry loader throws `missingLocalData`.
- Use pagination operations on buckets with a paginated remote source. Previous-page operations require replacing pagination. Read both snapshot and page load failures through `Bucket.error`. [Pagination guide](docs/pagination.md)

### Fixed

- Restore the previous stored snapshot when a page write fails or is superseded before publication. Queued local operations wait for the restoration attempt to finish. [Operation ordering](docs/operation-ordering.md)
- Treat a page request before the first remote page as a call-order error. It throws `initialPageNotLoaded` to the caller and preserves the published update.
- Keep resolved relationships when a local load clears an earlier failure on a related bucket that has no snapshot.
- Clear stale load errors when a mutation clears the snapshot. A failed or cancelled optimistic clear restores the prior snapshot and its error.
- Skip stale storage on automatic entry lookups when a confirmed mutation has not been persisted.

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
