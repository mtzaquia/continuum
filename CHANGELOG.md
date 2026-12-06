# Changelog

## Unreleased

- `Bucket.loadError` and `LoadState.loadError` report full snapshot load failures.
- Entry loads throw to the caller and preserve the collection load error. Relationship inputs still report failed lookups through their composition.
- Mutations throw to the caller, roll back failed optimistic edits, and preserve any previous load error. A failed reset restores the previous load error and throws. Invalidation failures are reported through diagnostics.
- A typed `Mutate` handler can synchronously return one `MutationPlan`. Use `.remote { … } apply: { … }` to apply a successful remote response to a snapshot or indexed entry. [Mutation guide](docs/remote-mutations.md)
- Return `.noChange` to skip a mutation plan or to keep local data after a successful remote action without publishing or persisting it. Return `.update(value)` from `apply:` to apply a local edit.
- `mutate(_:)` returns a discardable `MutationResult`. A failed local write after server confirmation returns `.completedWithPersistenceFailure(error)` and keeps the confirmed snapshot visible.
- `Composition` re-sends a retained success when its reported error changes or clears, so stream consumers can update error presentation alongside the same value.

### Migration notes

- Replace reads of `Bucket.error` and `LoadState.error` with `loadError`. Both older properties are deprecated aliases.
- Catch entry-load failures at the `load(id:using:)` call. Present failed relationship lookups through the composition's `error`.
- The two-argument `Mutate` initializer that supplies a live `Mutation` handle is deprecated. Remove the handle parameter and return one `.update`, `.update(id:)`, or `.remote` plan per operation. Move asynchronous or throwing work from the handler into the plan's closures. Call the typed operation with `bucket.mutate(operation)`.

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
