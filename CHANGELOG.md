# Changelog

## Unreleased

### Added

- [Reset custom storage on application events](docs/invalidation.md#observe-application-events) with `.read(invalidationSignal: sessionChanges) { … } write: { … }`. Both snapshot and paginated stores receive `.reset` and decide whether to keep or delete their data.

### Changed

- Call named mutations directly on a bucket, a mapped bucket or `any Mutating<PostMutations>`. Replace `posts.mutations.create(draft)` with `posts.create(draft)`. The `mutations:` initializer argument stays the same.
- `Mutating` now requires a key-path subscript. The `mutations` property and `BoundMutations` are removed. A saved call such as `let create = posts.create` still returns a `BoundMutation` that supports `mapInput` and `mapOutput`. [Migrate from beta.7](docs/migrating-from-beta-7.md)

## 3.0.0-beta.7

Continuum 3.0 lets a shared library own loading, storage and edits while each app reads the same data through its own domain models.

### Added

- [Map a bucket or partition](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/mapping.md) with `Mapped(repository.profile, transform: Profile.init)`. Reads and iterators share a lazy cache. Each partition key gets its own cache. Mapped buckets work as composition inputs, including [relationship lookups](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/composition.md#resolve-related-entries).
- [Adapt a mutation](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/mapping.md#adapt-a-mutation) with `mapInput(_:)` and `mapOutput(_:)`. The original bucket queues and persists the edit. The caller can convert the endpoint response independently of the stored snapshot.
- Follow a composition load through its buckets, relationship lookups and transform with correlated [diagnostics](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/diagnostics.md). Debug traces identify named mutations, skipped edits and local writes. Failed confirmation and rollback writes emit a unified-log error in every build, even with diagnostics off.
- Give each operation its own input and output. With `let post = try await posts.mutations.create(draft)`, you can open the new post by ID even when it falls outside the loaded pages. [Named mutations](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/remote-mutations.md)
- Call [`markStale()`](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/loading.md#mark-a-bucket-stale) when a change elsewhere affects a remote-backed bucket. The call preserves the value, error and page cursor. The next automatic load refreshes the bucket.
- Use `any Source<Profile>` to observe and load a bucket, mapped bucket or composition. Add `LocalLoading` or `RemoteLoading` for explicit loads, `Paginating` for more pages, `Mutating<PostMutations>` for edits and `Resetting` for invalidation. All six capabilities are `Sendable` and can stand alone. [Combine capabilities](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/loading.md#combine-capabilities)
- Create a bucket on first access to each account or filter with [`Partitioned`](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/partitioning.md#annotate-a-partition). Each key has its own snapshot, freshness and cursor.
- Page through a database with `local: .initial { … } next: { … }`. The bucket collects rows in memory. An explicit local load restarts the query and a reset leaves the database intact. [Local pagination](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/pagination.md#read-pages-from-a-database)

### Changed

- Each bucket uses one snapshot type for storage, remote loads and edits. Use an array to preserve duplicates or an identified array for ordered lookup by ID.
- Snapshot loads return without throwing. Read `value` and `error` separately. Each asynchronous update carries both, so a failed refresh can leave cached content on screen. [Load policies](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/loading.md#select-a-load-policy)
- A paginated remote owns the cursor. The local store decides how to merge incoming pages and returns the full committed snapshot. On reset, a custom store can keep or delete its rows. [Persistence](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/persistence.md)
- A successful `.remote` mutation waits for a fresh snapshot or first page. If the refresh fails, the caller still receives the endpoint output and the bucket reports the load error. An optimistic `.update` with `remote:` uses the confirmation directly and skips the reload. [Choose a mutation](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/remote-mutations.md#handle-mutation-results)
- Cancelling a load ends that caller’s wait promptly. Shared work can still publish, even when every caller has cancelled. [Cancellation](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/operation-ordering.md#understand-cancellation)
- Compositions rerun the transform on value or error changes when every required value is available. Each relationship input shares one lookup per distinct ID. [Composition](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/composition.md)

### Fixed

- If saving a server confirmation fails, the confirmed state stays visible and the call returns its output. The bucket logs the write failure, leaves the load error unchanged and marks itself stale. The next automatic load refreshes the data without resubmitting the edit. Paging retries the failed write before merging more rows.
- A snapshot source throwing `CancellationError` leaves the current value and error intact. A cancelled cache read never triggers a remote fallback.
- A failed reset restores the committed snapshot, error, freshness and cursor while it owns the bucket. If reset interrupts a persisted optimistic edit, Continuum restores the earlier stored value before asking the store to reset.

### Migration notes

- Pin `3.0.0-beta.7` in Swift Package Manager. Replace key-based builders with `Bucket(Profile.self, remote: .snapshot { … })` or `Bucket(IdentifiedArrayOf<Post>.self, …)`. Replace `PartitionedBucket` with `Partitioned { key in … }`. [Quick start](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/README.md#five-minute-start)
- Combine local reads and writes in `.read { … } write: { … }`. Handle `.replace` and `.reset` in snapshot stores. Paginated stores also receive `.initialPage` and `.nextPage`. Return the committed availability after each write.
- Replace `.cached` with `.automatic`. For `.cachedThenRemote`, set `staleAfter: .zero` on the remote to validate on every load. Use `.remote` to skip the cache read. Replace `latest` with `value` and `error` after `await bucket.load()`.
- Use `Page(value:next:)` and `.initial { … } next: { cursor in … }`. Read `pagination.hasNextPage` and `pagination.isLoadingNextPage`. Catch `try await bucket.loadNext()` failures at the call site. Retry with the retained cursor. [Pagination](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/pagination.md#observe-and-retry)
- Replace `Mutate` and direct edit closures with stored `Mutation<Input, Output>` declarations in a `MutationSet`. Use `RemoteMutationSet` for endpoints. Pass the set as `mutations:` and use the returned output directly in place of switching on `MutationResult`. Remove `apply:` and any refresh duplicated by `.remote`. [Optimistic outputs](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/remote-mutations.md#choose-an-optimistic-output)
- Read a published entry with `posts[id]`. Move entry fetching into a service or `Input(posts).resolving(\.authorID) { id in … }`. [Relationships](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/composition.md#resolve-related-entries)
- Adapt external `UpdateSource` implementations with `Input(id:update:load:)` to receive the requested policy. A custom `Source` passed directly to `Input` receives plain `load()` for every policy. [Policy forwarding](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.7/docs/composition.md#forward-a-policy-to-a-custom-source)

[Full changelog](https://github.com/mtzaquia/continuum/compare/v2.1.0...v3.0.0-beta.7)

## 3.0.0-beta.6

Continuum 3.0 lets a screen keep showing cached data during a refresh, submit a named edit and use the server’s response directly.

### Added

- Follow a composition load through its buckets, relationship lookups and transform with correlated [diagnostics](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/diagnostics.md). Debug traces identify named mutations, skipped edits and local writes. Failed confirmation and rollback writes emit a unified-log error in every build, even with diagnostics off.
- Give each operation its own input and output. With `let post = try await posts.mutations.create(draft)`, you can open the new post by ID even when it falls outside the loaded pages. [Named mutations](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/remote-mutations.md)
- Call [`markStale()`](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/loading.md#mark-a-bucket-stale) when a change elsewhere affects a remote-backed bucket. The call preserves the value, error and page cursor. The next automatic load refreshes the bucket.
- Use `any Source<Profile>` to observe and load a bucket or composition. Add `LocalLoading` or `RemoteLoading` for explicit loads, `Paginating` for more pages, `Mutating<PostMutations>` for edits and `Resetting` for invalidation. All six capabilities are `Sendable` and can stand alone. [Combine capabilities](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/loading.md#combine-capabilities)
- Create a bucket on first access to each account or filter with [`Partitioned`](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/partitioning.md#annotate-a-partition). Each key has its own snapshot, freshness and cursor.
- Page through a database with `local: .initial { … } next: { … }`. The bucket collects rows in memory. An explicit local load restarts the query and a reset leaves the database intact. [Local pagination](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/pagination.md#read-pages-from-a-database)

### Changed

- One snapshot type flows through storage, remote loads, edits and composition. Use an array to preserve duplicates or an identified array for ordered lookup by ID.
- Snapshot loads return without throwing. Read `value` and `error` separately. Each asynchronous update carries both, so a failed refresh can leave cached content on screen. [Load policies](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/loading.md#select-a-load-policy)
- A paginated remote owns the cursor. The local store decides how to merge incoming pages and returns the full committed snapshot. On reset, a custom store can keep or delete its rows. [Persistence](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/persistence.md)
- A successful `.remote` mutation waits for a fresh snapshot or first page. If the refresh fails, the caller still receives the endpoint output and the bucket reports the load error. An optimistic `.update` with `remote:` uses the confirmation directly and skips the reload. [Choose a mutation](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/remote-mutations.md#handle-mutation-results)
- Cancelling a load ends that caller’s wait promptly. Shared work can still publish, even when every caller has cancelled. [Cancellation](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/operation-ordering.md#understand-cancellation)
- Compositions rerun the transform on value or error changes when every required value is available. Each relationship input shares one lookup per distinct ID. [Composition](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/composition.md)

### Fixed

- If saving a server confirmation fails, the confirmed state stays visible and the call returns its output. The bucket logs the write failure, leaves the load error unchanged and marks itself stale. The next automatic load refreshes the data without resubmitting the edit. Paging retries the failed write before merging more rows.
- A snapshot source throwing `CancellationError` leaves the current value and error intact. A cancelled cache read never triggers a remote fallback.
- A failed reset restores the committed snapshot, error, freshness and cursor while it owns the bucket. If reset interrupts a persisted optimistic edit, Continuum restores the earlier stored value before asking the store to reset.

### Migration notes

- Pin `3.0.0-beta.6` in Swift Package Manager. Replace key-based builders with `Bucket(Profile.self, remote: .snapshot { … })` or `Bucket(IdentifiedArrayOf<Post>.self, …)`. Replace `PartitionedBucket` with `Partitioned { key in … }`. [Quick start](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/README.md#five-minute-start)
- Combine local reads and writes in `.read { … } write: { … }`. Handle `.replace` and `.reset` in snapshot stores. Paginated stores also receive `.initialPage` and `.nextPage`. Return the committed availability after each write.
- Replace `.cached` with `.automatic`. For `.cachedThenRemote`, set `staleAfter: .zero` on the remote to validate on every load. Use `.remote` to skip the cache read. Replace `latest` with `value` and `error` after `await bucket.load()`.
- Use `Page(value:next:)` and `.initial { … } next: { cursor in … }`. Read `pagination.hasNextPage` and `pagination.isLoadingNextPage`. Catch `try await bucket.loadNext()` failures at the call site. Retry with the retained cursor. [Pagination](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/pagination.md#observe-and-retry)
- Replace `Mutate` and direct edit closures with stored `Mutation<Input, Output>` declarations in a `MutationSet`. Use `RemoteMutationSet` for endpoints. Pass the set as `mutations:` and use the returned output directly in place of switching on `MutationResult`. Remove `apply:` and any refresh duplicated by `.remote`. [Optimistic outputs](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/remote-mutations.md#choose-an-optimistic-output)
- Read a published entry with `posts[id]`. Move entry fetching into a service or `Input(posts).resolving(\.authorID) { id in … }`. [Relationships](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/composition.md#resolve-related-entries)
- Adapt external `UpdateSource` implementations with `Input(id:update:load:)` to receive the requested policy. A custom `Source` passed directly to `Input` receives plain `load()` for every policy. [Policy forwarding](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.6/docs/composition.md#forward-a-policy-to-a-custom-source)

[Full changelog](https://github.com/mtzaquia/continuum/compare/v2.1.0...v3.0.0-beta.6)

## 3.0.0-beta.5

Continuum 3.0 lets a screen observe a shared snapshot, a refresh action load it and a session owner reset it, each through a separate interface.

### Added

- Use `any Source<Profile>` to display and load a bucket or composition. For a feed, `any Source<Posts> & Paginating` gives the screen access to the posts, page progress and `loadNext()`. [Choosing a source](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/loading.md#accept-a-bucket-or-composition)
- Request explicit loads through `LocalLoading` or `RemoteLoading`, submit edits through `Mutating<PostEdit>` and give a session owner `any Resetting` to discard the loaded state. [Combine capabilities](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/loading.md#combine-capabilities)
- Pass any of the six capabilities to child tasks, alone or in combination. All six require `Sendable`. Concurrent refreshes can overlap while waiting for I/O. Access to bucket state stays on the main actor. [Concurrent refreshes](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/loading.md#refresh-sources-concurrently)
- Expose one feed per account as `Partitioned<Account.ID, any Source<Posts> & RemoteLoading>`. The factory creates a bucket on first access and reuses it for the same key. [Partitioned storage](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/partitioning.md#annotate-a-partition)
- Read a database one page at a time with `local: .initial { … } next: { … }`. The bucket accumulates rows in memory. An explicit local load restarts at page one. Reset leaves the database intact. [Local pagination](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/pagination.md#read-pages-from-a-database)
- Use `load(using: .local)` to read external changes from storage. A remote-backed bucket can show a cache hit while its refresh runs. [Load policies](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/loading.md#select-a-load-policy)

### Changed

- One snapshot type flows through storage, remote loads, edits and composition inputs. Use arrays to preserve duplicates or identified arrays for ordered lookup by ID.
- Snapshot loads return without throwing. Read `value` and `error` independently, including when a failed refresh leaves cached data on screen. Each asynchronous update pairs both fields.
- A paginated remote supplies the cursor. Local storage decides how to merge each page and returns the complete committed snapshot. On reset, the store can retain or delete its rows. [Persistence](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/persistence.md)
- Cancelling a caller ends its wait promptly. Shared work can still publish, including a page whose callers all cancelled. [Cancellation](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/operation-ordering.md#understand-cancellation)
- Compositions observe declared inputs together. A value or error change can rerun the transform whenever all required values are available. Relationship resolvers share one lookup per distinct ID in each input. [Composition](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/composition.md)

### Fixed

- A snapshot source throwing `CancellationError` leaves the current value and error intact. A cancelled cache read never triggers a remote fallback.
- If a confirmed edit fails to save locally, the confirmed value stays visible. Pagination retries that write before merging the next page. Handle `.completedWithPersistenceFailure` without submitting the edit again.
- A failed reset restores the committed snapshot, error, freshness and cursor while it owns the bucket. A reset that interrupts a persisted optimistic edit restores the earlier stored value before asking the store to reset.

### Migration notes

- Pin `3.0.0-beta.5` in Swift Package Manager. Replace key-based builders with `Bucket(Profile.self, remote: .snapshot { … })` or `Bucket(IdentifiedArrayOf<Post>.self, …)`. Replace `PartitionedBucket` with `Partitioned { key in … }`. [Quick start](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/README.md#five-minute-start)
- Combine local storage into `.read { … } write: { … }`. Handle `.replace` and `.reset` in snapshot stores. Paginated stores also receive `.initialPage` and `.nextPage`. Return the committed availability after each write.
- Replace `.cached` with `.automatic`. If you used `.cachedThenRemote` to validate on every load, set `staleAfter: .zero` on the remote. Use `.remote` to skip the cache read. After `await bucket.load()`, read `bucket.value` and `bucket.error` separately. These properties also replace `latest`.
- Use `Page(value:next:)` and `.initial { … } next: { cursor in … }`. Read `pagination.hasNextPage` and `pagination.isLoadingNextPage`. After `try await bucket.loadNext()`, read the updated snapshot from `bucket.value`. Catch page failures at the call site and retry with the retained cursor.
- Move entry fetching into a service or `Input(posts).resolving(\.authorID) { id in … }`. Use `posts[id]` for a published lookup. [Relationships](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/composition.md#resolve-related-entries)
- Replace `Mutate` and direct mutation closures with a typed `mutate:` handler returning one `MutationPlan`. Submit operations with `try await bucket.mutate(operation)`. [Typed edits](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/remote-mutations.md)
- Adapt external `UpdateSource` implementations with `Input(id:update:load:)` to receive the requested policy. A custom `Source` must be sendable and receives plain `load()` for every policy when passed directly to `Input`. [Policy forwarding](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.5/docs/composition.md#forward-a-policy-to-a-custom-source)

[Full changelog](https://github.com/mtzaquia/continuum/compare/v2.1.0...v3.0.0-beta.5)

## 3.0.0-beta.4

Continuum 3.0 lets each caller choose which operations it needs, from a refresh action to a feed that displays, edits and pages through posts.

### Added

- Accept `any Source<Profile>` to observe and load a bucket or composition. A feed can take `any Source<Posts> & Paginating` to display posts and load the next page. [Choosing a source](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/docs/loading.md#accept-a-bucket-or-composition)
- Request explicit loads through `LocalLoading` for local-only buckets or `RemoteLoading` for remote-backed buckets. Submit typed edits through `Mutating<PostEdit>`. Use these capabilities independently or combine them with `&`. [Combine capabilities](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/docs/loading.md#combine-capabilities)
- Expose one feed per account as `Partitioned<Account.ID, any Source<Posts> & RemoteLoading>`. The factory creates a bucket on first access and reuses it for the same key. [Partitioned storage](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/docs/partitioning.md#annotate-a-partition)
- Read a database one page at a time with `local: .initial { … } next: { … }`. The bucket accumulates rows in memory. An explicit local load restarts at page one. Reset leaves the database intact. [Local pagination](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/docs/pagination.md#read-pages-from-a-database)
- Use `load(using: .local)` to read external changes from storage. A remote-backed bucket can show a cache hit while its refresh runs. [Load policies](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/docs/loading.md#select-a-load-policy)

### Changed

- One snapshot type flows through storage, remote loads, edits and composition inputs. Use arrays to preserve duplicates or identified arrays for ordered lookup by ID.
- Snapshot loads return without throwing. Read `value` and `error` independently, including when a failed refresh leaves cached data on screen. Each asynchronous update pairs both fields.
- A paginated remote supplies the cursor. Local storage decides how to merge each page and returns the complete committed snapshot. A reset can retain stored rows. [Persistence](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/docs/persistence.md)
- Cancelling a caller ends its wait promptly. Shared work can still publish, including a page whose callers all cancelled. [Cancellation](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/docs/operation-ordering.md#understand-cancellation)
- Compositions observe declared inputs together. A value or error change can rerun the transform whenever all required values are available. Relationship resolvers share one lookup per distinct ID in each input. [Composition](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/docs/composition.md)

### Fixed

- A snapshot source throwing `CancellationError` leaves the current value and error intact. A cancelled cache read never triggers a remote fallback.
- If a confirmed edit fails to save locally, the confirmed value stays visible. Pagination retries that write before merging the next page. Handle `.completedWithPersistenceFailure` without submitting the edit again.
- A failed reset restores the committed snapshot, error, freshness and cursor while it owns the bucket. A reset that interrupts a persisted optimistic edit restores the earlier stored value before asking the store to reset.

### Migration notes

- Pin `3.0.0-beta.4` in Swift Package Manager. Replace key-based builders with `Bucket(Profile.self, remote: .snapshot { … })` or `Bucket(IdentifiedArrayOf<Post>.self, …)`. Replace `PartitionedBucket` with `Partitioned { key in … }`. [Quick start](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/README.md#five-minute-start)
- Combine local storage into `.read { … } write: { … }`. Handle `.replace` and `.reset` in snapshot stores. Paginated stores also receive `.initialPage` and `.nextPage`. Return the committed availability after each write.
- Replace `.cached` with `.automatic`. If you used `.cachedThenRemote` to validate on every load, set `staleAfter: .zero` on the remote. Use `.remote` to skip the cache read. After `await bucket.load()`, read `bucket.value` and `bucket.error` separately. These properties also replace `latest`.
- Use `Page(value:next:)` and `.initial { … } next: { cursor in … }`. Read `pagination.hasNextPage` and `pagination.isLoadingNextPage`. After `try await bucket.loadNext()`, read the updated snapshot from `bucket.value`. Catch page failures at the call site and retry with the retained cursor.
- Move entry fetching into a service or `Input(posts).resolving(\.authorID) { id in … }`. Use `posts[id]` for a published lookup. [Relationships](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/docs/composition.md#resolve-related-entries)
- Replace `Mutate` and direct mutation closures with a typed `mutate:` handler returning one `MutationPlan`. Submit operations with `try await bucket.mutate(operation)`. [Typed edits](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/docs/remote-mutations.md)
- Adapt external `UpdateSource` implementations with `Input(id:update:load:)` to receive the requested policy. A custom `Source` passed directly receives plain `load()` for every policy. [Policy forwarding](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.4/docs/composition.md#forward-a-policy-to-a-custom-source)

[Full changelog](https://github.com/mtzaquia/continuum/compare/v2.1.0...v3.0.0-beta.4)

## 3.0.0-beta.3

Continuum 3.0 uses one snapshot type for storage, loading, observation and edits. The remote source determines which operations a bucket offers.

### Added

- Read a custom store explicitly with `load(using: .local)`, including on a local-only bucket. A local hit can appear while a remote refresh is in flight. [Loading policies](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/loading.md#select-a-load-policy)
- Observe availability and errors together through `latest` or read `value` and `error` separately. `try bucket.value.get()` returns an available payload, including an optional `nil`, and throws `AvailabilityError.unavailable` for absence.
- Paginate a collection inside a larger snapshot with `.inMemory(appending: \.posts)`. Later pages preserve sibling fields. [Pagination](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/pagination.md)

### Changed

- Each bucket owns one writable local source. The default uses the published snapshot as its in-memory store. Custom writes must be atomic and return the committed snapshot. [Persistence](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/persistence.md)
- Automatic loads reuse fresh values and refresh stale ones directly from remote. An unloaded bucket reads storage first. Concurrent snapshot fetches share work. Cancelling one caller leaves the shared fetch running. [Operation ordering](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/operation-ordering.md)
- The first remote page establishes freshness. `loadNext()` follows the cursor even after expiry. The next stale `load()` requests page one. Custom stores receive each page and decide how to merge it.
- A composition observes its declared inputs together. A value or error change can rerun the transform when all required inputs are available. Relationship resolvers share one lookup per distinct ID and keep the last complete result while a replacement is pending. [Composition](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/composition.md)

### Fixed

- A failed refresh retains the published snapshot. A local hit preserves a remote load error. A failed page keeps its cursor for retry.
- A failed local write after server confirmation keeps the confirmed edit visible. Paging retries that write before merging into storage. A store cancelling its own write reports `.completedWithPersistenceFailure` when the caller is still active.
- A failed reset restores the committed snapshot, error, validation time and cursor, even when it supersedes another reset. A replacement after an optimistic clear keeps the original freshness interval.

### Migration notes

- Pin `3.0.0-beta.3` in Swift Package Manager. Replace key-based builders with `Bucket(Profile.self, remote: .snapshot { … })` or `Bucket(IdentifiedArrayOf<Post>.self, …)`. Continuum re-exports `IdentifiedArray` and `IdentifiedArrayOf` from Swift Identified Collections. Use `name:` for diagnostics and keep schema versions in storage. [Quick start](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/README.md#five-minute-start)
- Replace `PartitionedBucket` with `Partitioned { (key: Account.ID) in … }` and construct a bucket inside the closure. For explicit types use `Bucket<Snapshot, Operation, Remote>` with `Never` for read-only access. [Partitioning](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/partitioning.md)
- Combine local sources into `.read { … } write: { … }`. Return `.unavailable` for a miss and `.available(snapshot)` for a hit. Return the input after a successful unchanged snapshot write. For paginated storage, handle the four `LocalWrite` cases. [Custom page storage](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/pagination.md#store-pages-yourself)
- Replace `.cached` with `.automatic`. For validation on every automatic load, use `staleAfter: .zero` on the remote source. Use `.remote` to skip local reads. Snapshot and page loads return `Void`. Read `value`, `error`, `isLoading` and `isLoaded` on the bucket.
- Replace `Page(values:next:)` and `nextPage:` with `Page(value:next:)` and `.initial { … } next: { cursor in … }`. Read `pagination.hasNextPage` and `pagination.isLoadingNextPage`.
- Use `posts[id]` for a published lookup. Move entry fetches into your service or `Input(posts).resolving(\.authorID) { id in … }`. The resolver observes the root and owns its lookup cache. [Relationships](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/composition.md#resolve-related-entries)
- Replace `Mutate` and direct mutation closures with a typed `mutate:` handler returning one `MutationPlan`. Submit operations with `try await bucket.mutate(operation)`. [Typed mutations](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/remote-mutations.md)
- Switch on `update.value` and read `update.error` for the same emission. External `UpdateSource` implementations can implement `loadForComposition(using:)`. Use `.remoteWhenAvailable` to refresh remote-backed composition inputs. [External sources](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/composition.md#observe-an-external-source)

[Full changelog](https://github.com/mtzaquia/continuum/compare/v2.1.0...v3.0.0-beta.3)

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
