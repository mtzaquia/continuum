# Changelog

## 3.0.0-beta.11

Continuum 3.0 lets screens share a snapshot, keep displaying it during a failed refresh and call typed edits directly on the bucket.

### Added

- Choose [when each composition input loads](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/composition.md#choose-when-to-forward-loads). With `Input(profile, loadForwarding: .ifUnavailable)`, a refresh loads a missing profile and keeps any available snapshot, even a stale one.
- Use [`.optional(ignoringErrors: true)`](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/composition.md#observe-composition-errors) to omit one input's errors while keeping its available value. The source retains its errors and the composition observes recovery. Plain `.optional()` still forwards errors.
- Pass [`invalidationKey: { session.generation }`](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/invalidation.md#choose-an-invalidation-key) to `Bucket` to discard data when the session changes. Observable dependencies trigger checks while idle. Reads also check the key synchronously, including through mapped buckets and built-in composition inputs.
- Declare [named edits](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/remote-mutations.md) with their own inputs and outputs. Bind `let create = posts.create` synchronously from any task. A call such as `let post = try await create(draft)` returns the server’s response even when the new post falls outside the loaded pages.
- [Map a bucket or partition](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/mapping.md) to an app’s domain model with `Mapped(repository.profile, transform: Profile.init)`. Reads and iterators share the cached conversion. Use `mapInput` and `mapOutput` to adapt individual mutation calls.
- Give each caller [only the capabilities it uses](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/loading.md#combine-capabilities). A screen can observe `any Source<Profile>`, an action can take `any Mutating<PostEdits>` and a session owner can reset through `any Resetting`.
- [Page through a local database](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/pagination.md#read-pages-from-a-database) with `local: .initial { … } next: { … }`. The bucket keeps loaded rows and the cursor in memory. An explicit local load restarts the query.
- Call [`markStale()`](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/loading.md#mark-a-bucket-stale) on a remote-backed bucket to request validation on the next automatic load. The current snapshot, error and cursor stay available.

### Changed

- A changed key or explicit [reset](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/invalidation.md#what-happens-during-reset) clears the snapshot, error, freshness and cursor immediately. A failed reset leaves memory empty. New loads and edits wait for cleanup, then follow their normal policies. A later load can read rows still in storage.
- Choose a [snapshot type](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/loading.md#choose-the-snapshot) directly. Arrays preserve duplicates. `IdentifiedArrayOf<Post>` supports ordered lookup by ID. Use `Partitioned` to create independent buckets by key.
- Snapshot loads return without throwing. Read `value` and `error` separately or together in each asynchronous `Update`. Catch page, mutation and reset failures at their call sites. [Loading policies](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/loading.md#select-a-load-policy)
- A [custom store](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/persistence.md) returns the snapshot it committed. Paginated stores merge incoming pages. The store receives `.reset` and can retain or delete its rows.
- A successful `.remote` mutation waits for a new snapshot or first page. If the refresh fails, the caller still receives the endpoint output and the bucket exposes the load error. An optimistic `.update` with `remote:` applies the confirmation directly. [Mutation results](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/remote-mutations.md#handle-mutation-results)
- [Source callbacks, mutation endpoints and relationship lookups](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/loading.md#run-source-callbacks-off-the-main-actor) use `@Sendable @concurrent` to run off the main actor. Each bucket retains its mutation and storage ordering. Synchronous edits and composition transforms stay on the main actor.
- [Relationship inputs](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/composition.md#resolve-related-entries) resolve distinct IDs with a closure. Each input keeps its own results, reuses them across page appends and refreshes them after a full remote load.
- Cancelling a load ends that caller’s wait. [Shared work](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/operation-ordering.md#understand-cancellation) can still publish for other observers. [Diagnostics](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/diagnostics.md) connect composition loads to their inputs, relationship lookups and transforms.

### Fixed

- When a confirmation write fails, the confirmed edit stays visible. The next automatic load validates remotely without repeating the endpoint. Failed confirmation and rollback writes produce a log entry in every build.
- A snapshot source throwing `CancellationError` leaves the current value and error intact. A cancelled cache read never triggers a remote fallback.
- Reset cancels outstanding loads and releases queued edits with `CancellationError` without waiting for a running endpoint. That endpoint can still return its output, but its response cannot confirm an old edit or start a refresh.
- A reserved write finishes without republishing after reset. If an optimistic edit reached storage, the bucket attempts to undo it before asking the store to reset.
- Observers can read during reset without seeing the previous snapshot. If the key changes during publication, the obsolete result cannot replace the cleared state.
- Relationship inputs discard pending and cached lookups when the root key changes, even if an optional input supplies the same IDs again. Equal keys preserve cached mappings without replaying a bucket update.

### Migration notes

- Pin `3.0.0-beta.11` in Swift Package Manager and follow the [2.1.0 migration guide](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/migrating-from-2.md) for a complete example. Replace key-based builders with `Bucket(Profile.self, remote: .snapshot { … })` and `PartitionedBucket` with `Partitioned { key in … }`.
- Replace `.cached` with `.automatic`. For `.cachedThenRemote`, put `staleAfter: .zero` on the remote. Replace `latest` and `loadError` with `value` and `error`.
- Combine local reads and writes in `.read { … } write: { … }`. Replace `InvalidationSignal` with `invalidationKey:` on the bucket. For event-driven invalidation, advance an observable generation or call `try await bucket.reset()`. For pages, use `Page(value:next:)` and `.initial { … } next: { cursor in … }`.
- Replace `Mutate` and `MutationPlan` with stored declarations in a `MutationSet` or `RemoteMutationSet`. Use each call’s output directly. Remove switches on `MutationResult` and any refresh duplicated by `.remote`.
- Preserve `@Sendable @concurrent` when forwarding callbacks. Use `await` to access actor-isolated dependencies, including `try await authors[id].get()` inside a relationship resolver.
- Replace `Input(source, loads: false)` with `Input(source, loadForwarding: .skip)`. Omit `loads: true` to use the default `.always`. Every rule keeps observing the source.
- Replace `load(id:using:)` with a published lookup and a service call when needed. For external `UpdateSource` implementations, use [`Input(id:update:load:)`](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.11/docs/composition.md#forward-a-policy-to-a-custom-source) to forward composition policies.

[Full changelog](https://github.com/mtzaquia/continuum/compare/v2.1.0...v3.0.0-beta.11)

## 2.1.0

Typed mutation plans support optimistic and remote-first edits. Compositions can update error presentation while retaining the same value.

### Added

- Return one `MutationPlan` from a synchronous, nonthrowing `Mutate` handler. Use `.update { … } remote: { … }` for optimistic edits, or `.remote { … } apply: { … }` to apply the response after the endpoint succeeds. [Mutation guide](https://github.com/mtzaquia/continuum/blob/v2.1.0/docs/remote-mutations.md)
- Return `.noChange` from the handler to skip a mutation and let active reads continue. In `apply:`, return `.noChange` to keep local data without publishing or persisting it, or `.update(value)` to apply an edit.
- `mutate(_:)` returns a discardable `MutationResult`. If a local write fails after server confirmation, the confirmed snapshot stays visible and the call returns `.completedWithPersistenceFailure(error)`.

### Changed

- `Bucket.loadError` and `LoadState.loadError` report full snapshot load failures. Entry loads and mutations throw to the caller and preserve any existing load error. Relationship inputs report lookup failures through their composition.
- A failed reset restores the previous load error and throws. Invalidation failures are reported through diagnostics.

### Fixed

- `Composition` re-sends a retained success when its reported error changes or clears. Subscribers can read the current error while handling the element. [Composition errors](https://github.com/mtzaquia/continuum/blob/v2.1.0/docs/composition.md#observe-composition-errors)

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
