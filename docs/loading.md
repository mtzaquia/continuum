# Load snapshots

Create and use buckets on the main actor. `load()` and `load(using:)` are nonthrowing. Observe `value` and `error` separately so a refresh failure can appear alongside the last successful snapshot.

```swift
await posts.load()
if case .available(let items) = posts.value {
  showPosts(items)
}
if let error = posts.error {
  showRefreshError(error)
}
```

These properties describe shared state. After cancellation, the call can return while the bucket is still loading. Check `Task.isCancelled` before continuing work for that caller. [Cancellation](operation-ordering.md#understand-cancellation)

## Await a value

In this checkout (unreleased), use `loadValue(using:)` when the next step needs the result of a particular load. For example, a caller can use a cached profile for display and require a successful refresh before exporting it.

```swift
@MainActor
func exportProfile(_ source: any Source<Profile> & RemoteLoading) async throws {
  let preview = try await source.loadValue()
  showPreview(preview)
  let refreshed = try await source.loadValue(using: .remote)
  export(refreshed)
}
```

Buckets use the [same policies](#select-a-load-policy) and share work with `load()` and `load(using:)`.

- The default `.automatic` can return fresh data even if `error` still describes an earlier failed refresh. If validation is due, the call waits for it. A cached value shown during validation cannot satisfy that call.
- `.remote` requires a successful refresh. It can join an in-flight fetch. With a custom store, the result is the snapshot the store committed. A read, fetch or write failure throws the original error even when observers can still see an older snapshot.
- `.local` requests only the local result. A miss throws `AvailabilityError.unavailable`. An empty collection and an available optional `nil` are successful results. Local-only buckets support `.automatic` and `.local` through `any Source<Profile> & LocalLoading`.
- Cancelling a caller ends its wait with `CancellationError` and leaves shared work running. Superseded work also throws `CancellationError`. A successful return describes the completed load. Later edits, refreshes or resets can change the bucket.

A custom conformer to `Source` and a loading protocol exposes only shared state. The convenience method calls its policy overload, checks cancellation, throws any current `error`, then reads `value.get()`. A prior error can therefore affect a custom source, and overlapping operations cannot be distinguished. The bucket-specific guarantees require the bucket itself, including through a protocol existential.

## Accept a bucket or composition

Use `any Source<Profile>` for a screen that needs `value`, `error`, `isLoading`, `isLoaded` and `load()`. Identified snapshots also support lookup by ID.

```swift
@MainActor
func observe(_ posts: any Source<IdentifiedArrayOf<Post>>) async throws {
  await posts.load()
  for try await update in posts {
    render(update.value, update.error)
  }
}
```

Swift requires `for try await` through an existential. Concrete buckets and compositions support `for await`. Load failures still arrive in `update.error`.

## Combine capabilities

A refresh action can work with any remote-backed bucket. It doesn't need to know what the bucket stores.

```swift
@MainActor
func refresh(_ target: any RemoteLoading) async {
  await target.load(using: .remote)
}
```

When the caller also needs to display the result, add `Source`. For example, a feed can accept `any Source<Posts> & RemoteLoading & Paginating` to observe posts, refresh them and load more.

| Capability | What the caller can do |
| --- | --- |
| `LocalLoading` | Choose `.automatic` or `.local` on a local-only bucket. |
| `RemoteLoading` | Choose `.automatic`, `.local` or `.remote` on a remote-backed bucket. |
| `Paginating` | Inspect `pagination` and call `try await loadNext()` on a local or remote feed. |
| `Mutating<PostMutations>` | Call `try await posts.mutations.create(draft)` and inspect `output` and `persistenceError`. |
| `Resetting` | Call `try await reset()` to [discard the loaded state](invalidation.md). |

Each bucket conforms to one loading protocol. A remote bucket handles local reads through `RemoteLoading`. Both loading protocols let callers request a load without observing it. Include `Source` to inspect `error`.

A composition exposes `Source` and has its own [policies for loading inputs](composition.md). To select a composition policy directly, keep its concrete type.

## Refresh sources concurrently

All six capabilities are `Sendable`. A child task can use an individual capability or a combination. Reads and loads stay on the main actor, and requests can overlap while waiting for I/O.

```swift
@MainActor
func refreshBoth(
  _ posts: any Source<[Post]> & RemoteLoading,
  _ profile: any RemoteLoading
) async {
  async let refreshPosts: Void = posts.load(using: .remote)
  async let refreshProfile: Void = profile.load(using: .remote)
  _ = await (refreshPosts, refreshProfile)
}
```

If a repository isn't sendable, read its properties before starting the child tasks. For example, `await refreshBoth(repo.posts, repo.profile)` passes the two capabilities into the function. Writing `async let … = repo.posts.load(…)` inside the caller would capture the repository too.

## Choose the snapshot

```swift
let nickname = Bucket(String?.self)
let feed = Bucket([Post].self)
let posts = Bucket(IdentifiedArrayOf<Post>.self)
```

`Bucket<Snapshot, Operations, Loading>` uses one snapshot type for local storage, remote loads, edits, composition inputs and updates. Ordinary arrays preserve duplicates. Choose `IdentifiedArrayOf<Post>` for unique posts by `Post.id` or `IdentifiedArray<ID, Post>` for a custom ID. Continuum exports both types from [Swift Identified Collections](https://github.com/pointfreeco/swift-identified-collections).

Swift can infer the snapshot from a source, as in `Bucket(remote: .snapshot { try await client.profile() })`. To spell out the concrete type, use `Bucket<Snapshot, Operations, Loading>`. Omitting `mutations:` infers `Never` for `Operations` and removes the mutation capability. [Named mutations](remote-mutations.md#annotate-a-typed-bucket)

## Configure sources

Start with the call site. `local:` can configure how a bucket stores data or supply a paginated query. The factory tells you which role it plays.

| Factory | Type inferred by Swift | Responsibility |
| --- | --- | --- |
| `local: .read { … } write: { … }` or `.inMemory()` with no paginated remote | `LocalSource` | Read and store a whole snapshot. |
| `local: .initial { … } next: { … }` | `LocalPageSource` | Query local pages. Keep the loaded rows in memory. |
| `local: .read { … } write: { … }` or `.inMemory()` with a paginated remote | `PaginatedLocalSource` | Merge incoming remote pages and return a complete snapshot. |
| `remote: .snapshot { … }` or `.initial { … } next: { … }` | `RemoteSource` | Supply a full snapshot or a sequence of pages. |

Omitting `local:` uses the bucket's published value as storage. For remote pagination this shorthand works for arrays and identified arrays. For a nested collection, specify `local: .inMemory(appending: \.posts)`. A local page query cannot be combined with a remote. [Local persistence](persistence.md) · [Partitioned buckets](partitioning.md)

## Annotate a bucket

Swift infers the loading kind from the sources. Use that kind as the final generic argument when you annotate a bucket, including the bucket type inside `Partitioned`.

| Configuration | Loading kind | Snapshot and page capabilities |
| --- | --- | --- |
| Local snapshot | `LoadingKind.Local` | `load()` and `load(using: .local)` |
| `local: .initial { … } next: { … }` | `LoadingKind.LocalPaginated` | Local policies plus `pagination` and `loadNext()` |
| `remote: .snapshot { … }` | `LoadingKind.Remote` | Also supports `load(using: .remote)` and time-based validation |
| `remote: .initial { … } next: { … }` | `LoadingKind.RemotePaginated` | Explicit snapshot policies and freshness, plus `pagination` and `loadNext()` |

[Pagination and local storage](pagination.md)

## Select a load policy

Use `load()` for ordinary display, `load(using: .local)` to reread storage and `load(using: .remote)` for a user-requested server refresh. Only remote-backed buckets accept `.remote`.

`load()` and `load(using: .automatic)` follow these rules after pending edits and resets settle.

| Bucket state | Automatic behavior |
| --- | --- |
| Snapshot fetch in progress | Join the fetch. An active local read can supply the local step when needed. |
| Fresh snapshot | Reuse the value without starting a new read. |
| Stale snapshot | Refresh directly from remote. Keep the published value visible until the refresh succeeds. |
| No snapshot | Read the local source. With a remote, fetch on a miss or when validation is due. A local read error ends the attempt. |

For a [local page query](pagination.md#read-pages-from-a-database), `load()` keeps the loaded rows. An explicit `.local` reload requests page one and supersedes a pending page.

For a remote-backed bucket, `.local` reads only the cache. An available result, including `.available([])` or `.available(nil)`, is a hit. Publishing a miss clears the snapshot and its error. A local read can publish during a remote snapshot fetch, subject to the [ordering rules](operation-ordering.md#read-while-a-refresh-runs).

A forced `.remote` load skips the cache read. It joins an active snapshot fetch or starts a new one, superseding an active page fetch. A custom store writes the result before the bucket publishes it. A refresh requested during a commit waits for that commit and then starts a new fetch.

After a confirmed edit fails to save, automatic loads protect the confirmed state from stale storage. An explicit local snapshot read still runs but cannot overwrite that state. [Persistence after confirmation](persistence.md#know-when-writes-happen)

For a policy variable, use `LocalLoadPolicy` for local-only buckets and `LoadPolicy` for remote-backed ones.

## Refresh stale snapshots

Configure `staleAfter` on the remote source. Each bucket or partition tracks the time since its own last successful full remote load, even when several buckets use the same source.

```swift
let posts = Bucket(
  remote: .snapshot(staleAfter: .seconds(60)) { try await client.posts() }
)
```

For example, with a 60-second interval, a bucket with no published value can display cached rows while it fetches fresh ones. A seeded bucket already has a value and goes directly to validation. A successful remote load starts the clock after the local write completes. Reading the cache or [loading the next page](pagination.md) leaves that clock unchanged.

- `nil` (the default) disables time-based validation. A cache hit alone can satisfy `load()`. `.zero` requires validation on every automatic snapshot load with a remote source. Durations must be nonnegative.
- Only a successful full remote load starts a new interval. Clearing the snapshot clears freshness. Rollback restores the prior interval.
- Expiration takes effect on the next automatic load.

## Read indexed items

Declare the identity when constructing the collection. For a custom or derived ID, pass a key path to a stable, hashable property.

```swift
let seed = IdentifiedArray(uniqueElements: [7, 0], id: \Int.self)
let numbers = Bucket(local: .inMemory(initialValue: .available(seed)))
let items = try numbers.value.get()
let first = items[0]         // 7 at position 0
let zero = items[id: 0]      // Optional(0)
let published = numbers[0]   // .available(0) for ID 0
let ids = Array(items.ids)   // [7, 0]
let values = items.elements  // [7, 0]
```

Use the same ID property in every local read, remote page, committed write and whole-collection edit. For example, `\Post.id` and `\Post.authorID` can both produce `IdentifiedArray<Int, Post>`. Swift checks the ID type, but the source chooses the property. Continuum keeps each replacement collection’s own index. Switching properties changes what `posts[42]` looks up.

Use `IdentifiedArrayOf<Post>(uniqueElements: posts)` only when IDs are unique. If an API can return repeated IDs, build `IdentifiedArrayOf<Post>(posts, uniquingIDsWith: { _, latest in latest })` in the source. In memory, overlapping [pages](pagination.md) update existing entries in place.

`.unavailable` means there is no snapshot. An available collection can have `items.isEmpty == true`. For an empty list placeholder in a view, use `(try? posts.value.get()) ?? []` when the items are `Identifiable`. Editing a local copy leaves the bucket unchanged. Use [named mutations](remote-mutations.md) to publish edits.

To fetch a missing author for a post, use a [relationship resolver](composition.md#resolve-related-entries). The resolver can check `authors[id]` before calling the service.

## Read loading state

| Property | Use |
| --- | --- |
| `value` | Read the snapshot as `Availability<Snapshot>` independently of load errors. |
| `isLoaded` | Tell an established snapshot, including an empty array, from an unavailable one. |
| `isLoading` | Track full snapshot loading, including refreshes. |
| `error` | Observe snapshot read, fetch and persistence failures. |
| `pagination` | Read `isLoadingNextPage` for progress and `hasNextPage` for cursor availability. |

Use `try bucket[id].get()` when the caller requires an available entry. `get()` returns the payload as-is, so `.available(nil)` returns `nil` and `.unavailable` throws `AvailabilityError.unavailable`. Read `bucket.error` for the bucket's load failure.

A failed refresh keeps an established snapshot visible. Publishing a local hit clears a previous local read error and preserves a remote load error. A successful remote snapshot clears the load error. If a snapshot source throws `CancellationError`, the current value and error stay unchanged. [Cancellation](operation-ordering.md#understand-cancellation)

Handle subsequent page failures with `try await bucket.loadNext()`. Paging leaves the snapshot error unchanged. [Pagination](pagination.md)

Switch on `bucket.value` to distinguish `.available(snapshot)` from `.unavailable`. An optional snapshot can be `.available(nil)`. If a load fails before any snapshot is available, `bucket.value` remains unavailable and `bucket.error` describes the failure. If a retry also fails, `bucket.error` reports the new failure. Each `Update` emitted by `for await` pairs the value with its error. When a reset, local miss, or mutation clears the snapshot, it publishes `.unavailable` with no error.

To load several sources together, use [`Composition.load(using:)`](composition.md#load-the-composition).
