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
| `RemoteLoading` | Choose `.automatic`, `.local` or `.remote`, or [mark the bucket stale](#mark-a-bucket-stale). |
| `Paginating` | Inspect `pagination` and call `try await loadNext()` on a local or remote feed. |
| `Mutating<PostMutations>` | Call named operations. A [remote mutation](remote-mutations.md#run-an-endpoint-and-refresh) refreshes the snapshot even when the caller only holds `Mutating`. |
| `Resetting` | Call `try await reset()` to [discard the loaded state](invalidation.md). |

Each bucket conforms to one loading protocol. A remote bucket handles local reads through `RemoteLoading`. Both loading protocols let callers request a load without observing it. Include `Source` to inspect `error`.

A composition exposes `Source` and has its own [policies for loading inputs](composition.md#load-the-composition). Each source input can [choose when to forward loads](composition.md#choose-when-to-forward-loads) in the unreleased API. To select a composition policy directly, keep its concrete type.

## Refresh sources concurrently

All six capabilities are `Sendable`. A child task can use an individual capability or a combination. The main actor coordinates each load and publishes its result. Independent buckets can fetch at the same time.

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

## Run source callbacks off the main actor

Continuum uses `@Sendable @concurrent` for the following callbacks. Their synchronous work, including encoding a request or decoding a response, runs off the main actor unless your code explicitly calls an actor-isolated API.

| Callback | Work |
| --- | --- |
| Remote `.snapshot` | Load a complete snapshot. |
| Local or remote `.initial` and `next:` | Fetch the first page or follow a cursor. |
| Local `.read` and `write:` | Read or commit a snapshot, including remote pages and resets. |
| Mutation `.remote` and the `remote:` part of `.update` | Call an endpoint and prepare its response. |
| [`Input.resolving`](composition.md#resolve-related-entries) | Look up a related value for each distinct ID. |

The [invalidation key](invalidation.md#choose-an-invalidation-key) is a synchronous main-actor read. Keep network calls and database queries in the source callbacks.

Capture a sendable client or an actor. If a dependency lives on the main actor, use `await` to call it. If a wrapper forwards a callback, preserve its isolation in the parameter type.

```swift
@MainActor
func makeFeed<Post: Sendable>(
  fetch: @escaping @Sendable @concurrent () async throws -> [Post]
) -> any Source<[Post]> & RemoteLoading {
  Bucket([Post].self, remote: .snapshot(fetch))
}
```

Each bucket still [orders mutations and storage operations](operation-ordering.md). The synchronous edit in `.update`, snapshot publication and rollback stay on the main actor.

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

A plain `MutationSet` works with all four configurations. A `RemoteMutationSet` requires one of the two `remote:` configurations, even if a test double supplies all the data. [Pagination and local storage](pagination.md)

## Select a load policy

Use `load()` for ordinary display, `load(using: .local)` to reread storage and `load(using: .remote)` for a user-requested server refresh. Only remote-backed buckets accept `.remote`.

`load()` and `load(using: .automatic)` follow these rules after pending edits and resets settle.

| Bucket state | Automatic behavior |
| --- | --- |
| Snapshot fetch in progress | Join the fetch unless it predates a stale mark. An active local read can supply the local step when needed. |
| Fresh snapshot | Reuse the value without starting a new read. |
| Stale snapshot | Refresh directly from remote. Keep the published value visible until the refresh succeeds. |
| No snapshot | Read the local source. With a remote, fetch on a miss or when validation is due. A local read error ends the attempt. |

For a [local page query](pagination.md#read-pages-from-a-database), `load()` keeps the loaded rows. An explicit `.local` reload requests page one and supersedes a pending page.

For a remote-backed bucket, `.local` reads only the cache. An available result, including `.available([])` or `.available(nil)`, is a hit. Publishing a miss clears the snapshot and its error. A local read can publish during a remote snapshot fetch, subject to the [ordering rules](operation-ordering.md#read-while-a-refresh-runs).

A forced `.remote` load skips the cache read. It joins an active snapshot fetch unless that fetch predates a stale mark. Starting a new snapshot fetch supersedes an active page fetch. A custom store writes the result before the bucket publishes it. A refresh requested during a commit waits for that commit and then starts a new fetch.

If saving an optimistic confirmation fails, the bucket keeps the confirmed state and [marks itself stale](#mark-a-bucket-stale). The next automatic load fetches a fresh snapshot. An explicit local snapshot read still runs but cannot overwrite that state. [Persistence after confirmation](persistence.md#know-when-writes-happen)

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
- Only a successful full remote load starts a new interval. This includes the refresh after a [remote mutation](remote-mutations.md#run-an-endpoint-and-refresh). An optimistic confirmation keeps the existing interval.
- Clearing the snapshot clears its validation time. Rollback restores the prior interval.
- Expiration takes effect on the next automatic load.

## Mark a bucket stale

When a change elsewhere affects a bucket, call `markStale()` to refresh it the next time someone loads it. For example, after creating a card, the limits screen may need new data when it opens.

```swift
@MainActor
func cardCreated(limits: any RemoteLoading) {
  limits.markStale()
}
```

The mark belongs to that bucket, including when several partitions share a remote source. It starts no request, emits no update and keeps the value, error and cursor intact. It works even with `staleAfter: nil`. Local-only buckets have no `markStale()`.

- **Load automatically.** The next `await limits.load(using: .automatic)` validates remotely. Calling `load()` on the bucket or a participating composition does the same. An unloaded bucket still tries local storage first. A cached value can appear during validation.
- **Keep using the snapshot.** A local read, optimistic confirmation or next page leaves the mark in place. A feed refresh starts at page one.
- **Restore freshness.** A successful full remote fetch started after the latest mark clears it once storage succeeds. A failed or cancelled fetch leaves it for the next load. A successful reset discards the prior mark along with the snapshot.

An earlier fetch can still publish its response. A caller loading after the mark waits for that fetch and shares a new one with other callers. [Overlapping operations](operation-ordering.md#choose-which-work-to-share)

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
| `error` | Observe snapshot load failures, including a failed write of a fetched snapshot. |
| `pagination` | Read `isLoadingNextPage` for progress and `hasNextPage` for cursor availability. |

Every property in the table and indexed reads check the bucket’s [invalidation key](invalidation.md). A reset immediately clears the loading flags. Use `try await bucket.reset()` when you need to wait for storage cleanup. The flags only describe current loads.

Use `try bucket[id].get()` when the caller requires an available entry. `get()` returns the payload as-is, so `.available(nil)` returns `nil` and `.unavailable` throws `AvailabilityError.unavailable`. Read `bucket.error` for the bucket's load failure.

A failed refresh keeps an established snapshot visible. Publishing a local hit clears a previous local read error and preserves a remote load error. A successful remote snapshot clears the load error. If a snapshot source throws `CancellationError`, the current value and error stay unchanged. [Cancellation](operation-ordering.md#understand-cancellation)

Handle subsequent page failures with `try await bucket.loadNext()`. Paging leaves the snapshot error unchanged. [Pagination](pagination.md)

Switch on `bucket.value` to distinguish `.available(snapshot)` from `.unavailable`. An optional snapshot can be `.available(nil)`. If a load fails before any snapshot is available, `bucket.value` remains unavailable and `bucket.error` describes the failure. If a retry also fails, `bucket.error` reports the new failure. Each `Update` emitted by `for await` pairs the value with its error. When a reset, local miss, or mutation clears the snapshot, it publishes `.unavailable` with no error.

To load several sources together, use [`Composition.load(using:)`](composition.md#load-the-composition).
