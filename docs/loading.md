# Load snapshots

Call `await bucket.load()` to load a snapshot. Both `load()` and `load(using:)` are nonthrowing. Observe `bucket.value` for the snapshot and `bucket.error` for any load failure.

```swift
await posts.load()
if case .available(let items) = posts.value {
  showPosts(items)
}
if let error = posts.error {
  showRefreshError(error)
}
```

A refresh can fail while cached posts remain available. The two checks let the view show both. Both properties reflect the current state shared by all callers.

## Accept a bucket or composition

Use `any Source<Profile>` for a screen that needs `value`, `error`, `isLoading`, `isLoaded` and `load()`. Use `any PaginatedSource<Posts>` to also access `pagination` and `loadNext()`. Both support lookup by ID for identified snapshots. Keep the concrete bucket for mutations, reset and explicit source selection.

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

## Choose the snapshot

```swift
let nickname = Bucket(String?.self)
let feed = Bucket([Post].self)
let posts = Bucket(IdentifiedArrayOf<Post>.self)
```

`Bucket<Snapshot, Operation, Loading>` uses one snapshot type for local storage, remote loads, edits, composition inputs and updates. Ordinary arrays preserve duplicates. Choose `IdentifiedArrayOf<Post>` for unique posts by `Post.id` or `IdentifiedArray<ID, Post>` for a custom ID. Continuum exports both types from [Swift Identified Collections](https://github.com/pointfreeco/swift-identified-collections).

Swift can infer the snapshot from a source, as in `Bucket(remote: .snapshot { try await client.profile() })`. For a stored property or protocol requirement, use `Bucket<Snapshot, Operation, Loading>`. Omitting `mutate:` infers `Never` for `Operation`. [Typed handlers](remote-mutations.md#annotate-a-typed-bucket)

## Configure sources

Each bucket has one writable local source and can have one remote source. Omit `local:` for an independent in-memory store. For a paginated nested collection, specify its writable key path. A `Partitioned` factory receives the key and returns a configured bucket. [Local persistence](persistence.md) · [Partitioned buckets](partitioning.md)

Swift infers the loading kind from the sources. Use that kind as the final generic argument when you annotate a bucket, including the bucket type inside `Partitioned`.

| Configuration | Loading kind | Snapshot and page capabilities |
| --- | --- | --- |
| Local snapshot | `LoadingKind.Local` | `load()` and `load(using: .local)` |
| `local: .initial { … } next: { … }` | `LoadingKind.LocalPaginated` | Local policies plus `pagination` and `loadNext()` |
| `remote: .snapshot { … }` | `LoadingKind.Remote` | Also supports `load(using: .remote)` and time-based validation |
| `remote: .initial { … } next: { … }` | `LoadingKind.RemotePaginated` | Explicit snapshot policies and freshness, plus `pagination` and `loadNext()` |

[Pagination and local storage](pagination.md)

## Select a load policy

`load()` and `load(using: .automatic)` reuse a fresh snapshot or attempt to load one. They follow the same rules for in-memory and custom storage.

| Bucket state | Automatic behavior |
| --- | --- |
| Snapshot load in progress | Join the load. An active explicit local read can supply the local step. |
| Fresh snapshot | Return immediately without reading storage or publishing an update. |
| Stale snapshot | Refresh directly from remote. Keep the published value visible until the refresh succeeds. |
| No snapshot | Read local storage. Fetch remotely on a miss or when validation is due, if a remote source exists. |

For a [local page query](pagination.md#read-pages-from-a-database), `load()` keeps the loaded rows. An explicit `.local` reload requests page one and supersedes a pending page.

Use `load(using: .local)` to read changes made outside the bucket, including on local-only buckets. For example, a failed optimistic edit can restore a published value of `1` and a separately captured stored value of `2`. A fresh `load()` keeps `1`. An explicit local read publishes `2`.

Use `load(using: .remote)` to request a remote snapshot. It joins an active snapshot fetch or starts a new one, superseding any page fetch. When passing a policy as a variable, use `LocalLoadPolicy` for local-only buckets and `LoadPolicy` for remote-backed buckets.

Both `.available([])` and `.available(nil)` are local hits for their respective payload types. A failed local read publishes the error and ends that read without falling back to remote. When the bucket publishes a local miss, the snapshot becomes unavailable and `error` clears. For a remote-backed bucket, a `.local` read can publish during a remote snapshot fetch. It never replaces a newer publication, an active page’s base or a snapshot already committing. [Overlapping operations](operation-ordering.md#read-while-a-refresh-runs)

Continuum writes full remote results to custom stores and publishes the snapshot the store commits. A forced refresh can use the write result without a separate local read. In memory, publication also updates the local value.

Automatic loads skip storage while a confirmed mutation remains unpersisted. Explicit local snapshot loads still read storage but leave the published state intact. A forced refresh waits for an active commit before starting its fetch. [Persistence](persistence.md#commit-ordering)

## Refresh stale snapshots

Configure `staleAfter` on the remote source. Each bucket or partition tracks the time since its own last successful full remote load, even when several buckets use the same source.

```swift
let posts = Bucket(
  remote: .snapshot(staleAfter: .seconds(60)) { try await client.posts() }
)
```

For [paginated remotes](pagination.md), only the first page starts a new interval. Fetching more pages leaves the interval unchanged. Before that first success, the local data is unvalidated. On the first load, a local hit can appear while remote validation runs. Once a snapshot is published, automatic validation skips the local read.

- `nil` disables time-based validation. `.zero` requires validation on every automatic snapshot load with a remote source. Durations must be nonnegative.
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

`.unavailable` means there is no snapshot. An available collection can have `items.isEmpty == true`. For an empty list placeholder in a view, use `(try? posts.value.get()) ?? []` when the items are `Identifiable`. Editing a local copy leaves the bucket unchanged. Use [`mutate`](remote-mutations.md) to publish edits.

To fetch a missing author for a post, use a [relationship resolver](composition.md#resolve-related-entries). The resolver can check `authors[id]` before calling the service.

## Read loading state

| Property | Use |
| --- | --- |
| `value` | Read the snapshot as `Availability<Snapshot>` independently of load errors. |
| `isLoaded` | Tell an established snapshot, including an empty array, from an unavailable one. |
| `isLoading` | Track full snapshot loading, including refreshes. |
| `error` | Observe snapshot read, fetch and persistence failures. |
| `pagination` | Track continuation progress and availability on a paginated bucket. |

Use `try bucket[id].get()` when the caller requires an available entry. `get()` returns the payload as-is, so `.available(nil)` returns `nil` and `.unavailable` throws `AvailabilityError.unavailable`. Read `bucket.error` for the bucket's load failure.

A failed refresh keeps an established snapshot visible. Publishing a local hit clears a previous local read error and preserves a remote load error. A successful remote snapshot clears the load error. If a snapshot source throws `CancellationError`, the current value and error stay unchanged. [Cancellation](operation-ordering.md#understand-cancellation)

Handle subsequent page failures with `try await bucket.loadNext()`. Paging leaves the snapshot error unchanged. [Pagination](pagination.md)

Switch on `bucket.value` to distinguish `.available(snapshot)` from `.unavailable`. An optional snapshot can be `.available(nil)`. If a load fails before any snapshot is available, `bucket.value` remains unavailable and `bucket.error` describes the failure. If a retry also fails, `bucket.error` reports the new failure. Each `Update` emitted by `for await` pairs the value with its error. When a reset, local miss, or mutation clears the snapshot, it publishes `.unavailable` with no error.

To load several sources together, use [`Composition.load(using:)`](composition.md#load-the-composition).
