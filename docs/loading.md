# Load snapshots

Use `try await bucket.load()` to load a snapshot and read the result through `latest` or the bucket's value accessors.

## Choose the snapshot

```swift
let nickname = ValueBucket(String?.self)
let feed = ValueBucket([Post].self)
let posts = IndexedBucket(id: \Post.id)
```

A single-value bucket stores the entire value, even when it’s an array. An indexed bucket stores an ordered array and supports lookup by ID. The first occurrence of an ID determines its position and the last occurrence supplies its value. Pass a sendable key path to a stable, hashable ID. For a derived ID, expose a computed property and pass its key path. Local and remote sources read and write ordinary arrays.

Swift can infer the snapshot from a source, as in `ValueBucket(remote: RemoteSource { try await client.profile() })`. If you need to spell out the type, use `Never` for the operation when you omit `mutate:`, as in `ValueBucket<Profile, Never, RemoteKind.Snapshot>` or `IndexedBucket<Post.ID, Post, Never, RemoteKind.Snapshot>`. With a [typed mutation handler](remote-mutations.md#annotate-a-typed-bucket), replace `Never` with the operation type.

Use `name:` for an optional [diagnostic label](diagnostics.md). Two buckets with the same name own independent state.

## Configure sources

Each bucket has one writable local source and can have one remote source. Omit `local:` to get an independent in-memory store. A `Partitioned` factory receives the key and returns a configured bucket. [Local persistence](persistence.md) · [Partitioned buckets](partitioning.md)

Swift infers the remote kind from `remote:`. Use that kind as the final generic argument when you annotate a bucket, including the bucket type inside `Partitioned`.

| Remote configuration | Remote kind | Snapshot and page capabilities |
| --- | --- | --- |
| Omit `remote:` | `RemoteKind.None` | `load()` and `load(using: .local)` |
| Load a whole snapshot | `RemoteKind.Snapshot` | Also supports `load(using: .remote)` and `staleAfter:` |
| Append pages | `RemoteKind.Forward` | Explicit snapshot policies and freshness, plus `loadNext()` |
| Replace pages | `RemoteKind.Bidirectional` | Explicit snapshot policies and freshness, plus `loadNext()` and `loadPrevious()` |

[Pagination modes](pagination.md)

## Select a load policy

`load()` and `load(using: .automatic)` ensure the bucket has a fresh snapshot. They follow the same rules for in-memory and custom storage.

| Bucket state | Automatic behavior |
| --- | --- |
| Snapshot load in progress | Join the load. An active explicit local read can supply the local step. |
| Fresh snapshot | Return immediately without reading storage or publishing an update. |
| Stale snapshot | Refresh directly from remote. Keep the published value visible until the refresh succeeds. |
| No snapshot | Read local storage. Fetch remotely on a miss or when validation is due, if a remote source exists. |

Use `load(using: .local)` to read changes made outside the bucket, including on local-only buckets. For example, a failed optimistic edit can restore a published value of `1` and a separately captured stored value of `2`. A fresh `load()` keeps `1`. An explicit local read publishes `2`.

Use `load(using: .remote)` to request a remote snapshot. It joins an active snapshot fetch or starts a new one, superseding any page fetch. When passing a policy as a variable, use `LocalLoadPolicy` for local-only buckets and `LoadPolicy` for remote-backed buckets.

Both `.available([])` and `.available(nil)` are local hits for their respective payload types. A local read error throws. When the bucket publishes a local miss, the snapshot becomes unavailable and `error` clears. A `.local` read can publish during a remote snapshot fetch. It never replaces a newer publication, an active page’s base or a snapshot already committing. [Overlapping operations](operation-ordering.md#read-while-a-refresh-runs)

Continuum writes full remote results to custom stores and publishes the snapshot the store commits. A forced refresh can use the write result without a separate local read. In memory, publication also updates the local value.

Automatic loads skip storage while a confirmed mutation remains unpersisted. Explicit local snapshot loads still read storage but leave the published state intact. A forced refresh waits for an active commit before starting its fetch. [Persistence](persistence.md#commit-ordering)

## Refresh stale snapshots

Set `staleAfter` when constructing either type of bucket with a remote source to validate snapshots on automatic full loads. Each partition measures time since its last successful full remote snapshot was stored and published. Before that first success, the local data is unvalidated. On the first load, a local hit can appear while remote validation runs. Once a snapshot is published, automatic validation skips the local read.

- `nil` disables time-based validation. `.zero` requires validation on every automatic snapshot load with a remote source. Durations must be nonnegative.
- Only a successful full remote load starts a new interval. Clearing the snapshot clears freshness. Rollback restores the prior interval.
- Expiration takes effect on the next automatic load.

## Read indexed items

`posts.items` returns an [`IdentifiedArray`](https://github.com/pointfreeco/swift-identified-collections) for the current snapshot. Its position and ID subscripts stay distinct even when the IDs are integers.

```swift
let numbers = IndexedBucket(
  id: \Int.self,
  local: .inMemory(initialValue: .available([7, 0, 7]))
)

let first = numbers.items[0]       // 7
let zero = numbers.items[id: 0]    // Optional(0)
let ids = Array(numbers.items.ids) // [7, 0]
```

The first access builds the index. Reads reuse it until the bucket publishes a new snapshot. The collection is empty while the snapshot is unavailable. Use `isLoaded` to distinguish that state from a loaded empty collection. Editing a local copy leaves the bucket unchanged. Use [`mutate`](remote-mutations.md) to publish edits.

To fetch a missing author for a post, use a [relationship resolver](composition.md#resolve-related-entries). The resolver can check `authors.items[id: id]` before calling the service.


## Read loading state

| Property | Use |
| --- | --- |
| `latest` | Read availability and the current error together. |
| `availability` | Track whether a snapshot is present independently of errors. |
| `isLoaded` | Tell an established snapshot, including an empty array, from an unavailable one. |
| `isLoading` | Track full snapshot loading, including refreshes. |
| `error` | Observe snapshot and page load failures, including persistence during a load. |
| `pagination` | Track continuation progress and availability on a paginated bucket. |

A single-value bucket exposes its snapshot through `value`, including when the payload is a collection. Indexed buckets expose `items`, `keys`, `values`, `elements`, `count`, and `isEmpty`. The bucket subscript and `value(for:)` return `Availability` for individual entries, while `items[id:]` returns an optional.

Use `try bucket[id].get()` when the caller requires an available entry. `get()` returns the payload as-is, so `.available(nil)` returns `nil` and `.unavailable` throws `AvailabilityError.unavailable`. Read `latest.error` for the bucket's load failure.

A failed refresh or page load throws and keeps an established snapshot visible. Publishing a local hit clears a previous local read error and preserves a remote load error. A successful remote snapshot or page load clears the load error. [Pagination](pagination.md) · [Operation ordering](operation-ordering.md)

Switch on `latest.value` to distinguish `.available(snapshot)` from `.unavailable`. An optional snapshot can be `.available(nil)`. A failed first load leaves `latest.value` unavailable and sets `latest.error`. If a retry also fails, `latest` remains unavailable and carries the retry's error. Bucket iteration delivers the value and error together. When a reset, local miss, or mutation clears the snapshot, it publishes `.unavailable` with no error.

To load several sources together, use [`Composition.load(using:)`](composition.md#load-the-composition).
