# Load snapshots

Use `try await bucket.load()` for the whole snapshot. A bucket with a remote source also accepts an explicit policy through `load(using:)`. Use `try await bucket.load(id:)` to return one indexed entry. A bucket configured with `loadEntry:` also accepts an explicit entry policy through `load(id:using:)`.

All load methods are asynchronous. After awaiting a snapshot or page load, read `bucket.latest`, a value or collection accessor, or the bucket's subscript.

| Policy | Whole snapshot | One entry |
| --- | --- | --- |
| `.automatic` | Read `LocalSource`. Fetch remotely on a miss or when validation is due, if a remote source exists. | Check the published snapshot, then `LocalSource`. On a miss, use `loadEntry:` if configured. |
| `.local` | Read `LocalSource`. Publish unavailability on a miss when the read owns publication. | Read `LocalSource`. Throw `missingLocalData` if the entry is absent. |
| `.remote` | Fetch directly from the remote source, replacing active reads. | Replace an active fetch for that ID and fetch with `loadEntry:`. |

An empty collection is a local hit. An optional payload that itself is `nil` is a hit when the source returns `.some(nil)`. A local read error throws. When the bucket publishes a local miss, `latest` becomes `.reset` and `loadError` clears. A `.local` read can finish while an active refresh owns publication.

Continuum stores full remote results before publishing them. Use `load()` with `staleAfter` to show cached data before a remote refresh.

## Refresh stale snapshots

Set `staleAfter` when constructing a `Bucket` or `PartitionedBucket` with a remote source to validate snapshots on automatic full loads. Each partition measures time since its last successful full remote snapshot was stored and published. Before that first success, the local data is unvalidated. Automatic refreshes can publish a local hit while the remote load runs.

- `nil` disables time-based validation. `.zero` requires validation on every automatic snapshot load with a remote source. Durations must be nonnegative.
- Only a successful full remote load starts a new interval. Clearing the snapshot clears freshness. Rollback restores the prior interval.
- Expiration takes effect on the next automatic load.

## Load one indexed entry

Every indexed bucket can look up an entry locally. To also fetch entries remotely, configure `loadEntry:` beside the snapshot loader.

```swift
let authors = Bucket(
  IndexedKey("authors"),
  remote: RemoteSource {
    try await client.authors()
  } loadEntry: { id in try await client.author(id: id) }
)

let author = try await authors.load(id: authorID)
let stored = try await authors.load(id: authorID, using: .local)
let refreshed = try await authors.load(id: authorID, using: .remote)
```

A remote response must match the requested ID. If the stored snapshot contains the entry, the bucket replaces it in place. After persistence succeeds, it also replaces the entry in the published snapshot if present there. For an ID absent from storage, the lookup only returns the value. Entry lookup errors throw to the caller and preserve `loadError`. [Resolve related entries](composition.md#resolve-related-entries)

## Read loading state

| Property | Use |
| --- | --- |
| `latest` | Render a success, handle a failure when no snapshot is available, or clear on `.reset`. |
| `isLoaded` | Tell an established snapshot, including an empty array, from an unavailable one. |
| `isLoading` | Track full snapshot loading, including refreshes. |
| `loadError` or `state.loadError` | Observe snapshot and page load failures, including persistence during a load. |
| `pagination` | Track continuation progress and availability on a paginated bucket. |

Indexed buckets expose `keys`, `values`, `elements`, `count`, and `isEmpty`. A `Key<Value>` bucket exposes its snapshot through `value`, even when `Value` is a collection. For a `Key<[Item]>`, use `value?.isEmpty` or `value?.count` to inspect the array, and `isLoaded` to check whether a snapshot exists. Custom collection key spaces can expose the same accessors by conforming to `IndexedKeySpace`.

A failed refresh or page load throws and keeps an established snapshot visible. Publishing a local hit clears a previous local read error and preserves a remote load error. A successful remote snapshot or page load clears the load error. [Pagination](pagination.md) · [Operation ordering](operation-ordering.md)

To load several sources together, use [`Composition.load(using:)`](composition.md#load-the-composition).
