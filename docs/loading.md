# Load snapshots

Use `try await bucket.load()` for the whole snapshot. A bucket with a remote source also accepts an explicit policy through `load(using:)`. Use `load(id:using:)` for one indexed entry. Both `load()` and `load(id:)` select the source automatically.

All load methods are asynchronous. After awaiting a load, read `bucket.latest`, a value or collection accessor, or the bucket's subscript.

| Policy | Whole snapshot | One entry |
| --- | --- | --- |
| `.automatic` | Read `LocalSource`. Fetch remotely on a miss or when validation is due, if a remote source exists. | Use the published entry or fetch it with `loadEntry:`. |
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

Configure `loadEntry:` beside the complete snapshot loader.

```swift
let authors: IdentifiedBucket<Author, RemoteKind.Snapshot> = Bucket(
  IndexedKey("authors"),
  remote: RemoteSource {
    try await client.authors()
  } loadEntry: { id in try await client.author(id: id) }
)

try await authors.load(id: authorID)
let author = authors[authorID]
```

An entry fetch requires `loadEntry:` and the response must match the requested ID. A successful lookup can update a published member in place. A remote update also writes the complete collection to storage. An entry loaded outside the collection is available by ID until the bucket resets or the snapshot includes that ID. Collection accessors and persistence still describe the published collection. Entry lookups throw to the caller and preserve the collection's `loadError`. [Resolve related entries](composition.md#resolve-related-entries)

## Read loading state

| Property | Use |
| --- | --- |
| `latest` | Render a success, handle a failure when no snapshot is available, or clear on `.reset`. |
| `isLoaded` | Tell an established snapshot, including an empty array, from an unavailable one. |
| `isLoading` | Track full snapshot loading, including refreshes. |
| `loadError` or `state.loadError` | Observe full snapshot load failures, including persistence during a load. |
| `pagination` | Track continuation progress and availability. |
| `pagination.error` | Observe failures from loading or persisting a page. Use `nextPageError` or `previousPageError` to observe only one direction. |

Indexed buckets expose `keys`, `values`, `elements`, `count`, and `isEmpty`. A `Key<Value>` bucket exposes its snapshot through `value`, even when `Value` is a collection. For a `Key<[Item]>`, use `value?.isEmpty` or `value?.count` to inspect the array, and `isLoaded` to check whether a snapshot exists. Custom collection key spaces can expose the same accessors by conforming to `IndexedKeySpace`.

A failed refresh throws and keeps an established snapshot visible. Publishing a local hit clears a previous local read error and preserves a remote load error. A successful remote refresh clears the load error. [Pagination](pagination.md) · [Operation ordering](operation-ordering.md)

To load several sources together, use [`Composition.load(using:)`](composition.md#load-the-composition).
