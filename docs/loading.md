# Load snapshots

Use `try await bucket.load(using:)` for the whole snapshot and `try await bucket.load(id:using:)` for one indexed entry. Both default to `.automatic`.

| Policy | Whole snapshot | One entry |
| --- | --- | --- |
| `.automatic` | Read `LocalSource`. Fetch remotely on a miss or when validation is due, if a remote source exists. | Use the published entry or fetch it with `loadEntry:`. |
| `.local` | Read `LocalSource`. Return `nil` on a miss. | Read `LocalSource`. Throw `missingLocalData` if the entry is absent. |
| `.remote` | Fetch directly from the remote source, replacing active reads. | Replace an active fetch for that ID and fetch with `loadEntry:`. |

An empty collection is a local hit. An optional payload that itself is `nil` is a hit when returned as `.some(nil)`. A local read error throws. A snapshot miss that ends locally returns `nil`. When the bucket publishes that miss, `latest` becomes `.reset` and `loadError` is cleared. A `.local` read can also return while an active refresh owns publication.

For full snapshots, `.remote` throws `missingRemoteSource` if a remote source is absent. Continuum stores full remote results before publishing them. The deprecated `.localThenRemote` policy behaves like `.remote`. Use `.automatic` with `staleAfter` to show cached data before a remote refresh.

Explicitly requiring a nonoptional snapshot selects the deprecated overload, which throws on a miss. The deprecated `.cached` and `.cachedThenRemote` policies can reuse the published snapshot. Use `.automatic` for normal loads, or `.local` to explicitly read the backing source. [Legacy sources](persistence.md#migrate-older-sources)

## Refresh stale snapshots

Set `staleAfter` on `Bucket` or `PartitionedBucket` to validate snapshots on automatic full loads. Each partition measures time since its last successful full remote snapshot was stored and published. Before that first success, the local data is unvalidated. Automatic refreshes can publish a local hit while the remote load runs.

- `nil` disables time-based validation. `.zero` requires validation on every automatic snapshot load with a remote source. Durations must be nonnegative.
- A bucket with no remote source warns at construction and ignores `staleAfter`.
- Only a successful full remote load starts a new interval. Clearing the snapshot clears freshness. Rollback restores the prior interval.
- Expiration takes effect on the next automatic load.

## Load one indexed entry

Configure `loadEntry:` beside the complete snapshot loader.

```swift
let authors: IdentifiedBucket<Author> = Bucket(IndexedKey("authors")) {
  RemoteSource {
    try await client.authors()
  } loadEntry: { id in try await client.author(id: id) }
}

let author = try await authors.load(id: authorID)
```

An entry fetch requires `loadEntry:` and the response must match the requested ID. A successful fetch replaces a published member in place and stores the complete collection. A fetched entry outside the collection goes only to the caller. A `.local` lookup returns the stored entry directly. Entry lookups throw to the caller and preserve the collection's `loadError`. [Resolve related entries](composition.md#resolve-related-entries)

## Read loading state

| Property | Use |
| --- | --- |
| `latest` | Render a success, handle a failure when no snapshot is available, or clear on `.reset`. |
| `isLoaded` | Tell an established snapshot, including an empty array, from an unavailable one. |
| `isLoading` | Track full snapshot loading, including refreshes. |
| `loadError` or `state.loadError` | Observe full snapshot load failures, including persistence during a load. |
| `pagination` | Track continuation progress and availability. |
| `pagination.error` | Observe failures from loading or persisting a page. Use `nextPageError` or `previousPageError` to observe only one direction. |

A failed refresh throws and keeps an established snapshot visible. Its `loadError` stays visible during a retry, including when a local hit is published. A successful remote refresh clears it. On a local-only bucket, a successful automatic local load clears `missingRemoteSource`. An automatic local hit with an established publication preserves other load errors. [Pagination](pagination.md) · [Operation ordering](operation-ordering.md)

To load several sources together, use [`Composition.load(using:)`](composition.md#load-the-composition).
