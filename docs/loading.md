# Load snapshots and entries

Use `try await bucket.load()` to load a snapshot and read the result through `latest` or the bucket's value accessors. Use `try await bucket.load(id:)` to return a single indexed entry.

## Configure sources

Each bucket has one writable local source and can have one remote source. Omit `local:` to get an independent in-memory store. A `PartitionedBucket` takes source factories that receive the partition key. [Local persistence](persistence.md) · [Partitioned buckets](partitioning.md)

Swift infers the remote kind from `remote:`. Use that kind as the final generic argument when you annotate a bucket or partitioned bucket.

| Remote configuration | Remote kind | Snapshot and page capabilities |
| --- | --- | --- |
| Omit `remote:` | `RemoteKind.None` | Automatic snapshot loading through `load()` |
| Load a whole snapshot | `RemoteKind.Snapshot` | `load(using:)` and `staleAfter:` |
| Append pages | `RemoteKind.Forward` | Explicit snapshot policies and freshness, plus `loadNext()` |
| Replace pages | `RemoteKind.Bidirectional` | Explicit snapshot policies and freshness, plus `loadNext()` and `loadPrevious()` |

Every bucket with an `IndexedKeySpace` key can call `load(id:)`. Adding `loadEntry:` to its remote source wraps the kind in `RemoteKind.WithEntries`, such as `RemoteKind.WithEntries<RemoteKind.Forward>`. It enables `load(id:using:)` and preserves the source's pagination capabilities. [Pagination modes](pagination.md)

## Select a load policy

Snapshot and entry loads default to `.automatic`. Choose an explicit policy when the bucket exposes the corresponding overload.

| Policy | Whole snapshot | One entry |
| --- | --- | --- |
| `.automatic` | Read `LocalSource`. Fetch remotely on a miss or when validation is due, if a remote source exists. | Check the published snapshot, then `LocalSource`. Skip storage while a confirmed mutation is unpersisted. On a miss, use `loadEntry:` if configured. |
| `.local` | Read `LocalSource`. Publish unavailability on a miss when the read owns publication. | Read `LocalSource`. Throw `missingLocalData` if the entry is absent. |
| `.remote` | Fetch directly from the remote source, replacing active reads. | Replace an active fetch for that ID and fetch with `loadEntry:`. |

Both `.available([])` and `.available(nil)` are local hits for their respective payload types. A local read error throws. When the bucket publishes a local miss, the snapshot becomes unavailable and `error` clears. A `.local` read can finish while an active refresh owns publication.

Continuum stores full remote results before publishing them.

## Refresh stale snapshots

Set `staleAfter` when constructing a `Bucket` or `PartitionedBucket` with a remote source to validate snapshots on automatic full loads. Each partition measures time since its last successful full remote snapshot was stored and published. Before that first success, the local data is unvalidated. Automatic refreshes can publish a local hit while the remote load runs.

- `nil` disables time-based validation. `.zero` requires validation on every automatic snapshot load with a remote source. Durations must be nonnegative.
- Only a successful full remote load starts a new interval. Clearing the snapshot clears freshness. Rollback restores the prior interval.
- Expiration takes effect on the next automatic load.

## Load one indexed entry

Configure `loadEntry:` alongside the snapshot loader when the service can look up entries by ID.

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

A remote response must match the requested ID. If the stored snapshot contains the entry, the bucket replaces it in place. After persistence succeeds, it also replaces the matching published entry if present. For an ID absent from storage, the lookup only returns the value. Entry lookup errors throw to the caller and preserve `error`. [Resolve related entries](composition.md#resolve-related-entries)

## Read loading state

| Property | Use |
| --- | --- |
| `latest` | Read availability and the current error together. |
| `availability` | Track whether a snapshot is present independently of errors. |
| `isLoaded` | Tell an established snapshot, including an empty array, from an unavailable one. |
| `isLoading` | Track full snapshot loading, including refreshes. |
| `error` | Observe snapshot and page load failures, including persistence during a load. |
| `pagination` | Track continuation progress and availability on a paginated bucket. |

Indexed buckets expose `keys`, `values`, `elements`, `count`, and `isEmpty`. A `Key<Value>` bucket exposes an `Availability<Value>` through `value`, even when `Value` is a collection. Use `if case .available(let items) = bucket.value` to inspect a singleton collection. The subscript and `value(for:)` use the same cases for individual entries. Custom collection key spaces can expose the collection accessors by conforming to `IndexedKeySpace`.

Use `try bucket[id].get()` when the caller requires an available entry. `get()` returns the payload as-is, so `.available(nil)` returns `nil` and `.unavailable` throws `AvailabilityError.unavailable`. Read `latest.error` for the bucket's load failure.

A failed refresh or page load throws and keeps an established snapshot visible. Publishing a local hit clears a previous local read error and preserves a remote load error. A successful remote snapshot or page load clears the load error. [Pagination](pagination.md) · [Operation ordering](operation-ordering.md)

Switch on `latest.value` to distinguish `.available(snapshot)` from `.unavailable`. An optional snapshot can be `.available(nil)`. A failed first load leaves `latest.value` unavailable and sets `latest.error`. If a retry also fails, `latest` remains unavailable and carries the retry's error. Bucket iteration delivers the value and error together. When a reset, local miss, or mutation clears the snapshot, it publishes `.unavailable` with no error.

To load several sources together, use [`Composition.load(using:)`](composition.md#load-the-composition).
