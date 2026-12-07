# Persist snapshots locally

A `LocalSource` can read an entire snapshot and optionally replace it. Continuum runs the closures you supply, so storage format, location, and schema belong to the app.

```swift
let posts = Bucket(IndexedKey<Post.ID, Post>("posts")) {
  LocalSource {
    try await database.posts()
  } persist: { snapshot in
    try await database.replacePosts(with: snapshot)
  }
  RemoteSource { try await client.posts() }
}
```

The read returns `nil` on a cache miss. The write receives `nil` to delete the stored snapshot. An empty array represents a present collection. Omit `persist:` for a read-only source.

## Know when writes happen

| Operation | Order |
| --- | --- |
| Remote load or page navigation | Persist the complete normalized snapshot, then publish it. |
| Entry load for an existing member | Persist the complete list with the replaced entry, then publish it. |
| Optimistic edit | Publish and persist before calling the endpoint. A failed write throws before the endpoint starts. |
| Mutation acknowledgment | Keep the optimistic snapshot and its existing write. |
| Confirmed mutation edit | Publish the confirmed snapshot, then persist it. A remote-first edit reaches this step after the endpoint succeeds. If the write fails while the mutation owns the snapshot, return `.completedWithPersistenceFailure(error)`. |
| `reset()` | Clear memory and pagination, then persist `nil`. |

## Use several writable destinations

Reads try local sources in declaration order until a hit. Writes visit each writable source in declaration order and stop at the first error. If a load or page write fails, the candidate stays out of memory and earlier destinations may already have committed it. If an unconfirmed mutation or reset fails while it still owns the snapshot, Continuum restores memory and attempts to restore storage, reporting the original error. A server-confirmed mutation stays visible if its local write fails, and earlier destinations may already have saved it. [Mutation results](remote-mutations.md#handle-mutation-results)

Local reads and writes are serialized per bucket across suspension points. Each backing store must coordinate writes from different buckets or other callers. [Operation ordering](operation-ordering.md)
