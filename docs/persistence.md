# Persist snapshots locally

Omit `LocalSource` for an independent in-memory store per bucket or partition. Supply `LocalSource { … } persist: { … }` to use your own store. Snapshot loads use that store. The bucket's published snapshot serves observation and supplies the input to local mutation edits.

`LocalSource.inMemory(initialValue:)` normalizes, stores, and publishes the seed at construction. An omitted seed leaves the bucket unloaded. Reset clears the seed along with later writes.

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

Return `nil` from the read for absence and `[]` for a stored empty collection. The write replaces the entire normalized snapshot. A `nil` write clears it. A successful write should be visible to subsequent reads.

## Know when writes happen

| Operation | Order |
| --- | --- |
| Remote load or page navigation | Persist the complete normalized snapshot, then publish it. |
| Entry load for an existing member | Persist the complete list with the replaced entry, then publish it. |
| Optimistic edit | Publish and persist before calling the endpoint. A failed write throws before the endpoint starts. |
| Mutation acknowledgment | Keep the optimistic snapshot and its existing write. |
| Confirmed mutation edit | Publish the confirmed snapshot, then persist it. A remote-first edit reaches this step after the endpoint succeeds. If the write fails while the mutation owns the snapshot, return `.completedWithPersistenceFailure(error)`. |
| `reset()` | Clear the publication and pagination, then persist `nil`. |

If an unconfirmed mutation or reset fails while it still owns the snapshot, Continuum restores the prior publication and attempts to restore storage. If a confirmed write fails, the confirmed state stays published, including when the confirmation cleared the snapshot. Automatic loads reuse that state unless remote validation is due. Explicit local reads still return the stored data. Remote refreshes keep the confirmed state visible until their new snapshot is stored. A successful snapshot write or reset lets local reads publish again. [Mutation results](remote-mutations.md#handle-mutation-results)

Local reads and writes are serialized per bucket across suspension points. Each backing store must coordinate writes from different buckets or other callers. [Operation ordering](operation-ordering.md)

## Migrate older sources

The deprecated read-only initializer and legacy multi-source configurations keep published-snapshot reuse for automatic loads. With several local sources, reads stop at the first hit and writes visit writable sources in declaration order. The bucket warns at construction. For new code, use the built-in memory source or one writable custom source.
