# Persist snapshots locally

Omit `local:` for an independent in-memory store per bucket or partition. Pass a `LocalSource { … } persist: { … }` as `local:` to use your own store. Snapshot loads use that store. The bucket's published snapshot serves observation and supplies the input to local mutation edits.

`LocalSource.inMemory(initialValue: .available(value))` normalizes, stores, and publishes the seed at construction. An omitted seed leaves the bucket unavailable. Reset clears the seed along with later writes.

```swift
let posts = Bucket(
  IndexedKey<Post.ID, Post>("posts"),
  local: LocalSource {
    if let posts = try await database.posts() {
      return .available(posts)
    }
    return .unavailable
  } persist: { snapshot in
    switch snapshot {
    case .available(let posts): try await database.replacePosts(with: posts)
    case .unavailable: try await database.clearPosts()
    }
  },
  remote: RemoteSource { try await client.posts() }
)
```

Use `.unavailable` for absence and `.available([])` for a stored empty collection. With an optional payload, `.available(nil)` is a stored value. The write replaces the entire normalized snapshot and clears storage on `.unavailable`. A successful write should be visible to subsequent reads.

## Know when writes happen

| Operation | Order |
| --- | --- |
| Remote load or page navigation | Persist the complete normalized snapshot, then publish it. |
| Remote entry lookup for a stored member | Replace the matching entry in storage. Update the published entry if the published snapshot also contains it. |
| Optimistic edit | Publish and persist before calling the endpoint. A failed write throws before the endpoint starts. |
| Mutation acknowledgment | Keep the optimistic snapshot and its existing write. |
| Confirmed mutation edit | Publish the confirmed snapshot, then persist it. A remote-first edit reaches this step after the endpoint succeeds. If the write fails while the mutation owns the snapshot, return `.completedWithPersistenceFailure(error)`. |
| `reset()` | Clear the publication and pagination, then persist `.unavailable`. |

If an unconfirmed mutation or reset fails while it still owns the snapshot, Continuum restores the prior publication and attempts to restore storage. If a confirmed write fails, the confirmed state stays published, including when the confirmation cleared the snapshot. Automatic loads reuse that state unless remote validation is due. Explicit local snapshot loads still read storage while the confirmed state stays published. A successful snapshot write or reset lets local loads publish again. [Mutation results](remote-mutations.md#handle-mutation-results)

Local reads and writes are serialized per bucket across suspension points. Each backing store must coordinate writes from different buckets or other callers. [Operation ordering and page rollback](operation-ordering.md#finish-persistence-in-order)
