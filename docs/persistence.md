# Persist snapshots locally

The local source determines the committed snapshot. A remote source supplies new data and, for paginated loads, the cursors. The bucket publishes the result of the local write. For example, if the store sorts a page, the next page builds on that sorted collection.

Omit `local:` to use each bucket’s published snapshot as its in-memory store. Use `LocalSource { … } persist: { … }` for custom snapshot storage and [`LocalSource.paginated`](pagination.md#store-pages-yourself) for paginated remotes. For nested pagination in memory, select the collection with `.inMemory(appending:)`.

`LocalSource.inMemory(initialValue: .available(value))` publishes the seed at construction. An omitted seed leaves the bucket unavailable. Reset clears the seed along with later writes.

Use `load(using: .local)` after another writer changes the store. A fresh `load()` reuses the publication without invoking your read closure. [Load policies](loading.md#select-a-load-policy)

## Return the stored snapshot

When a store transforms its input, return the value that a subsequent read would produce. If the database supports it, write and retrieve the result in one transaction. Continuum uses this result directly without issuing a second read.

```swift
let posts = Bucket(
  IdentifiedArrayOf<Post>.self,
  local: LocalSource {
    if let posts = try await database.posts() {
      return .available(IdentifiedArrayOf(uniqueElements: posts))
    }
    return .unavailable
  } persist: { snapshot in
    switch snapshot {
    case .available(let posts):
      let stored = try await database.replaceAndFetchPosts(posts.elements)
      return .available(IdentifiedArrayOf(uniqueElements: stored))
    case .unavailable:
      try await database.clearPosts()
      return .unavailable
    }
  },
  remote: RemoteSource { IdentifiedArrayOf(uniqueElements: try await client.posts()) }
)
```

Every `persist:` closure returns the committed snapshot. If the store saves its input unchanged, return the input after the write succeeds.

```swift
let local = LocalSource<IdentifiedArrayOf<Post>> {
  try await cache.load()
} persist: { snapshot in
  try await cache.save(snapshot)
  return snapshot
}
```

Use `.unavailable` for absence and `.available([])` for a stored empty collection, including when a filter removes every item. With an optional payload, `.available(nil)` is a stored value. A replacement must return an available snapshot and a clear must return `.unavailable`. A mismatch raises `ContinuumError.inconsistentStoredAvailability`. Use the same [ID key path](loading.md#read-indexed-items) when reading and returning an identified collection.

## Know when writes happen

In memory, publishing a snapshot completes the write. The following order applies to custom stores.

| Operation | Order |
| --- | --- |
| Whole-snapshot remote | Persist the complete snapshot, then publish the write result. |
| Paginated remote | Send `.initialPage` or `.nextPage` and publish the complete stored snapshot with the new cursor. |
| Optimistic edit | Show the edit immediately, then adopt the stored result before calling the endpoint. A failed write throws before the endpoint starts. |
| Mutation acknowledgment | Keep the stored result of the optimistic edit. |
| Confirmed mutation edit | Show the server confirmation while writing it, then adopt the stored result. If the write fails while the mutation owns the snapshot, return `.completedWithPersistenceFailure(error)`. |
| `reset()` | Clear the publication and pagination, then persist `.unavailable` or `.clear` for paginated storage. |

If an unconfirmed mutation or reset fails while it still owns the snapshot, Continuum restores the prior publication and attempts to restore storage. If a confirmed write fails, the confirmed state stays published, including when the confirmation cleared the snapshot. Automatic loads reuse that state unless remote validation is due. Explicit local snapshot loads still read storage while the confirmed state stays published. A successful snapshot write or reset lets local loads publish again. [Mutation results](remote-mutations.md#handle-mutation-results)

When a mutation already displays the stored result, Continuum skips a second observation notification if the snapshots compare equal. For values without `Equatable` conformance, observers may receive the stored result as another update.

## Commit ordering

Suppose the bucket displays 9 and a refresh starts writing 1. A second forced refresh waits for the first write to finish and publish 1. If the second refresh fails, the bucket keeps 1 and reports the failure. Reopening the same store also gives 1.

The commit starts when the bucket reserves a write in its local I/O queue. Later operations that would supersede it wait for the outcome. A forced refresh still skips local reads. The store is responsible for making its writes atomic and coordinating other buckets or external writers. [Operation ordering and page rollback](operation-ordering.md#finish-persistence-in-order)
