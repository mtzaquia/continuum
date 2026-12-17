# Persist snapshots locally

The local source determines the committed snapshot. For a remote-backed bucket, the remote supplies new data and any page cursors. The bucket publishes the result of the local write. For example, if the store sorts a page, the next page builds on that sorted collection.

If the database itself supplies pages, use a [local page query](pagination.md#read-pages-from-a-database). Its in-memory window never writes back to the database automatically.

Omit `local:` to use each bucket’s published snapshot as its in-memory store. For custom storage, use `local: .read { … } write: { … }`. Swift infers the write argument from the remote. A snapshot store receives `LocalWrite<Snapshot>`. A [paginated store](pagination.md#store-pages-yourself) receives `PaginatedLocalWrite<Snapshot>`. For nested pagination in memory, select the collection with `.inMemory(appending:)`.

`LocalSource.inMemory(initialValue: .available(value))` publishes the seed at construction. An omitted seed leaves the bucket unavailable. Reset clears the seed along with later writes.

Use `load(using: .local)` after another writer changes the store. A fresh `load()` reuses the publication without invoking your read closure. [Load policies](loading.md#select-a-load-policy)

## Return the stored snapshot

Use these rules inside `write:`. The first two cases apply to both `LocalWrite` and `PaginatedLocalWrite`. Only a paginated remote sends the page cases.

| Request | Action | Return |
| --- | --- | --- |
| `.replace(value)` | Store the complete value, or remove it for `.unavailable`. | The committed value with the requested availability. |
| `.reset` | Retain or discard data according to the store’s policy. | `.unavailable` in either case. |
| `.initialPage(page)` | Apply page one, including on refresh. | The complete available snapshot. |
| `.nextPage(page)` | Merge the incoming page using the store’s rules. | The complete available snapshot. |

Make every write atomic. If `write:` throws, including on cancellation, the previous snapshot must still be stored. After committing, return the stored result even if cancellation arrives. For a database that transforms its input, perform the write and read back the result in the same transaction. Continuum uses this result directly without issuing a second read.

```swift
let posts = Bucket(
  IdentifiedArrayOf<Post>.self,
  local: .read {
    if let posts = try await database.posts() {
      return .available(IdentifiedArrayOf(uniqueElements: posts))
    }
    return .unavailable
  } write: { request in
    switch request {
    case .replace(.available(let posts)):
      let stored = try await database.replaceAndFetchPosts(posts.elements)
      return .available(IdentifiedArrayOf(uniqueElements: stored))
    case .reset:
      // Keep the database rows for the next read.
      return .unavailable
    case .replace(.unavailable):
      try await database.clearPosts()
      return .unavailable
    }
  },
  remote: .snapshot { IdentifiedArrayOf(uniqueElements: try await client.posts()) }
)
```

A cache might evict its data on reset. If it saves a replacement unchanged, return the supplied availability after saving.

```swift
let local = LocalSource<IdentifiedArrayOf<Post>>.read {
  try await cache.load()
} write: { request in
  let snapshot: Availability<IdentifiedArrayOf<Post>> = switch request {
  case .reset: .unavailable
  case .replace(let value): value
  }
  try await cache.save(snapshot)
  return snapshot
}
```

Use `.unavailable` for absence and `.available([])` for a stored empty collection, including when a filter removes every item. With an optional payload, `.available(nil)` is a stored value. Return the same availability that `.replace` requested. A `.reset` must return `.unavailable` even when the next read will find retained data. A mismatch raises `ContinuumError.inconsistentStoredAvailability`. Use the same [ID key path](loading.md#read-indexed-items) when reading and returning an identified collection.

## Know when writes happen

In memory, publishing a snapshot completes the write. The following order applies to custom stores.

| Operation | Order |
| --- | --- |
| Whole-snapshot remote | Persist the complete snapshot, then publish the write result. |
| Paginated remote | Send `.initialPage` or `.nextPage` and publish the complete stored snapshot with the new cursor. |
| `.remote` mutation | After endpoint success, fetch a fresh snapshot and write it as a full load. A failed write keeps the old snapshot, sets `bucket.error` and preserves the endpoint output. |
| Optimistic edit | Read the previous stored value for rollback, publish the edit, then adopt the write result before calling the endpoint. A failed write throws before the endpoint starts. |
| Mutation acknowledgment | Keep the stored result of the optimistic edit. |
| Confirmation of an optimistic edit | Show the server confirmation while writing it, then adopt the stored result. If the write fails while the mutation owns the snapshot, return the output and the original error in `result.persistenceError`. |
| `reset()` | Clear the publication and pagination, restore any persisted unconfirmed edit to its previous value, then send `.reset`. |

If an optimistic write fails, the store must still contain the previous value. Continuum restores the prior publication. A previously successful write may still need undoing. For example, if the endpoint rejects a persisted optimistic edit, Continuum attempts to restore the earlier stored snapshot.

If a confirmed write fails, the confirmed state stays published, including when the confirmation cleared the snapshot. Automatic loads reuse that state unless remote validation is due. Explicit local snapshot loads still read storage while the confirmed state stays published. A successful snapshot write or reset lets local loads publish again. [Mutation results](remote-mutations.md#handle-mutation-results)

When a mutation already displays the stored result, Continuum skips a second observation notification if the snapshots compare equal. For values without `Equatable` conformance, observers may receive the stored result as another update.

A page must merge into a store that includes any confirmed edit. If the confirmation is still unsaved, `loadNext()` fetches the page and retries the full `.replace` before passing the store `.nextPage`. If the replacement fails, the confirmed edit stays visible. If only the page write fails, the bucket keeps the replacement returned by the store. Both failures retain the cursor for retry.

## Commit ordering

Suppose the bucket displays 9 and a refresh starts writing 1. A second forced refresh waits for the first write to finish and publish 1. If the second refresh fails, the bucket keeps 1 and reports the failure. Reopening the same store also gives 1.

The commit starts when the bucket reserves a write in its local I/O queue. Later operations that would supersede it wait for the outcome. A forced refresh still skips local reads. The store is responsible for making its writes atomic and coordinating other buckets or external writers. [Operation ordering and cancellation](operation-ordering.md#finish-persistence-in-order)
