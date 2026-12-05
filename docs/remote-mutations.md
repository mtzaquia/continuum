# Mutate a bucket snapshot

Declare a `Mutate` handler beside the bucket's sources. It receives the operation accepted by `mutate(_:)` and returns one `MutationPlan`. The bucket runs the handler and executes the returned plan at the front of its mutation queue.

```swift
enum PostEdit: Sendable {
  case rename(Post.ID, title: String)
}

let posts = Bucket(IndexedKey<Post.ID, Post>("posts")) {
  RemoteSource { try await client.posts() }
  Mutate { (edit: PostEdit) in
    switch edit {
    case let .rename(id, title):
      return .update(id: id) { post in
        post.renamed(to: title)
      } remote: {
        .updated(try await client.renamePost(id: id, title: title))
      }
    }
  }
}

try await posts.load()
try await posts.mutate(.rename(postID, title: "Draft"))
```

`.update(id:)` edits an indexed entry. `.update` edits the complete snapshot and can change several entries together. The bucket publishes the optimistic edit and writes it to writable local sources before starting `remote:`. If that write fails, the mutation throws, rolls back the edit, and skips the endpoint.

Return `.acknowledged` to keep the already-written optimistic snapshot without a second write. Return `.updated(value)` to publish the server's entry or snapshot and attempt a second write. A server entry can change the edited entry's ID. Omit `remote:` for a local edit.

An edit requires an established snapshot, including a loaded empty collection. An entry edit also requires that ID to be present. On a miss, the paired endpoint can still run, while publication and persistence for that edit are skipped. Return `.remote { … }` for a service action that only runs the endpoint.

The two-argument `Mutate` initializer that passes a live `Mutation` handle is deprecated. To migrate a typed handler, remove the handle parameter and return `.update`, `.update(id:)`, or `.remote` for each operation. The `bucket.mutate(operation)` call stays the same.

## Annotate a typed bucket

| Snapshot | Standalone | Partitioned |
| --- | --- | --- |
| Single value | `MutableValueBucket<Value, Operation>` | `PartitionedMutableValueBucket<Partition, Value, Operation>` |
| Indexed by `Identifiable.id` | `MutableIdentifiedBucket<Value, Operation>` | `PartitionedMutableIdentifiedBucket<Partition, Value, Operation>` |
| Custom index | `MutableIndexedBucket<ID, Value, Operation>` | `PartitionedMutableIndexedBucket<Partition, ID, Value, Operation>` |

For a custom key space, spell the types `Bucket<Space, Operation>` and `PartitionedBucket<Partition, Space, Operation>`.

## Supply a mutation closure at the call site

A bucket without a typed handler accepts a closure through the same method.

```swift
try await favorites.mutate { mutation in
  try await mutation.update { posts in
    posts.filter { $0.id != postID }
  }
}
```

Return `nil` from the snapshot edit to clear availability. Return `[]` to keep an established empty collection. Use the mutation handle only during its invocation and await edits sequentially. If a later edit fails, rollback preserves the most recent snapshot that the server acknowledged or confirmed.

## Handle mutation results

`mutate(_:)` returns `MutationResult`. Most operations return `.completed`, including endpoint-only actions. When the server returns `.updated(value)`, the bucket publishes that response once, before writing it locally. If the second write fails while the mutation owns the snapshot, the confirmed value stays visible and the call returns `.completedWithPersistenceFailure(error)` with the original storage error.

```swift
let result = try await posts.mutate(.rename(postID, title: "Draft"))
if case .completedWithPersistenceFailure(let error) = result {
  showLocalSaveWarning(error)
}
```

The result is discardable. Handle failures before confirmation at the throwing call. Continuum restores unconfirmed edits in memory and attempts to restore persistence while the mutation owns the snapshot. A server request can have side effects even if its outcome is unknown. The bucket's `loadError` retains any previous load failure. [Operation ordering](operation-ordering.md) · [Persistence](persistence.md)
