# Mutate a bucket snapshot

Declare a `Mutate` handler beside the bucket's sources. It receives the operation accepted by `mutate(_:)` and returns one `MutationPlan`. The handler is synchronous and nonthrowing. Put asynchronous or throwing work in the plan's closures. The bucket creates and executes the plan at the front of its mutation queue.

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

An edit requires an established snapshot, including a loaded empty collection. An entry edit also requires that ID to be present. On a miss, the paired endpoint can still run, while publication and persistence for that edit are skipped. Return `.remote { … }` for a service action that only runs the endpoint. Return `.noChange` to complete the operation without calling an endpoint, changing the snapshot, writing to storage, or superseding active reads.

## Apply a remote response

Use `.remote { … } apply: { … }` to run a service action first and edit the snapshot after it succeeds. For an indexed edit, pass the target ID to `.remote(id:)`.

```swift
Mutate { (edit: PostEdit) in
  switch edit {
  case let .rename(id, title):
    return .remote(id: id) {
      try await client.renamePost(id: id, title: title)
    } apply: { _, confirmedPost in
      .update(confirmedPost)
    }
  }
}
```

`apply:` receives the current snapshot or indexed entry first and the server response second. It runs synchronously after a successful response while the mutation owns the snapshot. Return `.update(value)` to publish and persist an edit or `.noChange` to keep the current value without publishing or writing it. A whole-snapshot edit can return `.update(nil)` to clear availability and storage.

An unavailable snapshot or missing entry skips the local edit. A remote error throws to the caller before any local edit. If writing the confirmed value fails, the call returns the persistence failure with the confirmed value still visible. [Mutation results](#handle-mutation-results)

The remote closure can return a response type that differs from the local model. For an endpoint returning `Void`, use the original request in the local transform, such as `apply: { post, _ in .update(post.renamed(to: title)) }`.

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

`mutate(_:)` returns `MutationResult`. Most operations return `.completed`, including endpoint-only actions. The bucket publishes a confirmed edit once, before writing it locally. This applies to `.updated(value)` and to remote-first plans with an `apply:` closure. If the confirmed write fails while the mutation owns the snapshot, the value stays visible and the call returns `.completedWithPersistenceFailure(error)` with the original storage error.

```swift
let result = try await posts.mutate(.rename(postID, title: "Draft"))
if case .completedWithPersistenceFailure(let error) = result {
  showLocalSaveWarning(error)
}
```

The result is discardable. Handle failures before confirmation at the throwing call. Continuum restores unconfirmed edits in memory and attempts to restore persistence while the mutation owns the snapshot. A server request can have side effects even if its outcome is unknown. The bucket's `loadError` retains any previous load failure. [Operation ordering](operation-ordering.md) · [Persistence](persistence.md)
