# Mutate a bucket snapshot

## Choose a plan

| Plan | Local input | When the local input is missing |
| --- | --- | --- |
| `.update` | Published snapshot | Skip `edit`. Run the paired `remote:` if supplied. |
| `.update(id:)` | Entry in the published snapshot | Skip `edit`. Run the paired `remote:` if supplied. |
| `.remote { … } apply: { … }` | Published snapshot or entry after the endpoint returns | Run the endpoint and skip `apply:`. |
| `.remote { … }` | None | Run the endpoint. |
| `.noChange` | None | Complete without calling an endpoint, writing, or superseding active reads. |

When an edit is skipped, a supplied `remote:` still throws on failure. A successful response, including `.updated(value)`, is discarded and the plan returns `.completed`.

Endpoint-only actions and skipped edits leave active reads running. If the bucket has a remote source, call `load(using: .remote)` after an action that changes server data to fetch a fresh snapshot.

Load a custom source to publish its snapshot before editing it. In-memory seeds publish at construction. Both an empty collection and an available `nil` payload are editable. A whole-snapshot edit returns `.available(snapshot)` to publish a snapshot or `.unavailable` to clear it.

A clear also clears the bucket's load error. Rolling back an optimistic clear restores the prior snapshot and its error. A server-confirmed replacement after an optimistic clear restores the earlier load error and page cursor.

## Declare a typed handler

A `Mutate` handler maps an operation to a `MutationPlan` at the front of the mutation queue. The handler is synchronous and nonthrowing. Put asynchronous or throwing work in the plan's closures.

```swift
enum PostEdit: Sendable {
  case rename(Post.ID, title: String)
}

let posts = Bucket(
  IndexedKey<Post.ID, Post>("posts"),
  remote: RemoteSource { try await client.posts() },
  mutate: Mutate { (edit: PostEdit) in
    switch edit {
    case let .rename(id, title):
      return .update(id: id) { post in
        post.renamed(to: title)
      } remote: {
        .updated(try await client.renamePost(id: id, title: title))
      }
    }
  }
)

try await posts.load()
try await posts.mutate(.rename(postID, title: "Draft"))
```

When an edit runs, Continuum publishes and stores it before calling `remote:`. An edit or storage failure throws before the endpoint starts. Return `.acknowledged` to keep the optimistic write or `.updated(value)` to publish the confirmed value and attempt a second write. For whole-snapshot edits, pass the snapshot's availability to `.updated`.

An indexed edit that assigns a new ID keeps the edited entry's position. If the destination ID already exists, that entry keeps its position and takes the replacement value, and Continuum removes the old ID. The same rules apply to remote-first edits.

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

`apply:` runs synchronously after a successful endpoint. It receives the snapshot or entry published at that point and the response. Return `.update(value)` for an indexed entry. For a whole snapshot, return `.update(.available(snapshot))` to store the result or `.update(.unavailable)` to clear it. Use `.noChange` to skip the write. The endpoint can return any response type, including `Void`.

## Annotate a typed bucket

| Snapshot | Standalone | Partitioned |
| --- | --- | --- |
| Single value | `MutableValueBucket<Value, Operation, Remote>` | `PartitionedMutableValueBucket<Partition, Value, Operation, Remote>` |
| Indexed by `Identifiable.id` | `MutableIdentifiedBucket<Value, Operation, Remote>` | `PartitionedMutableIdentifiedBucket<Partition, Value, Operation, Remote>` |
| Custom index | `MutableIndexedBucket<ID, Value, Operation, Remote>` | `PartitionedMutableIndexedBucket<Partition, ID, Value, Operation, Remote>` |

For a custom key space, spell the types `Bucket<Space, Operation, Remote>` and `PartitionedBucket<Partition, Space, Operation, Remote>`. [Remote kinds](loading.md#configure-sources)

## Supply a mutation closure at the call site

A bucket without a typed handler accepts a closure through the same method.

```swift
try await favorites.mutate { mutation in
  try await mutation.update { posts in
    .available(posts.filter { $0.id != postID })
  }
}
```

Use the mutation handle during its invocation and await edits sequentially. Rollback returns to the last acknowledged or confirmed edit in the handler, or to the snapshot before the first edit.

## Handle mutation results

`mutate(_:)` returns `MutationResult`. A successful operation returns `.completed`, including a skipped edit or an endpoint-only action. Continuum publishes confirmed edits before writing them locally. If that write fails while the mutation owns the snapshot, the confirmed value stays visible and the call returns `.completedWithPersistenceFailure(error)`.

```swift
let result = try await posts.mutate(.rename(postID, title: "Draft"))
if case .completedWithPersistenceFailure(let error) = result {
  showLocalSaveWarning(error)
}
```

Failures before confirmation throw. While the mutation owns the snapshot, Continuum rolls back unconfirmed edits and attempts to restore storage. Read mutation failures from the call result. [Loading state](loading.md#read-loading-state) · [Operation ordering](operation-ordering.md) · [Persistence](persistence.md)
