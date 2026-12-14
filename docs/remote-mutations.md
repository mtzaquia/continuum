# Mutate a bucket snapshot

Use a typed operation to describe the change. The bucket serializes mutations and runs one plan per operation. Choose `.update` for an optimistic edit, `.remote` to wait for a service response first, or `.noChange` to skip work.

## Declare a typed handler

Pass a synchronous, nonthrowing closure to `mutate:` when creating a bucket. Call `bucket.mutate(operation)` to submit a typed operation. When it reaches the front of the queue, the bucket calls the handler once and executes the single `MutationPlan` it returns. Put asynchronous or throwing work in the plan's closures.

```swift
enum PostEdit: Sendable {
  case rename(Post.ID, title: String)
}

let posts = Bucket(
  IdentifiedArrayOf<Post>.self,
  remote: .snapshot { IdentifiedArrayOf(uniqueElements: try await client.posts()) },
  mutate: { (edit: PostEdit) in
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

await posts.load()
if posts[postID].isAvailable {
  try await posts.mutate(.rename(postID, title: "Draft"))
}
```

An optimistic edit uses the published value. With custom storage, Continuum first reads the stored value for rollback. It then publishes the edit and adopts the local write result before calling `remote:`. An edit or storage failure throws before the endpoint starts. Return `.acknowledged` to keep the stored result or `.updated(value)` to publish the confirmed value and attempt a second write. Entry confirmations apply to the stored collection, preserving any changes the store made to other members. For whole-snapshot edits, pass the snapshot's availability to `.updated`.

An indexed edit that assigns a new ID keeps the edited entry's position. If the destination ID already exists, that entry keeps its position and takes the replacement value, and Continuum removes the old ID. The same rules apply to remote-first edits.

## Choose a plan

| Plan | Local input | When the local input is missing |
| --- | --- | --- |
| `.update` | Published snapshot | Skip `edit`. Run the paired `remote:` if supplied. |
| `.update(id:)` | Entry in the published snapshot | Skip `edit`. Run the paired `remote:` if supplied. |
| `.remote { … } apply: { … }` | Published snapshot or entry after the endpoint returns | Run the endpoint and skip `apply:`. |
| `.remote { … }` | None | Run the endpoint. |
| `.noChange` | None | Complete without calling an endpoint, writing, or superseding active reads. |

When an edit is skipped, a supplied `remote:` still throws on failure. A successful response, including `.updated(value)`, is discarded and the plan returns `.completed`.

Endpoint-only actions and skipped edits leave active reads running. If an action changes server data and you need a request that starts after the action, let any earlier snapshot fetch finish before calling `load(using: .remote)`. Otherwise the call can join that fetch. [Overlapping operations](operation-ordering.md#choose-which-work-to-share)

Load a custom source to publish its snapshot before editing it. In-memory seeds publish at construction. Both an empty collection and an available `nil` payload are editable. A whole-snapshot edit returns `.available(snapshot)` to publish a snapshot or `.unavailable` to clear it.

Clearing a snapshot also clears the load error, remote validation time and page cursor. If an optimistic clear rolls back, the bucket restores all three along with the prior snapshot. If the server supplies a replacement, the bucket restores the same metadata alongside the new value. The original [freshness interval](loading.md#refresh-stale-snapshots) keeps running throughout the edit.

## Edit an indexed collection

The edit receives the same snapshot type as the sources, observation and composition inputs. For indexed posts, that type is `IdentifiedArrayOf<Post>`.

```swift
let favorites = Bucket(
  IdentifiedArrayOf<Post>.self,
  local: .inMemory(initialValue: .available([])),
  mutate: { (post: Post) in
    .update { items in
      var items = items
      items.updateOrAppend(post)
      return .available(items)
    }
  }
)

try await favorites.mutate(post)
```

To remove an entry, call `items.remove(id: postID)` on the editable copy. For a replacement array returned by a service, use `IdentifiedArray(posts, id: \Post.id, uniquingIDsWith: { _, latest in latest })` to keep the last value for each ID. Use `update(id:)` when the edit itself changes an ID.

## Apply a remote response

Use `.remote { … } apply: { … }` to run a service action first and edit the snapshot after it succeeds. For an indexed edit, pass the target ID to `.remote(id:)`.

```swift
let rename: @MainActor @Sendable (PostEdit) -> MutationPlan<IdentifiedArray<Post.ID, Post>> = { edit in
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

Accept `any Mutating<PostEdit>` when a caller only submits edits. A repository can [combine capabilities](loading.md#combine-capabilities) to expose the same operations on buckets with different storage.

```swift
typealias Posts = IdentifiedArrayOf<Post>

@MainActor
protocol FeedRepository {
  var posts: any Source<Posts> & Mutating<PostEdit> & Paginating & RemoteLoading { get }
  var drafts: any Source<Posts> & Mutating<PostEdit> { get }
}
```

Declare each property with the protocol's exact type or return the bucket from a computed property. For concrete storage, use `Bucket<Snapshot, Operation, Loading>`. A standalone handler returns `MutationPlan<Snapshot>`. For a custom ID, use `IdentifiedArray<ID, Post>` as the snapshot.

Omitting `mutate:` infers `Never` for `Operation`, so callers cannot submit edits. The bucket’s [source configuration](loading.md#configure-sources) independently determines which loading operations it exposes.

## Group changes into one edit

To change several entries together, make all the changes in one `.update` closure and return one collection. For independent changes, submit separate operations. Each operation has its own result and rollback point. A failed operation leaves an earlier acknowledged edit intact.

## Handle mutation results

`mutate(_:)` returns `MutationResult`. A successful operation returns `.completed`, including a skipped edit or an endpoint-only action. Continuum publishes confirmed edits before writing them locally. If that write fails while the mutation owns the snapshot, the confirmed value stays visible and the call returns `.completedWithPersistenceFailure(error)`.

```swift
let result = try await posts.mutate(.rename(postID, title: "Draft"))
if case .completedWithPersistenceFailure(let error) = result {
  showLocalSaveWarning(error)
}
```

For example, if the service accepted the rename and the database write failed, the user still sees the confirmed name. Treat this as a storage problem. Repeating the mutation could submit the action twice. The bucket keeps its snapshot load error separate.

A store that cancels its own write after confirmation reports `.completedWithPersistenceFailure` too. Cancelling the calling task still throws `CancellationError`. [Continuing pagination after a failed write](persistence.md#know-when-writes-happen)

Failures before confirmation throw. While the mutation owns the snapshot, Continuum rolls back unconfirmed edits and attempts to undo any successful optimistic write. Read mutation failures from the call result. [Loading state](loading.md#read-loading-state) · [Operation ordering](operation-ordering.md) · [Persistence](persistence.md)
