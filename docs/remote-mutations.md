# Mutate a bucket snapshot

Give a bucket a set of named operations. Each operation takes one input, runs in the bucket's queue and returns its own output. For example, a create call can return the new post with its server-assigned ID even if another operation changes the list before the caller resumes.

## Declare the operations

Choose the complete snapshot once. Inside the set, `Mutation<Input, Output>` uses that snapshot. Use `Void` for a missing input or output. Group several arguments into an input type.

```swift
struct PostMutations: MutationSet {
  typealias Snapshot = IdentifiedArrayOf<Post>

  struct Rename: Sendable {
    let id: Post.ID
    let title: String
  }

  let create: Mutation<Draft, Post>
  let rename: Mutation<Rename, Post>
  let delete: Mutation<Post.ID, Void>
}
```

Use stored `let` properties. Avoid adding computed mutation properties in extensions. Swift's dynamic member lookup accepts any accessible key path to a matching mutation, including one the bucket owner never supplied. Ordinary properties and declarations for a different snapshot are excluded.

## Bind the operations to a bucket

Here the server assigns IDs. Creation waits for the response, while renaming and deletion update the screen immediately. The client returns a `Post` from both `create` and `rename`. The draft, post and ID are `Sendable`.

```swift
let posts = Bucket(
  IdentifiedArrayOf<Post>.self,
  local: .inMemory(initialValue: .available([])),
  remote: .snapshot { IdentifiedArrayOf(uniqueElements: try await client.posts()) },
  mutations: PostMutations(
    create: .remote { draft in
      try await client.create(draft)
    } apply: { posts, _, created in
      var posts = posts
      posts.updateOrAppend(created)
      return .update(.available(posts))
    },
    rename: .update(id: \.id) { post, input in
      post.renamed(to: input.title)
    } remote: { input in
      .updated(try await client.rename(id: input.id, title: input.title))
    },
    delete: .update { posts, id in
      var posts = posts
      posts.remove(id: id)
      return .available(posts)
    } remote: { id in
      try await client.delete(id: id)
      return .acknowledged
    }
  )
)
```

Accessing `posts.mutations.create` binds the call to this bucket. You can save that callable and invoke it later. It retains the bucket and joins its current queue when invoked. Each partition has its own queue and snapshot.

## Handle mutation results

A successful call returns `MutationResult<Output>`, a named tuple with `output` and `persistenceError`. Continuum constructs the tuple. For a remote-first call, the output is the endpoint response. For an optimistic edit, the endpoint's confirmation supplies the output. A store can normalize the published snapshot without changing what the caller receives.

```swift
let (post, saveError) = try await posts.mutations.create(draft)
if let saveError { showLocalSaveWarning(saveError) }
openPost(post.id)
```

You can also read `result.output` or `result.persistenceError` by name. Discard the result when you only need thrown failures.

```swift
let result = try await posts.mutations.rename(.init(id: post.id, title: "Draft"))
print(result.output.title)
let (_, deleteError) = try await posts.mutations.delete(post.id)
if let deleteError { showLocalSaveWarning(deleteError) }
```

| What happened | What the caller receives |
| --- | --- |
| The operation succeeded, including a skipped edit | The output and a nil persistence error. |
| The endpoint succeeded but the confirmed write failed while the operation owned the snapshot | The output and the original storage error. The confirmation stays visible. Repeating the endpoint could duplicate the action. |
| The edit, initial optimistic write or endpoint failed | The call throws. Continuum rolls back an unconfirmed edit it still owns and attempts to undo any successful optimistic write. |
| The caller cancelled | The call throws `CancellationError`. An endpoint already running may still have acted. |

A store that cancels its own confirmed write returns that error in `persistenceError`. A reset can revoke publication while a running endpoint still delivers its output. The result describes this call. It does not guarantee that the item is currently in the snapshot. Mutation errors are separate from the bucket's load error.

## Choose an optimistic output

The mutation declaration tells Swift what a successful call must return. The endpoint chooses what to publish and what to give the caller.

| Confirmation | What the bucket does | Output |
| --- | --- | --- |
| `.acknowledged` | Keep the stored optimistic edit. | `Void` only. |
| `.updated(value)` | Publish and persist the confirmed value. | The same value, or `Void` if the declaration discards it. |
| `.updated(value, returning: output)` | Publish and persist the confirmed value. | The supplied output. |

For an indexed rename, `.updated(post)` confirms the entry and returns the `Post`. For a whole-snapshot edit, the confirmed value includes availability. For example, `.updated(.available(posts))` can return `Availability<IdentifiedArrayOf<Post>>`.

Suppose a create endpoint returns both the updated list and the new post's ID. Declare the following mutation in a set with the same snapshot to display a temporary post immediately and return only the server ID.

```swift
let create: PostMutations.Mutation<Draft, Post.ID> = .update { posts, draft in
  var posts = posts
  posts.updateOrAppend(draft.temporaryPost)
  return .available(posts)
} remote: { draft in
  let response = try await client.createAndList(draft)
  return .updated(.available(response.posts), returning: response.createdID)
}
```

For this variant, declare `let create: Mutation<Draft, Post.ID>` in the set and call `let (id, saveError) = try await posts.mutations.create(draft)`. If the service returns only the created post, the [remote-first example](#bind-the-operations-to-a-bucket) can merge it with the current list.

Every successful branch of a non-`Void` mutation must supply its declared output. If an endpoint sometimes acknowledges the edit without a replacement, declare `Void` to allow both `.acknowledged` and `.updated(value)`. You can also ignore the result of a typed call without changing its declaration.

## Choose when to edit

| Declaration | Behaviour |
| --- | --- |
| `.update { snapshot, input in … }` | Publish and persist an optimistic edit. A local-only edit returns `Void`. With `remote:`, the confirmation supplies the output. |
| `.update(id: \.id)` | Edit the entry selected by the input's ID. Use `\.self` when the input is the ID. |
| `.remote { … } apply: { … }` | Run the endpoint, then combine its response with the snapshot published at that point. The response is the output. |
| `.remote { … }` | Return the endpoint's output without editing the snapshot. |
| `.noChange` | Complete a `Void` operation without calling an endpoint, publishing or writing. |

**Missing local data.** Load a custom source to publish its value before editing. An in-memory seed is available immediately. An empty collection and an available optional `nil` are editable. A missing snapshot or target entry skips the local edit. A paired endpoint still runs and can throw. Both execution orders preserve the endpoint output even when there is no local edit to publish.

**Optimistic edits.** With custom storage, Continuum reads the stored value for rollback, publishes the edit and adopts the local write result before calling `remote:`. Entry confirmations apply to the stored collection, preserving changes the store made to other entries. For a whole snapshot, pass its availability to `.updated`.

**Remote-first edits.** The synchronous `apply:` closure receives the current snapshot or entry, the original input and the full endpoint response, in that order. The input is available even when the endpoint returns `Void`. For example, to wait for deletion to succeed before removing the post, use this declaration in place of the optimistic `delete` above.

```swift
let delete: PostMutations.Mutation<Post.ID, Void> = .remote { id in
  try await client.delete(id: id)
} apply: { posts, id, _ in
  var posts = posts
  posts.remove(id: id)
  return .update(.available(posts))
}
```

The edit can return `.noChange` to skip publication and storage. Return `.update(.available(snapshot))` for a whole snapshot. With `.remote(id: \.id)`, return `.update(entry)` to replace the matching entry. When the caller only needs the ID, read `result.output.id`. When the edit also needs only the ID, declare `Mutation<Draft, Post.ID>` and return the ID directly from the endpoint closure.

**Indexed edits.** A changed ID keeps the edited entry's position. If the destination ID already exists, that entry keeps its position and takes the replacement value. Continuum removes the old ID. To change several entries together, return a single edited collection. Separate calls have independent results and rollback points.

**Clearing a snapshot.** A whole-snapshot edit can return `.unavailable` to clear the snapshot, load error, validation time and page cursor. A rollback or server replacement restores the prior metadata. Edits do not renew [freshness](loading.md#refresh-stale-snapshots).

Endpoint-only calls and skipped edits leave active reads running. If a refresh must start after the endpoint, let any prior fetch finish before requesting `.remote`. Otherwise the refresh can join that fetch.

## Annotate a typed bucket

Use `any Mutating<PostMutations>` for a caller that only submits edits. [Combine capabilities](loading.md#combine-capabilities) when the caller also needs observation, explicit loading or pagination.

```swift
@MainActor
protocol FeedRepository {
  var posts: any Source<IdentifiedArrayOf<Post>> & Mutating<PostMutations> & Paginating { get }
}
```

Omitting `mutations:` infers `Never` for the second argument of `Bucket<Snapshot, Operations, Loading>` and removes the mutation capability. For tests, provide the same set with simple endpoint closures. For example, `create: .remote { _ in samplePost }` returns the fixture post without inserting it. Supply an `apply:` closure when the test also needs to observe a change.

See [operation ordering](operation-ordering.md) and [persistence](persistence.md#know-when-writes-happen).
