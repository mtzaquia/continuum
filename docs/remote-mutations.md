# Mutate a bucket snapshot

Give a bucket a set of named operations. Each operation takes one input, runs in the bucket's queue and returns its own output. For example, a create call can return the new post ID even if another operation changes the list before the caller resumes.

## Declare the operations

Choose the complete snapshot once. Inside the set, `Mutation<Input, Output>` uses that snapshot. Use `Void` for a missing input or output. Group several arguments into an input type.

```swift
struct PostMutations: MutationSet {
  typealias Snapshot = IdentifiedArrayOf<Post>

  struct Rename: Sendable {
    let id: Post.ID
    let title: String
  }

  let create: Mutation<Draft, Post.ID>
  let rename: Mutation<Rename, Void>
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
    create: .remote(returning: \.id) { draft in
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

A successful call returns `MutationResult<Output>`, a named tuple with `output` and `persistenceError`. Continuum constructs the tuple. The endpoint just returns its response.

```swift
let (id, saveError) = try await posts.mutations.create(draft)
if let saveError { showLocalSaveWarning(saveError) }
openPost(id)
```

You can also read `result.output` or `result.persistenceError` by name. Discard the result when you only need thrown failures.

```swift
try await posts.mutations.rename(.init(id: id, title: "Draft"))
let (_, deleteError) = try await posts.mutations.delete(id)
if let deleteError { showLocalSaveWarning(deleteError) }
```

| What happened | What the caller receives |
| --- | --- |
| The operation succeeded, including a skipped edit | The output and a nil persistence error. |
| The endpoint succeeded but the confirmed write failed while the operation owned the snapshot | The output and the original storage error. The confirmation stays visible. Repeating the endpoint could duplicate the action. |
| The edit, initial optimistic write or endpoint failed | The call throws. Continuum rolls back an unconfirmed edit it still owns and attempts to undo any successful optimistic write. |
| The caller cancelled | The call throws `CancellationError`. An endpoint already running may still have acted. |

A store that cancels its own confirmed write returns that error in `persistenceError`. A reset can revoke publication while a running endpoint still delivers its output. The result describes this call. It does not guarantee that the item is currently in the snapshot. Mutation errors are separate from the bucket's load error.

## Choose when to edit

| Declaration | Behaviour |
| --- | --- |
| `.update { snapshot, input in … }` | Publish and persist an optimistic edit. Optionally run `remote:` afterward. The output is `Void`. |
| `.update(id: \.id)` | Edit the entry selected by the input's ID. Use `\.self` when the input is the ID. |
| `.remote { … } apply: { … }` | Run the endpoint, then combine its response with the snapshot published at that point. The response is the output. |
| `.remote(returning: \.id) { … } apply: { … }` | Give the caller just the ID and pass the full response to the edit. |
| `.remote { … }` | Return the endpoint's output without editing the snapshot. |
| `.noChange` | Complete a `Void` operation without calling an endpoint, publishing or writing. |

**Missing local data.** Load a custom source to publish its value before editing. An in-memory seed is available immediately. An empty collection and an available optional `nil` are editable. A missing snapshot or target entry skips the local edit. A paired endpoint still runs and can throw. A remote-first call still returns its output. An optimistic call ignores any replacement on that path.

**Optimistic edits.** With custom storage, Continuum reads the stored value for rollback, publishes the edit and adopts the local write result before calling `remote:`. Return `.acknowledged` to keep that result or `.updated(value)` to publish a confirmation and attempt a second write. Entry confirmations apply to the stored collection, preserving changes the store made to other entries. For a whole snapshot, pass its availability to `.updated`.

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

The edit can return `.noChange` to skip publication and storage. Return `.update(.available(snapshot))` for a whole snapshot. With `.remote(id: \.id)`, return `.update(entry)` to replace the matching entry. Both forms can project an output with `returning:`.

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

Omitting `mutations:` infers `Never` for the second argument of `Bucket<Snapshot, Operations, Loading>` and removes the mutation capability. For tests, provide the same set with simple endpoint closures. For example, `create: .remote { _ in 42 }` returns an integer ID without inserting a post. Supply an `apply:` closure when the test also needs to observe a change.

See [operation ordering](operation-ordering.md) and [persistence](persistence.md#know-when-writes-happen).
