# Mutate a bucket snapshot

Give a bucket a set of named operations. Each operation takes one input, runs in the bucket's queue and returns its own output. For example, a create call can return the new post with its server-assigned ID even if another operation changes the list before the caller resumes.

## Declare the operations

Choose the set by what the operations need. Swift checks the requirement when you construct the bucket.

| Operations in the set | Declare | Compatible buckets |
| --- | --- | --- |
| Local `.update`, indexed local edits or `.noChange` | `MutationSet` | Any bucket with the matching snapshot, including a local database feed. |
| Any `.remote` or optimistic `.update` with `remote:` | `RemoteMutationSet` | A bucket with a remote snapshot or remote page provider. The same set can include local edits. |

Declare the complete snapshot once. Inside the set, `Mutation<Input, Output>` uses that snapshot. Use `Void` for a missing input or output. Group several arguments into an input type.

```swift
struct PostMutations: RemoteMutationSet {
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

Use stored `let` properties. Lookup reads the declaration in the caller's isolation context, so a computed getter can run off the main actor. Swift's dynamic member lookup accepts any accessible key path to a matching mutation, including one added in an extension. Ordinary properties and declarations for a different set are excluded.

Choose names distinct from bucket members such as `load`, `reset`, `value` and `loadNext`. See [Resolve name collisions](#resolve-name-collisions) for generated operations that share a name with a bucket member.

## Bind the operations to a bucket

Here the server assigns IDs. Creation waits for the server and reloads the list. Renaming and deletion update the screen immediately. The client returns a `Post` from both `create` and `rename`. The draft, post and ID are `Sendable`.

```swift
let posts = Bucket(
  IdentifiedArrayOf<Post>.self,
  remote: .snapshot { IdentifiedArrayOf(uniqueElements: try await client.posts()) },
  mutations: PostMutations(
    create: .remote { draft in
      try await client.create(draft)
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

Call `try await posts.create(draft)` to submit the edit. You can also save `let create = posts.create` and call `try await create(draft)` later. The saved `BoundMutation<Draft, Post>` retains the bucket and joins its current queue when invoked. Each partition has its own queue and snapshot.

In this checkout, `.remote` and the `remote:` closure of either `.update` overload [run off the main actor](loading.md#run-source-callbacks-off-the-main-actor). The synchronous edit still runs on the main actor. While the endpoint is suspended, the next mutation on that bucket waits for confirmation, rollback or refresh to finish.

Use [`mapInput` and `mapOutput`](mapping.md#adapt-a-mutation) to convert arguments and results for a domain model. The same adapters work on calls obtained from a mapped bucket. Both transforms run on the main actor.

### Bind a call outside the main actor

In this checkout, a task holding a bucket, a mapped bucket or `any Mutating<PostMutations>` can save a call synchronously. Accessing `posts.create` reads the declaration without starting work. Invoking it enters the bucket's queue on the main actor.

```swift
nonisolated func bindCreate(_ posts: any Mutating<PostMutations>) -> BoundMutation<Draft, Post> {
  posts.create
}
```

The returned call is `Sendable`. After `let create = bindCreate(posts)`, use `try await create(draft)` from any task. Reading the bucket's snapshot still requires the main actor. In [3.0.0-beta.8](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.8/docs/remote-mutations.md#bind-the-operations-to-a-bucket), bind on the main actor or use `await` to obtain the call from another actor.

## Handle mutation results

A call to a `Mutation<Input, Output>` returns `Output` directly. For example, a create operation can return a `Post`, a rename can return its ID and a delete can return `Void`. The endpoint determines the output even when the local store normalizes the published snapshot.

### Run an endpoint and refresh

Use `.remote` when the server decides what the list should contain. For example, the server might assign an ID, sort the list and move the new post to another page. Open the post using the response directly.

```swift
let post = try await posts.create(draft)
openPost(post.id)
```

If the endpoint throws, the call throws and skips the refresh. On success, Continuum [marks the bucket stale](loading.md#mark-a-bucket-stale) and starts a new remote load even if the bucket was empty or already loading. A feed starts at page one. The call waits for that load and its local write before the next queued mutation runs.

Observe `posts.isLoading` for the refresh phase. The endpoint alone does not set it. A successful refresh clears the previous load error.

If the refresh or its write fails, the bucket keeps its previous snapshot and cursor and publishes the load failure through `posts.error`. The call still returns the created post. The bucket stays stale even with unlimited cache reuse. The next `await posts.load()` retries the refresh. Repeating the create call could create a second post. A source that throws `CancellationError` follows the normal [silent cancellation rules](operation-ordering.md#understand-cancellation).

### Confirm an optimistic edit

Use `.update { … } remote: { … }` when you can show the edit immediately. The confirmation decides what stays visible. There is no follow-up load.

```swift
let renamed = try await posts.rename(.init(id: post.id, title: "Draft"))
print(renamed.title)
try await posts.delete(post.id)
```

| What happened | What the caller receives |
| --- | --- |
| The operation succeeded, including a skipped local edit | The declared output. |
| The endpoint succeeded but saving its confirmation failed | The declared output. The bucket keeps the confirmation visible and marks itself stale. [How persistence recovers](persistence.md#know-when-writes-happen) |
| The edit, initial optimistic write or endpoint failed | The call throws. Continuum rolls back an unconfirmed edit it still owns and attempts to undo any successful optimistic write. |

Suppose the server normalizes a title from "draft" to "Draft", but the cache fails to save "Draft". The call returns the renamed post. The bucket displays "Draft" and leaves `posts.error` unchanged. The next automatic load fetches the current list and tries to save it. Only a failure of that load appears in `posts.error`.

A store that cancels its own confirmation write follows the same recovery path. Failed confirmation and rollback writes appear in [Console](diagnostics.md#investigate-a-persistence-error) even in Release. Cancelling the mutation task makes the call throw `CancellationError`. For both kinds of endpoint, reset can revoke publication while a running endpoint still delivers its output. [Operation ordering](operation-ordering.md#understand-cancellation)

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

For this variant, declare `let create: Mutation<Draft, Post.ID>` in the set and call `let id = try await posts.create(draft)`. If the service returns only the created post, use [a remote mutation](#run-an-endpoint-and-refresh) to reload the list.

Every successful branch of a non-`Void` mutation must supply its declared output. If an endpoint sometimes acknowledges the edit without a replacement, declare `Void` to allow both `.acknowledged` and `.updated(value)`. You can also ignore the result of a typed call without changing its declaration.

## Make a local edit

A local edit needs only a `MutationSet`. For example, keep a separate list of saved posts on the device. The empty seed makes the list editable immediately.

```swift
struct SavedPostMutations: MutationSet {
  typealias Snapshot = IdentifiedArrayOf<Post>
  let save: Mutation<Post, Void> = .update { posts, post in
    var posts = posts
    posts.updateOrAppend(post)
    return .available(posts)
  }
}

let saved = Bucket(
  IdentifiedArrayOf<Post>.self,
  local: .inMemory(initialValue: .available([])),
  mutations: SavedPostMutations()
)
try await saved.save(post)
```

Local edits run in the same queue as other mutations and return `Void` as their output. A failed local write throws. To persist saved posts across launches, supply a [custom store](persistence.md) and load it before editing.

## Choose when to edit

| Declaration | Behaviour |
| --- | --- |
| `.update { snapshot, input in … }` | Publish and persist an optimistic edit. A local-only edit returns `Void`. With `remote:`, the confirmation supplies the output. |
| `.update(id: \.id)` | Edit the entry selected by the input's ID. Use `\.self` when the input is the ID. |
| `.remote { … }` | Return the endpoint's output after refreshing the whole snapshot or first page. |
| `.noChange` | Complete a `Void` operation without calling an endpoint, publishing or writing. |

**Missing local data.** Load a custom source to publish its value before editing. An in-memory seed is available immediately. An empty collection and an available optional `nil` are editable. A missing snapshot or target entry skips the local edit. A paired endpoint still runs and returns its output. The bucket leaves the snapshot unchanged.

**Optimistic edits.** With custom storage, Continuum reads the stored value for rollback, publishes the edit and adopts the local write result before calling `remote:`. Entry confirmations apply to the stored collection, preserving changes the store made to other entries. For a whole snapshot, pass its availability to `.updated`.

**Indexed edits.** A changed ID keeps the edited entry's position. If the destination ID already exists, that entry keeps its position and takes the replacement value. Continuum removes the old ID. To change several entries together, return a single edited collection. Separate calls have independent results and rollback points.

**Clearing a snapshot.** A whole-snapshot edit can return `.unavailable` to clear the snapshot, load error, validation time and page cursor. A rollback or server replacement restores the prior metadata. Only a successful full remote load, including the refresh after `.remote`, renews [freshness](loading.md#refresh-stale-snapshots).

## Annotate a typed bucket

Use `any Mutating<PostMutations>` for a caller that only submits edits. [Combine capabilities](loading.md#combine-capabilities) when the caller also needs observation, explicit loading or pagination.

```swift
@MainActor
protocol FeedRepository {
  var posts: any Source<IdentifiedArrayOf<Post>> & Mutating<PostMutations> & Paginating { get }
}
```

Omitting `mutations:` infers `Never` for the second argument of `Bucket<Snapshot, Operations, Loading>` and removes the mutation capability. For a fake that exposes `PostMutations`, supply a remote loader too. For example, combine `create: .remote { _ in samplePost }` with `remote: .snapshot { [samplePost] }` to exercise both the return value and the refreshed list.

## Resolve name collisions

Swift checks the members visible on the caller's static type before looking up a mutation. For example, suppose a generated set declares a `reset` edit. On a bucket that also exposes `Resetting`, these calls have different effects.

```swift
try await posts.reset()                       // Reset the bucket.
try await posts[dynamicMember: \.reset]()     // Submit the declared edit.
```

Through `any Mutating<PostMutations>` alone, `reset()` selects the edit because that interface omits `Resetting`. Prefer specific names such as `resetDraft` to keep the meaning consistent. When generating declarations, check for conflicts with members of the bucket and its capabilities, including `value`, `load`, `loadNext` and `reset`.

## Forward calls from a custom conformance

A wrapper can expose the same operations by forwarding each key path to its backing bucket. When upgrading from [3.0.0-beta.8](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.8/docs/remote-mutations.md#forward-calls-from-a-custom-conformance), mark the subscript `nonisolated` and remove `& Sendable` from its key path. Keep the backing capability in a `let` so lookup can read it without accessing mutable main-actor state.

```swift
@MainActor
struct PostEditor: Mutating {
  typealias Operations = PostMutations
  let posts: any Mutating<PostMutations>

  nonisolated subscript<Input, Output>(
    dynamicMember key: KeyPath<Operations, Operations.Mutation<Input, Output>>
  ) -> BoundMutation<Input, Output> {
    posts[dynamicMember: key]
  }
}
```

The wrapper inherits dynamic member lookup from `Mutating`. A caller can use `try await editor.create(draft)` and the original bucket still runs the edit. See [mapping a shared bucket](mapping.md), [operation ordering](operation-ordering.md) and [persistence](persistence.md#know-when-writes-happen).
