# Migrate from 3.0.0-beta.5 to beta.6

Keep `import Continuum`. If you only observe and load built-in buckets, your calls stay the same. If you implement `RemoteLoading` yourself, [add `markStale()`](#update-repositories-and-test-doubles).

## Replace the mutation handler

In beta.5, a call such as `try await posts.mutate(.rename(postID, title: "Draft"))` passed a `PostEdit` case to a `mutate:` switch. Each case returned a `MutationPlan`.

In beta.6, give each operation a stored property. Its type says what the caller supplies and what it gets back. Here, creating a post returns its server-assigned ID. Renaming one returns the confirmed post.

```swift
struct PostMutations: RemoteMutationSet {
  typealias Snapshot = IdentifiedArrayOf<Post>

  struct Rename: Sendable {
    let id: Post.ID
    let title: String
  }

  let create: Mutation<Draft, Post.ID>
  let rename: Mutation<Rename, Post>
}
```

Use `MutationSet` for local edits. Use `RemoteMutationSet` if any operation calls an endpoint. That set requires a bucket with a remote source, even for an optimistic edit with a `remote:` closure. A set can include both kinds of edits.

## Choose how the bucket catches up

Pass the set to `mutations:`. In this example the client returns a `Post` from both endpoints. The server chooses where a new post appears in the list, but the app can show a changed title immediately.

```swift
let posts = Bucket(
  IdentifiedArrayOf<Post>.self,
  remote: .snapshot { IdentifiedArrayOf(uniqueElements: try await client.posts()) },
  mutations: PostMutations(
    create: .remote { draft in
      let post = try await client.create(draft)
      return post.id
    },
    rename: .update(id: \.id) { post, input in
      post.renamed(to: input.title)
    } remote: { input in
      .updated(try await client.rename(id: input.id, title: input.title))
    }
  )
)
```

- **Create** uses [`.remote`](remote-mutations.md#run-an-endpoint-and-refresh). On success, the bucket waits for a new snapshot or first page, including the local write. Remove `apply:`, `MutationApplication`, `.remote(id:)` and any manual refresh that duplicates this load. If an action should leave the bucket alone, call the service directly.
- **Rename** uses [`.update` with `remote:`](remote-mutations.md#confirm-an-optimistic-edit). Replace a captured ID with a key path into the input. Use `\.self` when the input is the ID. The endpoint confirms the edit without reloading. If the snapshot or entry is missing, the endpoint still runs and returns its output. The bucket skips the edit.

## Use the output directly

```swift
let id = try await posts.mutations.create(draft)
let renamed = try await posts.mutations.rename(.init(id: id, title: "Draft"))
print(renamed.title)
```

Remove switches over `MutationResult`, including `.completedWithPersistenceFailure`. You can use `id` even if the new post falls outside the first page. For a call with no input, declare `Void` as the input and call it with `()`.

For optimistic edits, [choose the confirmation](remote-mutations.md#choose-an-optimistic-output) to match the output. Use `.acknowledged` for `Void`, `.updated(post)` to return the confirmed post or `.updated(post, returning: post.id)` to return just its ID. A `Void` operation can also discard the confirmed value. Whole-snapshot edits confirm an `Availability<Snapshot>`.

## Retry the read after server success

| Failure | What the caller sees | What to do |
| --- | --- | --- |
| Edit, initial local write or endpoint | The call throws. | Handle the thrown error. An edit or initial write failure stops the endpoint from running. |
| Refresh after create | The call returns the ID. The bucket keeps its previous snapshot and reports the load error in `posts.error`. | Retry with `await posts.load()`. Repeating `create` could create a duplicate. |
| Saving the confirmed rename | The call returns the post. The confirmed title stays visible and `posts.error` stays unchanged. Continuum logs the write failure. | The next `await posts.load()` fetches the latest list and tries to save it. |

Both failures after server success leave the bucket stale, even with `staleAfter: nil`. [Cancellation has separate rules](operation-ordering.md#understand-cancellation). Cancelling the caller can throw `CancellationError` even after the endpoint succeeds.

If you filter Console output, include the `persistence` category under `eu.lelfe.continuum`. Failed confirmation and rollback writes use [error severity in every build](diagnostics.md#investigate-a-persistence-error). Debug traces now show bare operation IDs such as `[mutation][A755BC57]`.

## Update repositories and test doubles

- Replace `any Mutating<PostEdit>` with `any Mutating<PostMutations>`. In explicit `Bucket` types, change the second argument to the set too. Read-only buckets no longer conform to `Mutating`.
- In a custom `Mutating` conformance, replace `Operation` with `Operations` and `mutate(_:)` with a `mutations: BoundMutations<Operations>` property. Forward it from the backing bucket. Give a fake with a `RemoteMutationSet` a remote loader that returns the expected data after a successful endpoint.
- Add synchronous, main-actor [`markStale()`](loading.md#mark-a-bucket-stale) to custom `RemoteLoading` conformers. Keep the current value, error and cursor. Defer the refresh until the next automatic load. A fetch started before the mark cannot satisfy it. Local-only buckets need no changes.
