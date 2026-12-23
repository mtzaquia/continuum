# Migrate from 2.1.0 to 3.0.0-beta.11

Pin `3.0.0-beta.11` in [Swift Package Manager](../README.md#install). Keep `import Continuum` and the `Continuum` product. Swift tools 6.3, iOS 17 and macOS 14 remain the minimums. For the original examples, see the [2.1.0 guides](https://github.com/mtzaquia/continuum/tree/v2.1.0/docs).

Start with the bucket declaration, then update the screens that load it, the storage closures and the operations that change it.

## Choose a snapshot and declare the bucket

In 2.1.0, `Bucket(IndexedKey<Post.ID, Post>("posts")) { … }` used a key to choose the collection and a builder to configure its sources. In 3.0, use the collection itself as the snapshot. Pass each source and the set of edits to the initializer. The optional `name:` labels diagnostics.

This example replaces a `PostEdit.rename` case and a `Mutate` handler. The app supplies two service calls. The bucket displays a title change immediately and returns the post confirmed by the service.

```swift
import Continuum

nonisolated struct Post: Identifiable, Sendable {
  let id: Int
  var title: String
}

nonisolated struct Rename: Sendable {
  let id: Post.ID
  let title: String
}

struct PostEdits: RemoteMutationSet {
  typealias Snapshot = IdentifiedArrayOf<Post>
  let rename: Mutation<Rename, Post>
}

@MainActor
func renamePost(
  fetch: @escaping @Sendable @concurrent () async throws -> [Post],
  save: @escaping @Sendable @concurrent (Rename) async throws -> Post,
  edit: Rename
) async throws -> Post {
  let posts = Bucket(
    IdentifiedArrayOf<Post>.self,
    name: "posts",
    remote: .snapshot {
      IdentifiedArrayOf(uniqueElements: try await fetch())
    },
    mutations: PostEdits(
      rename: .update(id: \.id) { post, edit in
        var changed = post
        changed.title = edit.title
        return changed
      } remote: { edit in
        .updated(try await save(edit))
      }
    )
  )

  await posts.load()
  if let error = posts.error { throw error }
  return try await posts.rename(edit)
}
```

Keep `@Sendable @concurrent` on [callbacks you forward](loading.md#run-source-callbacks-off-the-main-actor). Source I/O, mutation endpoints and relationship lookups run off the main actor. Use `await` when reading another bucket inside a resolver, for example `try await authors[id].get()`.

The example keeps the bucket for one call. In an app, retain it in a repository so observers share its snapshot and queue. If the service can return duplicate IDs, choose a duplicate-handling policy before constructing `IdentifiedArrayOf`, or use an array when duplicates are meaningful.

| In 2.1.0 | In 3.0.0-beta.11 |
| --- | --- |
| `Key<Profile>` | `Bucket(Profile.self, …)` |
| `IndexedKey<Post.ID, Post>` | `Bucket(IdentifiedArrayOf<Post>.self, …)` for ID lookup or `Bucket([Post].self, …)` for an ordinary list |
| `PartitionedBucket` | `Partitioned { accountID in Bucket(…) }` with one fresh bucket per key |
| `Bucket<Space, Operation>` in a screen | `any Source<Snapshot>` for observation and automatic loads. Add only the [capabilities](loading.md#combine-capabilities) the screen uses. |
| `Mutate`, `MutationPlan` and `posts.mutate(.rename(…))` | Stored `Mutation<Input, Output>` declarations in a `MutationSet` for local edits or a `RemoteMutationSet` for endpoints. Call `try await posts.rename(edit)`. |

If a shared module owns the bucket and the app owns the domain model, [map the bucket or partition](mapping.md) before narrowing its capabilities. Use `mapInput` and `mapOutput` on individual calls when the editor uses different types.

## Read the value and error together

Replace `let posts = try await bucket.load()` with `await bucket.load()`. Read `bucket.value` for the snapshot and `bucket.error` for the load failure. The example above chooses to throw on a load error. A screen can instead keep showing cached data and offer a retry.

| In 2.1.0 | In 3.0.0-beta.11 |
| --- | --- |
| `latest` and `loadError` | `value` and `error`. During iteration, read both from the same `Update`. |
| `.cached` | `.automatic`, also the default for `load()` |
| `.cachedThenRemote` | Set `staleAfter: .zero` on the remote source to validate on each automatic load. |
| `.remote` | `await bucket.load(using: .remote)` on remote-backed buckets. A composition uses `.remoteWhenAvailable`. |
| `staleAfter:` on a bucket | `remote: .snapshot(staleAfter: …)` or `remote: .initial(staleAfter: …)` |

An empty list and an available optional `nil` are loaded values. Only `.unavailable` means there is no snapshot. Call [`markStale()`](loading.md#mark-a-bucket-stale) to preserve the value while requesting validation on the next automatic load.

## Adapt storage and invalidation

Combine ordered local reads into one `local: .read { … } write: { … }` source. Put fallback decisions inside the read closure. Return `.unavailable` on a miss and `.available(snapshot)` on a hit. Replace `persist:` with an atomic write that returns the complete committed result. A thrown write must leave storage unchanged.

- Handle `.replace(.unavailable)` as removal. For `.reset`, choose whether to retain or delete rows and return `.unavailable` either way.
- Replace the builder’s `InvalidationSignal { … }` with [`invalidationKey: { session.generation }`](invalidation.md#choose-an-invalidation-key) on `Bucket`. If you receive events, advance an observable generation in the event handler. A changed key clears the bucket without reloading.
- Call `try await bucket.reset()` to wait for cleanup or handle a storage error. A failed reset leaves memory empty. A subsequent load can read retained rows. [Scope storage by account](partitioning.md) and pause loads during a session handoff if deletion must succeed first.
- If the server supplies pages, also handle `.initialPage` and `.nextPage`. The store merges incoming pages and returns the full collection. See [storage requests](persistence.md#return-the-stored-snapshot).

## Update pagination and relationships

Replace `RemoteSource { … } nextPage: { … }` with `remote: .initial { … } next: { cursor in … }`. Use `Page(value:next:)` for each page. For a database that supplies its own cursor, choose [local pagination](pagination.md#read-pages-from-a-database).

- Read `pagination.hasNextPage` and `pagination.isLoadingNextPage`. Catch `try await bucket.loadNext()` failures at the call site. Retry with the retained cursor.
- Move nested accumulation to `local: .inMemory(appending: \.posts)`. Later pages extend that collection and preserve the first page’s other fields. Use [custom storage](pagination.md#store-pages-yourself) to merge other fields.
- Replace `loadEntry:` and `load(id:using:)` with a published lookup such as `posts[id]` and a service call when needed. Replace `.resolving(\.authorID, from: authors)` with [a resolver closure](composition.md#resolve-related-entries). To observe changes in `authors`, declare it as a separate input.
- Replace `Input(source, loads: false)` with `Input(source, loadForwarding: .skip)`. Omit `loads: true` to keep the default. Choose [`.ifUnavailable`](composition.md#choose-when-to-forward-loads) when a refresh should load only missing data. Plain `.optional()` forwards errors. Use [`.optional(ignoringErrors: true)`](composition.md#observe-composition-errors) to omit one input's failures.
- For an external `UpdateSource`, use [`Input(id:update:load:)`](composition.md#forward-a-policy-to-a-custom-source) to forward the requested policy. A custom `Source` passed to `Input(source)` receives `load()`.

## Handle mutation results

Use the operation’s declared output directly. Remove switches on `MutationResult`. A [remote mutation](remote-mutations.md#run-an-endpoint-and-refresh) refreshes the snapshot or first page after success. Remove `apply:` and any duplicate refresh. If the refresh fails, the call still returns its endpoint output and the bucket exposes the refresh error.

For an [optimistic edit](remote-mutations.md#confirm-an-optimistic-edit), use `.acknowledged` to keep the edit or `.updated(value)` to confirm it. If saving the confirmation fails, the confirmed value stays visible, the failure is logged and the next automatic load validates remotely. Retrying the endpoint could repeat an already successful change.
