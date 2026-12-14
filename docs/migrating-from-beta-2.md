# Migrate from 3.0.0-beta.2 to beta.3

This guide describes the [beta.3 tag](https://github.com/mtzaquia/continuum/tree/v3.0.0-beta.3#readme). Its types, throwing bucket loads and write requests belong to that tag. To continue to the current checkout, follow the [unreleased migration notes](../CHANGELOG.md#unreleased).

Pin `3.0.0-beta.3` in Swift Package Manager and keep `import Continuum`. Start with the snapshot type used by your store, then use that type in the remote source, mutation plan and composition.

## Convert a paginated bucket

This example accepts arrays from a service and converts them to an identified collection at the source boundary. The service must return unique IDs within each page.

```swift
import Continuum

nonisolated struct Post: Identifiable, Sendable {
  let id: Int
  let title: String
}

typealias Posts = IdentifiedArrayOf<Post>

@MainActor
func makePosts(
  fetch: @escaping @Sendable (Int?) async throws -> Page<[Post], Int>
) -> Bucket<Posts, Never, RemoteKind.Paginated> {
  Bucket(
    Posts.self,
    name: "posts",
    remote: .initial(staleAfter: .seconds(60)) {
      let page = try await fetch(nil)
      return Page(value: Posts(uniqueElements: page.value), next: page.next)
    } next: { cursor in
      let page = try await fetch(cursor)
      return Page(value: Posts(uniqueElements: page.value), next: page.next)
    }
  )
}
```

The first page replaces the collection in memory. Later pages update overlapping IDs in place and append new IDs in page order. Use `[Post]` for a collection that permits duplicates. [Indexed access](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/loading.md#read-indexed-items)

## Update declarations and reads

| In beta.2 | In beta.3 |
| --- | --- |
| `Key<Profile>` and `IndexedKey<Post.ID, Post>` | Pass `Profile.self` or `Posts.self` to `Bucket`. Keep storage identifiers and versions in the store. |
| Bucket aliases and custom key spaces | Use `Bucket<Snapshot, Operation, Remote>`. Use `Never` for no mutations and `IdentifiedArray<ID, Item>` for custom indexes. |
| `PartitionedBucket` | Use `Partitioned { (key: Account.ID) in … }` and build an independent bucket per key. |
| `bucket.availability`, `composition.availability` | Read `value`, including on external `UpdateSource` implementations. `latest` still pairs availability with the load error. |
| `bucket.state` | Read `isLoading` and `isLoaded` directly. |
| `posts.value(for: id)` | Use `posts[id]`. Use `try posts[id].get()` for a required entry. |
| Bucket collection accessors | Read `let items = try posts.value.get()`, then use `items.ids`, `items.elements`, `items.count`, `items.isEmpty` or `zip(items.ids, items)`. |

The collection carries its identity key path. Keep that key path consistent across replacements. Swift checks the ID type and cannot distinguish two properties with the same type.

## Move configuration to the sources

- Replace `LocalSource { … } persist: { … }` with `.read { … } write: { … }`. Return the complete stored result. A thrown error must leave storage unchanged. Direct `.inMemory()` calls still work. Wrap stored references to `inMemory(initialValue:)` in a closure. [Persistence](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/persistence.md)
- Replace whole-snapshot remote initializers with `.snapshot { … }`. Move `staleAfter:` to `.snapshot` or `.initial`. A fresh `load()` skips storage. Use `load(using: .local)` to read external writes.
- Replace `RemoteKind.Forward` with `RemoteKind.Paginated`. Move nested appending to `local: .inMemory(appending: \.posts)`. For replacement or custom merging, handle `.initialPage`, `.nextPage`, `.replace` and `.clear` in a paginated store. Navigation is forward-only. Apps that need backward navigation must manage it separately. [Pagination](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/pagination.md)
- Move `hasNextPage` and `isLoadingNextPage` under `pagination`. A full refresh uses `isLoading`. A stale `load()` requests page one. `loadNext()` continues from the existing cursor.

## Update edits and relationships

Pass the former `Mutate` handler directly as `mutate:`. Replace closure-based calls to `bucket.mutate` with typed operations. Return one plan per operation. Whole-collection edits receive the same snapshot type that loading publishes. [Mutation examples](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/remote-mutations.md)

Remove `RemoteKind.WithEntries`, `loadEntry:` and `load(id:)`. Check the published collection with `authors[id]` and call your service on a miss. Replace `.resolving(\.authorID, from: authors)` with a [resolver closure](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.3/docs/composition.md#resolve-related-entries). Only the root drives the relationship. A resolver can call the network even for a local composition load.

Declare observable dependencies with `Input`. Reads in `transform` or `mapFailures` alone do not subscribe to changes. Keep both closures free of side effects because an error change can trigger another evaluation.
