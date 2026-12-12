# Paginate a bucket

A paginated remote fetches the first page and follows a next cursor. The local source decides how to store each page. The bucket publishes the complete stored snapshot and advances the cursor together.

## Append pages to a list

Use `.initial` to fetch the first page and `next:` to fetch each subsequent page. Swift infers `RemoteKind.Paginated`, which adds `loadNext()` and `pagination` to the bucket. [Remote kinds](loading.md#configure-sources)

```swift
let posts = Bucket(
  IdentifiedArrayOf<Post>.self,
  remote: .initial(staleAfter: .seconds(60)) {
    let page = try await client.posts(after: nil)
    return Page(value: IdentifiedArrayOf(uniqueElements: page.posts), next: page.nextCursor)
  } next: { cursor in
    let page = try await client.posts(after: cursor)
    return Page(value: IdentifiedArrayOf(uniqueElements: page.posts), next: page.nextCursor)
  }
)

try await posts.load(using: .remote)
if posts.pagination.hasNextPage {
  try await posts.loadNext()
}
```

Omit `local:` for arrays and identified arrays. In memory, a first page replaces the entire snapshot. Each subsequent page appends to the published collection.

- Arrays preserve duplicates. Appending `[2, 3]` to `[1, 2]` gives `[1, 2, 2, 3]`.
- Identified arrays update overlapping IDs in place and append new IDs in page order. Use the same [ID key path](loading.md#read-indexed-items) for every page.

## Paginate a nested field

Pass a writable key path to `.inMemory(appending:)`. Each page carries a complete parent value. The first page establishes every field. Later pages contribute only the selected collection, preserving sibling fields and their local edits.

```swift
struct Feed: Sendable {
  var title: String
  var posts: IdentifiedArrayOf<Post>
}

let feed = Bucket(
  Feed.self,
  local: .inMemory(appending: \.posts),
  remote: .initial {
    let page = try await client.posts(after: nil)
    let value = Feed(title: "Latest", posts: .init(uniqueElements: page.posts))
    return Page(value: value, next: page.nextCursor)
  } next: { cursor in
    let page = try await client.posts(after: cursor)
    let value = Feed(title: "Latest", posts: .init(uniqueElements: page.posts))
    return Page(value: value, next: page.nextCursor)
  }
)
try await feed.load(using: .remote)
try await feed.loadNext()
```

Nested arrays and identified arrays follow the same rules as top-level collections. For other storage behavior, use `.read { … } write: { … }`.

## Store pages yourself

A custom store receives one `LocalWrite` at a time. Both page cases carry the raw page payload. Return the complete snapshot that a subsequent read would produce. For example, a database can upsert each new page and return the resulting rows in display order.

```swift
let local = PaginatedLocalSource<IdentifiedArrayOf<Post>>.read {
  guard let rows = try await database.posts() else { return .unavailable }
  return .available(.init(uniqueElements: rows))
} write: { change in
  switch change {
  case .initialPage(let page), .replace(let page):
    let rows = try await database.replaceAndFetchPosts(page.elements)
    return .available(.init(uniqueElements: rows))
  case .nextPage(let page):
    let rows = try await database.upsertAndFetchPosts(page.elements)
    return .available(.init(uniqueElements: rows))
  case .clear:
    try await database.clearPosts()
    return .unavailable
  }
}
```

Pass this source as `local: local` in the list example. Every full remote load sends `.initialPage`, including a refresh. Mutations and rollback send complete replacements or clears. A reset sends `.clear`. Keep each write atomic. [Local persistence](persistence.md)

## Start or restart navigation

A local hit alone establishes no remote cursor. Until a remote first page succeeds, `loadNext()` throws `initialPageNotLoaded` and leaves the snapshot and load error unchanged. Return `next: nil` at the end. Further calls to `loadNext()` then leave the snapshot in place.

Use `load(using: .remote)` to restart from page one. A published local hit preserves the current cursor and validation time. A published local miss, reset or invalidation clears both. A local read cannot change the collection under an active page request.

[Freshness](loading.md#refresh-stale-snapshots) affects `load()`. Once the interval expires, the next automatic load requests page one. In memory, a successful refresh replaces the accumulated pages. A custom store decides how to apply `.initialPage`. Calling `loadNext()` continues from the current cursor even after the interval expires.

## Observe and retry

Read `bucket.isLoading` for full loads and refreshes. Use `bucket.pagination.isLoadingNextPage` for page progress and `bucket.pagination.hasNextPage` for cursor availability. Concurrent `loadNext()` calls share the fetch and commit.

A failed page fetch or write keeps the published snapshot and cursor. Read the failure through `bucket.error` and call `loadNext()` again to retry. Clearing the snapshot discards the cursor. If an optimistic clear rolls back or the server supplies a replacement, navigation resumes from the restored cursor. [Operation ordering](operation-ordering.md) · [Remote mutations](remote-mutations.md)

A composition observes the resulting snapshot. With a [relationship input](composition.md#resolve-related-entries), related lookups can continue after a page request returns.
