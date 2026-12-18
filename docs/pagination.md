# Paginate a bucket

One source supplies pages. The bucket commits the snapshot and the next cursor together. A view can accept either configuration as `any Source<Messages> & Paginating`. A button that only checks `pagination` and calls `loadNext()` can take `any Paginating`.

| Where the next page comes from | Configure | Restart at page one |
| --- | --- | --- |
| A local database query | `local: .initial { … } next: { … }` | `await messages.load(using: .local)` |
| A server, optionally with a local cache | `remote: .initial { … } next: { … }` | `await posts.load(using: .remote)` |

For example, the database might supply older messages itself, or it might save messages fetched from the server. In the first case it supplies a cursor. In the second it receives page payloads and returns the complete stored snapshot.

In this checkout, both providers [run their page callbacks off the main actor](loading.md#run-source-callbacks-off-the-main-actor). The bucket publishes the committed snapshot and cursor on the main actor.

## Read pages from a database

Suppose a query returns a `Page<Messages, Message.ID>` with up to 50 messages in descending ID order. Use the last ID as the next cursor when more rows exist and `nil` at the end.

```swift
typealias Messages = IdentifiedArrayOf<Message>

let messages = Bucket(
  Messages.self,
  local: .initial {
    try await database.messages(limit: 50)
  } next: { cursor in
    try await database.messages(before: cursor, limit: 50)
  }
)

await messages.load()                // Up to 50
if messages.pagination.hasNextPage {
  try await messages.loadNext()       // Up to 100
}
await messages.load()                // Reuses the loaded rows
await messages.load(using: .local)   // Starts again at the first page
```

`LocalPageSource` reads the query and keeps the loaded rows in memory. A successful restart replaces them. A failed restart keeps the rows and cursor available. Compositions reuse those rows with `.automatic` and restart the query with `.local` or `.remoteWhenAvailable`.

Reset and invalidation discard the rows and cursor in memory. The database stays intact. Typed edits also affect only the loaded snapshot. Write to the database separately and call `await messages.load(using: .local)` to read the new first page. A local feed accepts a [local mutation set](remote-mutations.md#declare-the-operations) only.

Use `local: .initial(appending: \.posts)` for a nested collection. To discard the loaded pages on an event, pass [`invalidationSignal:`](invalidation.md#observe-application-events) to `.initial`. A local query owns the cursor, so its bucket accepts no `remote:` argument. When the server owns the cursor and the database caches its pages, use a [paginated store](#store-pages-yourself) instead.

## Append pages to a list

Use `.initial` to fetch the first page and `next:` to fetch each subsequent page. Swift infers `LoadingKind.RemotePaginated`, which adds `loadNext()` and `pagination` to the bucket. [Loading kinds](loading.md#annotate-a-bucket)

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

await posts.load(using: .remote)
if posts.pagination.hasNextPage {
  try await posts.loadNext()
}
```

For arrays and identified arrays, omit `local:` to store the feed in memory. The first page replaces the entire snapshot. Each subsequent page appends to the published collection.

A [remote mutation](remote-mutations.md#run-an-endpoint-and-refresh) requests page one again. If a feed has three pages loaded, a successful refresh leaves just the new first page in memory. An optimistic edit with `remote:` keeps the loaded pages and cursor unless it clears the snapshot.

- Arrays preserve duplicates. Appending `[2, 3]` to `[1, 2]` gives `[1, 2, 2, 3]`.
- Identified arrays update overlapping IDs in place and append new IDs in page order. Use the same [ID key path](loading.md#read-indexed-items) for every page.

## Paginate a nested field

Pass a writable key path to `.inMemory(appending:)`. Each page carries a complete parent value. The first page establishes every field. Later pages contribute only the selected collection, preserving sibling fields and their local edits.

```swift
nonisolated struct Feed: Sendable {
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
await feed.load(using: .remote)
if feed.pagination.hasNextPage {
  try await feed.loadNext()
}
```

Nested arrays and identified arrays follow the same rules as top-level collections. For other storage behavior, use `.read { … } write: { … }`.

## Store pages yourself

A custom store receives one `PaginatedLocalWrite` at a time. Both page cases carry the raw page payload. Return the complete snapshot that a subsequent read would produce. For example, a database can upsert each new page and return the resulting rows in display order.

To clear the loaded feed on a session change, use [`.read(invalidationSignal: sessionChanges) { … } write: { … }`](invalidation.md#observe-application-events) on the local store. The remote still supplies the first and subsequent pages. Each event clears the cursor and requests `.reset` from the store.

```swift
let local = PaginatedLocalSource<IdentifiedArrayOf<Post>>.read {
  guard let rows = try await database.posts() else { return .unavailable }
  return .available(.init(uniqueElements: rows))
} write: { change in
  switch change {
  case .initialPage(let page), .replace(.available(let page)):
    let rows = try await database.replaceAndFetchPosts(page.elements)
    return .available(.init(uniqueElements: rows))
  case .nextPage(let page):
    let rows = try await database.upsertAndFetchPosts(page.elements)
    return .available(.init(uniqueElements: rows))
  case .reset, .replace(.unavailable):
    try await database.clearPosts()
    return .unavailable
  }
}
```

Pass this source as `local: local` in the list example. Every full remote load sends `.initialPage`, including the refresh after a successful `.remote` mutation. A failed refresh keeps the previous snapshot and cursor together. Local edits, optimistic confirmations and rollback send `.replace` with the requested availability. A reset sends `.reset`. This cache deletes rows in both absence cases. An authoritative store can retain rows on reset. Keep each write atomic. [Local persistence](persistence.md)

## Start or restart navigation

A visible list can come entirely from a cache. With the default `staleAfter: nil`, `await posts.load()` can stop at that cache hit. Use `await posts.load(using: .remote)` when you need the server’s first page and cursor.

| State | `pagination.hasNextPage` | `try await loadNext()` |
| --- | --- | --- |
| No first page committed, even if cached rows are visible | `false` | Throws `ContinuumError.initialPageNotLoaded` |
| Committed page with a next cursor | `true` | Loads that page or joins its in-flight request |
| Committed page with `next: nil` | `false` | Returns without fetching |

A first-page write must succeed before navigation starts. The bucket keeps the cursor private. A custom store receives the page value, without its cursor.

If `loadNext()` arrives during an initial load or refresh, it waits and checks the resulting cursor. When the initial load fails, `bucket.error` describes that failure and `loadNext()` throws `initialPageNotLoaded`. When a refresh fails after a previous success, the waiting call can still use the retained cursor.

For a remote feed, a published local hit preserves the current cursor and validation time. A published local miss, reset or invalidation clears both. A cache read cannot change the collection under an active page request.

For remote feeds, [freshness](loading.md#refresh-stale-snapshots) affects `load()`. After the interval expires or you [call `markStale()`](loading.md#mark-a-bucket-stale), the next automatic load requests page one. In memory, a successful refresh replaces the accumulated pages. A custom store decides how to apply `.initialPage`. Calling `loadNext()` continues from the current cursor and leaves the bucket stale.

## Observe and retry

Read `bucket.isLoading` for full loads and refreshes. Use `bucket.pagination.isLoadingNextPage` for page progress and `bucket.pagination.hasNextPage` for cursor availability. Concurrent `loadNext()` calls share the fetch and commit.

[Cancelling a caller](operation-ordering.md#understand-cancellation) ends its wait with `CancellationError`. A page already in progress can still advance the cursor. Let the bucket publish the result before deciding whether another page is needed.

Catch a failed page fetch or write where you call `loadNext()`. The bucket keeps its cursor, so a retry requests the same page. For example, a list footer can offer a retry while the loaded rows stay visible.

```swift
do {
  try await posts.loadNext()
} catch is CancellationError {
  return
} catch {
  showPageRetry(error)
}
```

A page failure produces no error update for iterators or compositions. There is no separate `pagination.error`. A successful page publishes the updated snapshot. Both outcomes preserve `bucket.error`, including an earlier refresh failure.

Clearing the snapshot discards the cursor. If an optimistic clear rolls back or the server supplies a replacement, navigation resumes from the restored cursor. [Operation ordering](operation-ordering.md) · [Remote mutations](remote-mutations.md)

A composition observes the resulting snapshot. With a [relationship input](composition.md#resolve-related-entries), related lookups can continue after a page request returns.
