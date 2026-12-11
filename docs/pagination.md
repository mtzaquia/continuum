# Paginate a bucket

The pagination mode determines how `RemoteSource` applies a page and which navigation operations the bucket exposes.

| Mode | Remote kind | Navigation |
| --- | --- | --- |
| `.appending`, including the default for array pages | `RemoteKind.Forward` | `hasNextPage` and `loadNext()` |
| `.replacing` | `RemoteKind.Bidirectional` | `hasNextPage`, `loadNext()`, `hasPreviousPage`, and `loadPrevious()` |

## Append pages to a list

Array sources default to `.appending`. Give the source a first-page closure and a `page:` closure. When individual entries can load on demand, add `loadEntry:` before `page:`. The type becomes `RemoteKind.WithEntries` of the pagination kind and keeps the same navigation operations.

```swift
let posts = Bucket(
  IndexedKey<Post.ID, Post>("posts"),
  remote: RemoteSource {
    let page = try await client.posts(after: nil)
    return Page(values: page.posts, next: page.nextCursor)
  } page: { cursor in
    let page = try await client.posts(after: cursor)
    return Page(values: page.posts, next: page.nextCursor)
  }
)

try await posts.load(using: .remote)
if posts.hasNextPage {
  try await posts.loadNext()
}
```

A successful remote first page replaces the snapshot and establishes navigation. Later pages append entries. An appending source uses the next cursor and ignores any previous cursor returned by the service. In an indexed bucket, duplicate IDs keep their original position and take the latest value. Return `next: nil` to mark the end. Read the updated snapshot after awaiting `loadNext()`. At the end, the current snapshot stays published.

## Replace the visible page

Use `.replacing` for a dashboard that displays one page, including any page-specific metadata. Return `next` and `previous` cursors for the available directions. The `page:` closure receives the cursor for either direction.

```swift
let dashboard = Bucket(
  Key<Dashboard>("dashboard"),
  remote: RemoteSource(pagination: .replacing) {
    let page = try await client.dashboard()
    return Page(value: page.dashboard, next: page.nextCursor, previous: page.previousCursor)
  } page: { cursor in
    let page = try await client.dashboard(cursor: cursor)
    return Page(value: page.dashboard, next: page.nextCursor, previous: page.previousCursor)
  }
)

try await dashboard.load()
if dashboard.hasNextPage {
  try await dashboard.loadNext()
}
if dashboard.hasPreviousPage {
  try await dashboard.loadPrevious()
}
```

Each successful request replaces the snapshot and both links. The current snapshot stays published when there is no cursor in the requested direction. A remote refresh starts from the first-page closure.

## Paginate a nested field

Pass a writable key path to update one field in a value-semantic snapshot. The first page establishes the entire snapshot. Subsequent requests still return `Page` values containing the parent snapshot, but the bucket takes only the selected field from those pages and keeps the current sibling values.

```swift
let workflow = Bucket(
  Key<Workflow>("workflow"),
  remote: RemoteSource(pagination: .appending(\.runs)) {
    let page = try await client.workflow(after: nil)
    return Page(value: page.workflow, next: page.nextCursor)
  } page: { cursor in
    let page = try await client.workflow(after: cursor)
    return Page(value: page.workflow, next: page.nextCursor)
  }
)
```

Nested `.appending(\.runs)` uses each `Identifiable` element’s `id`. Supply `indexedBy:` for another stable key or for elements without `Identifiable` conformance. Duplicate keys keep their first position and take the incoming value.

Use `.replacing(\.runs)` to show one page of runs at a time while preserving the surrounding workflow fields. This mode supports `loadPrevious()` when the current page supplies a previous cursor.

## Observe and retry

Paginated buckets expose `pagination.isLoading` and `pagination.hasNextPage`. Replacing buckets also expose `pagination.hasPreviousPage`. Use the bucket's direction-specific loading properties when each control needs its own progress indicator.

`loadError` reports failures from initial loads, refreshes, and page loads. A failed page fetch or write keeps the current snapshot and cursors. A successful remote snapshot or page load clears the error. Retry a failed page by requesting that direction again.

A successful full remote load replaces the snapshot with the first page and establishes new cursors. Use `load(using: .remote)` to force a restart. A plain `load()` can reuse cached data and keep the current cursors.

A local cache hit alone does not establish remote navigation. Until a remote first page succeeds, a navigation request throws `initialPageNotLoaded`.

Both directions use the latest committed page. Concurrent requests in one direction share a fetch. A request in the opposite direction supersedes the active fetch if the current page has a link in that direction. A mutation that clears the snapshot clears its links. If an optimistic clear rolls back or the server supplies a replacement snapshot, navigation resumes from the restored links. [Operation ordering](operation-ordering.md) · [Remote mutations](remote-mutations.md)

A composition observes the resulting snapshot. With a [relationship input](composition.md#resolve-related-entries), related lookups can continue after a page request returns.
