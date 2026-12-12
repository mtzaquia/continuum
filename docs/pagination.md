# Paginate a bucket

The pagination mode determines how `RemoteSource` applies a page. The source's type determines which navigation operations the bucket exposes. [Remote kinds](loading.md#configure-sources)

| Mode | Snapshot behavior | Navigation |
| --- | --- | --- |
| `.appending` | Accumulate pages. This is the default for arrays and identified arrays. | `pagination.hasNextPage` and `loadNext()` |
| `.replacing` | Show one page at a time. | `pagination.hasNextPage`, `loadNext()`, `pagination.hasPreviousPage`, and `loadPrevious()` |

## Start or restart navigation

A successful full remote load replaces the snapshot with the first page and establishes new cursors. Use `load(using: .remote)` to restart from the first page. It joins an active first-page fetch and supersedes a subsequent page fetch. A local read cannot change the collection under an active page request. A plain `load()` can reuse cached data and keep the current cursors.

A local cache hit alone does not establish remote navigation. Until a remote first page succeeds, a navigation request throws `initialPageNotLoaded` directly to the caller. The current snapshot and load error remain in place.

## Append pages to a list

Give the source a first-page closure and a `page:` closure.

```swift
let posts = Bucket(
  IdentifiedArrayOf<Post>.self,
  remote: RemoteSource {
    let page = try await client.posts(after: nil)
    return Page(value: IdentifiedArrayOf(uniqueElements: page.posts), next: page.nextCursor)
  } page: { cursor in
    let page = try await client.posts(after: cursor)
    return Page(value: IdentifiedArrayOf(uniqueElements: page.posts), next: page.nextCursor)
  }
)

try await posts.load(using: .remote)
if posts.pagination.hasNextPage {
  try await posts.loadNext()
}
```

Ordinary arrays append all entries. Each identified page must already contain unique IDs. An appending source uses the next cursor and ignores any previous cursor returned by the service. In an indexed bucket, duplicate IDs keep their original position and take the latest value. Return `next: nil` to mark the end. Read the updated snapshot after awaiting `loadNext()`.

## Replace the visible page

Use `.replacing` for a dashboard that displays one page, including any page-specific metadata. Return `next` and `previous` cursors for the available directions. The `page:` closure receives the cursor for either direction.

```swift
let dashboard = Bucket(
  Dashboard.self,
  remote: RemoteSource(pagination: .replacing) {
    let page = try await client.dashboard()
    return Page(value: page.dashboard, next: page.nextCursor, previous: page.previousCursor)
  } page: { cursor in
    let page = try await client.dashboard(cursor: cursor)
    return Page(value: page.dashboard, next: page.nextCursor, previous: page.previousCursor)
  }
)

try await dashboard.load()
if dashboard.pagination.hasNextPage {
  try await dashboard.loadNext()
}
if dashboard.pagination.hasPreviousPage {
  try await dashboard.loadPrevious()
}
```

Each successful request replaces the snapshot and both links. With either pagination mode, the current snapshot stays published when there is no cursor in the requested direction.

## Paginate a nested field

Pass a writable key path to update one field in a value-semantic snapshot. The first page establishes the entire snapshot. Subsequent requests still return `Page` values containing the parent snapshot, but the bucket takes only the selected field from those pages and keeps the current sibling values.

```swift
let workflow = Bucket(
  Workflow.self,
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

Use `bucket.pagination.isLoadingNextPage` for the next-page control and `bucket.pagination.hasNextPage` for cursor availability. Replacing buckets also expose `isLoadingPreviousPage` and `hasPreviousPage` under `pagination`. Combine the two directional loading flags with `||` for a shared indicator. Only full snapshot loads and refreshes set `bucket.isLoading`.

A failed page fetch or write keeps the current snapshot and cursors. Read the failure through `error` and retry by requesting the same direction. [Loading state](loading.md#read-loading-state)

Both directions use the latest committed page. A mutation that clears the snapshot also clears its links. If an optimistic clear rolls back or the server supplies a replacement snapshot, navigation resumes from the restored links. [Concurrent navigation and persistence](operation-ordering.md) · [Remote mutations](remote-mutations.md)

A composition observes the resulting snapshot. With a [relationship input](composition.md#resolve-related-entries), related lookups can continue after a page request returns.
