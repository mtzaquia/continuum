# Paginate a bucket

Choose how `RemoteSource` applies a page to the bucket. Appending grows a list. Replacing displays one page at a time. Both modes use `loadNext()` to advance from the current snapshot.

## Append pages to a list

Array sources default to `.appending`. Give the source a first-page closure and a `page:` closure. When individual entries can load on demand, add `loadEntry:` before `page:`.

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

A successful remote first page replaces the snapshot and establishes navigation. Later pages append entries. In an indexed bucket, duplicate IDs keep their original position and take the latest value. Return `next: nil` to mark the end. Read the updated snapshot after awaiting `loadNext()`. At the end, the current snapshot stays published.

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

Each successful request replaces the snapshot and both links. In replacing mode, the current snapshot stays published when there is no previous cursor. On an appending or non-paginated source, `loadPrevious()` throws `previousPageUnsupported`. A remote refresh starts from the first-page closure.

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

Use `pagination.isLoading`, `pagination.hasNextPage`, `pagination.hasPreviousPage`, and `pagination.error` to drive navigation. The bucket exposes direction-specific loading and error properties when each control needs its own status. A failed fetch or write keeps the current snapshot and links. Retry by requesting the same direction again.

A local cache hit alone does not establish remote navigation. Until a remote first page succeeds, a supported navigation request throws `initialPageNotLoaded`. Calling `loadNext()` without a paginated source throws `missingPaginatedRemoteSource`.

Both directions use the latest committed page. Concurrent requests in one direction share a fetch. A request in the opposite direction supersedes the active fetch if the current page has a link in that direction. A mutation that clears the snapshot clears its links. If an optimistic clear rolls back or the server supplies a replacement snapshot, navigation resumes from the restored links. [Operation ordering](operation-ordering.md) · [Remote mutations](remote-mutations.md)

A composition observes the resulting snapshot. With a [relationship input](composition.md#resolve-related-entries), related lookups can continue after a page request returns.
