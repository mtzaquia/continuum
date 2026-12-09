# Invalidate a snapshot

Use `try await bucket.reset()` to discard the snapshot. Reset publishes `.reset`, clears the load error, freshness, and cursor, and supersedes older work before it clears storage. Custom storage receives `nil` through `persist:`. A failed reset throws, restores the prior publication and load error, and attempts to restore storage while it owns the snapshot. [Operation ordering](operation-ordering.md)

## Observe application events

Pass a sendable event-sequence factory to `LocalSource.inMemory(invalidationSignal:)`. Each event resets that bucket. A subsequent load can fetch a replacement.

```swift
import Continuum
import Foundation

let posts = Bucket(IndexedKey<Post.ID, Post>("posts")) {
  LocalSource.inMemory(invalidationSignal: {
    NotificationCenter.default.notifications(named: Notification.Name("accountDidChange"))
  })
  RemoteSource { try await client.posts() }
}
```

Each created bucket subscribes for its lifetime. A reset failure is logged and later events can retry. Sequence completion ends the subscription, and an iteration failure is logged and ends it. [Diagnostics](diagnostics.md)

For a session change that reuses a bucket, stop submitting old-session work and await `reset()` before exposing the next session. Event delivery is asynchronous.

For a custom source, call `reset()` explicitly to clear storage or `load(using: .local)` to read updated data. Existing standalone `InvalidationSignal` expressions still reset the bucket and are deprecated.

## Understand observable resets

A bucket iterator can coalesce a reset and a replacement into the replacement result. Compositions preserve required Continuum input resets across that coalescing. [Composition outcomes](composition.md#observe-outcomes-and-resets)
