# Invalidate a snapshot

Use `try await bucket.reset()` to discard the snapshot. Reset waits for any local commit, then publishes `.unavailable` with no error, clears freshness and the cursor, and supersedes older fetches before asking storage to reset. In-memory storage drops the snapshot. A custom store receives `.reset` and returns `.unavailable` whether it keeps or removes the underlying data. A later load can read retained rows. A failed reset throws and restores the prior committed publication and load error. When reset interrupts a persisted optimistic edit, Continuum restores the prior stored value before sending `.reset`. [Operation ordering](operation-ordering.md)

## Observe application events

Pass a sendable event-sequence factory to `LocalSource.inMemory(invalidationSignal:)`. Each event resets that bucket. A subsequent load can fetch a replacement. For a [local page query](pagination.md#read-pages-from-a-database), pass the same factory to `local: .initial(invalidationSignal:)`. Invalidation clears the loaded rows and cursor while leaving the database intact.

```swift
import Continuum
import Foundation

let posts = Bucket(
  IdentifiedArrayOf<Post>.self,
  local: .inMemory(invalidationSignal: {
    NotificationCenter.default.notifications(named: Notification.Name("accountDidChange"))
  }),
  remote: .snapshot { IdentifiedArrayOf(uniqueElements: try await client.posts()) }
)
```

Each created bucket subscribes for its lifetime. A reset failure is logged and later events can retry. Sequence completion ends the subscription, and an iteration failure is logged and ends it. [Diagnostics](diagnostics.md)

For a session change that reuses a bucket, stop submitting old-session work and await `reset()` before exposing the next session. Event delivery is asynchronous.

For a custom source, call `reset()` explicitly to request a reset. Use `load(using: .local)` to read updated local data on any bucket. A plain `load()` reuses a fresh publication.

## Understand observable resets

A bucket iterator can coalesce a reset and a replacement into the replacement result. Compositions preserve required Continuum input resets across that coalescing. [Composition outcomes](composition.md#observe-outcomes-and-resets)
