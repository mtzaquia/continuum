# Invalidate a snapshot

Use `try await bucket.reset()` to discard the snapshot. Reset waits for any local commit, then publishes `.unavailable` with no error, clears freshness and the cursor, and supersedes older fetches before it clears storage. A custom store receives `.unavailable` for a snapshot source or `.clear` for a paginated source and returns `.unavailable`. A failed reset throws and restores the prior committed publication and load error. If it interrupted a persisted optimistic edit, Continuum also attempts to undo that edit in storage. [Operation ordering](operation-ordering.md)

## Observe application events

Pass a sendable event-sequence factory to `LocalSource.inMemory(invalidationSignal:)`. Each event resets that bucket. A subsequent load can fetch a replacement.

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

For a custom source, call `reset()` explicitly to clear storage. Use `load(using: .local)` to read updated local data on any bucket. A plain `load()` reuses a fresh publication.

## Understand observable resets

A bucket iterator can coalesce a reset and a replacement into the replacement result. Compositions preserve required Continuum input resets across that coalescing. [Composition outcomes](composition.md#observe-outcomes-and-resets)
