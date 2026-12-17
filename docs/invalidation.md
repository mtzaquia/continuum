# Invalidate a snapshot

Use `try await bucket.reset()` to discard the loaded state while keeping the same bucket and subscriptions. Call `await bucket.load()` when you want data again.

If the current value should stay visible until a later refresh, [mark a remote-backed bucket stale](loading.md#mark-a-bucket-stale). Use reset when the current value must be discarded.

Every bucket supports `Resetting`. A session owner can take `any Resetting` without knowing the snapshot type. A test fixture can retain `any Source<Profile> & Resetting` and expose the same instance to a screen as `any Source<Profile>`. The screen can observe and load the profile while the fixture controls reset. A composition observes resets of its inputs.

## Choose what survives a reset

| Storage | Effect of a successful reset |
| --- | --- |
| In memory | Discard the snapshot. A construction seed is never reapplied. |
| Local page query | Discard the loaded rows and cursor. The database is untouched. |
| Custom `write:` closure | Handle `.reset` and return `.unavailable`. Retain the rows for the next read or delete them. |

Reset waits for any active commit, cancels older reads and clears the value, error, freshness and cursor before asking storage to reset. If an interrupted optimistic edit reached storage, the bucket first attempts to restore the previous stored value. If reset fails, it throws and restores the prior committed state while it still owns the bucket. [Operation ordering](operation-ordering.md)

Reset also revokes pending mutations. An endpoint that was already running can still succeed and return its output. Its response cannot start a refresh or publish a confirmation into the new session. If a refresh has already started, reset supersedes it unless a local write has begun.

A reset alone cannot guarantee deletion from a custom store. An explicit `.replace(.unavailable)` requests removal. [Write requests](persistence.md#return-the-stored-snapshot)

## Observe application events

Pass a sendable event-sequence factory to `.inMemory(invalidationSignal:)`. Each event resets that bucket. A subsequent load can fetch a replacement. For a [local page query](pagination.md#read-pages-from-a-database), pass the same factory to `local: .initial(invalidationSignal:)`. Invalidation clears the loaded rows and cursor while leaving the database intact.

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

If an active iterator already received a value or error, it receives a clearing update before a replacement, even when Swift Observation coalesces the changes. The clearing update carries `.unavailable` and no error. A new iterator starts from current state. Required inputs propagate resets through compositions. Optional inputs supply `nil` while unavailable. [Composition outcomes](composition.md#observe-outcomes-and-resets)
