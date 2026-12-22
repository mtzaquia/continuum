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

## What happens during reset

These [unreleased changes](../CHANGELOG.md#unreleased) apply to this checkout. In 3.0.0-beta.9, reset waits for an active commit before clearing memory and can restore the previous publication on failure.

1. When the bucket starts a reset on the main actor, it clears the value, error, freshness and cursor and cancels outstanding reads and fetches in the same turn. A direct or mapped read now sees `.unavailable`. Older requests lose permission to publish.
2. Any reserved write finishes. If an interrupted optimistic edit reached storage, the bucket first attempts to undo that write so a store that retains rows can keep its committed data. The bucket then sends `.reset` to the store.
3. New loads and mutations wait for cleanup to finish. They follow their normal policies even if cleanup failed. [Operation ordering](operation-ordering.md)

An explicit `reset()` throws on failure. A signal-triggered reset has no caller to catch the error, and the subscription stays active for the next event. Neither path restores the old snapshot or puts the reset failure in `bucket.error`.

For example, suppose a profile store fails to delete Alice’s rows. The bucket stays empty until another operation publishes a value. A `.local` load queued during reset can read Alice’s profile as soon as cleanup ends. An automatic load can read it too.

A call cancelled before reset starts leaves the bucket untouched. Cancellation after clearing never restores the old publication or undoes a committed reset.

Reset also revokes pending mutations. An endpoint that was already running can still succeed and return its output. Its response cannot start a refresh or publish a confirmation into the new session.

A reset alone cannot guarantee deletion from a custom store. An explicit `.replace(.unavailable)` requests removal. [Write requests](persistence.md#return-the-stored-snapshot)

## Observe application events

Delivery is asynchronous. Posting a notification or yielding an event can return while the old value is still visible. Each bucket [clears its state](#what-happens-during-reset) when it handles the event on the main actor.

For an account switch, [scope storage by account](partitioning.md) and stop submitting old-session work. If you reuse a bucket, call `try await bucket.reset()` and wait for success before allowing new loads. If it throws, handle the storage failure first.

Pass a sendable event-sequence factory to the local source. Each bucket calls the factory once and handles one event at a time.

| Local source | Where to pass the signal | Effect |
| --- | --- | --- |
| In-memory snapshot or feed | `.inMemory(invalidationSignal: sessionChanges)` | Clear the snapshot and any cursor. |
| [Custom snapshot or page store](persistence.md) | `.read(invalidationSignal: sessionChanges) { … } write: { … }` | Clear the snapshot and any cursor, then send `.reset` to the store. |
| [Local page query](pagination.md#read-pages-from-a-database) | `.initial(invalidationSignal: sessionChanges) { … } next: { … }` | Discard the loaded rows and cursor. The database stays intact. |

For example, use the same event factory for a custom profile store and a local message query. Each subscription needs its own stream of events.

```swift
import Continuum
import Foundation

let sessionChanges = { @Sendable in
  NotificationCenter.default.notifications(named: Notification.Name("accountDidChange"))
}

let profile = Bucket(
  Profile.self,
  local: .read(invalidationSignal: sessionChanges) {
    try await store.read()
  } write: { request in
    try await store.write(request)
  }
)

let messages = Bucket(
  local: .initial(invalidationSignal: sessionChanges) {
    try await database.messages(limit: 50)
  } next: { cursor in
    try await database.messages(before: cursor, limit: 50)
  }
)
```

When the server supplies pages with `remote: .initial { … } next: { … }`, pass the signal to the [local page store](pagination.md#store-pages-yourself). Its `write:` closure decides whether to keep or delete rows on `.reset`. Return `.unavailable` in either case.

Sequence completion or an iteration error ends the subscription. To see reset and iteration failures in a Debug build, enable [diagnostics](diagnostics.md) with `Continuum.debug = .normal` or `.trace`.

Use `load(using: .local)` to read updated local data on any bucket. A plain `load()` reuses a fresh publication.

## Understand observable resets

If an active iterator already received a value or error, it receives a clearing update before a replacement, even when Swift Observation coalesces the changes. The clearing update carries `.unavailable` and no error. Updates buffered before reset remain in an existing iterator. A new iterator starts from current state. Required inputs propagate resets through compositions. Optional inputs supply `nil` while unavailable. [Composition outcomes](composition.md#observe-outcomes-and-resets)
