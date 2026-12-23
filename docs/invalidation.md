# Invalidate a snapshot

Use `invalidationKey:` when a change in app state makes a bucket’s data invalid. Call `try await bucket.reset()` when you need to wait for cleanup or handle a storage error. To keep the current value visible until a later refresh, [mark a remote-backed bucket stale](loading.md#mark-a-bucket-stale).

Bucket keys are available starting in [3.0.0-beta.10](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.10/CHANGELOG.md#300-beta10). For 3.0.0-beta.9, see the [event-based API](https://github.com/mtzaquia/continuum/blob/v3.0.0-beta.9/docs/invalidation.md).

## Choose an invalidation key

Pass a closure to `Bucket` after the optional `name:` and before `local:` or `remote:`. The first key establishes the starting state. A different key clears the bucket. It never starts a load or reapplies an in-memory seed.

Advance a generation whenever a session ends, even if the same person signs in again. Here a profile name and the first page of messages are both available before the session ends.

```swift
import Continuum
import Observation

@MainActor @Observable
final class Session {
  var generation = 0
}

@MainActor
func demonstrateSessionChange() async {
  let session = Session()
  let sessionKey = { @MainActor in session.generation }
  let profile = Bucket(
    String.self,
    invalidationKey: sessionKey,
    local: .inMemory(initialValue: .available("Alice"))
  )
  let messages = Bucket(
    [String].self,
    invalidationKey: sessionKey,
    remote: .initial {
      Page(value: ["Hello"], next: 2)
    } next: { page in
      Page(value: ["Page \(page)"], next: nil)
    }
  )

  await messages.load()
  assert(profile.isLoaded && messages.pagination.hasNextPage)

  session.generation += 1
  // Both reads check the new key in the same main-actor turn.
  assert(!profile.isLoaded)
  assert(!messages.isLoaded && !messages.pagination.hasNextPage)
}
```

Each bucket tracks the shared closure independently. The same parameter works with custom stores, named mutations and [partitions](partitioning.md). A mapped bucket uses the original bucket’s key.

- Return a stable `Equatable` value. Read a value property such as `session.accountID`. Returning a mutable session object can leave the old and new keys pointing at the same instance. An optional account ID works when only the current account matters. Equal values preserve the snapshot. A change of concrete key type counts as a change.
- Use a generation or a stored session UUID if every session transition matters. If an ID changes from A to B and back to A between checks, the bucket can see A both times.
- Keep the closure cheap, pure and independent of the bucket. It runs synchronously on the main actor and can run several times during one operation. Avoid generating a new UUID on each read.
- Make every dependency observable for proactive checks while idle. Swift Observation schedules a main-actor check. A plain property can only be checked when the bucket or a derived source accesses it.

The synchronous check sees the value the key returns **at that instant**. A `willSet` callback on the session itself can still see the previous generation. Once the assignment returns, reading the bucket checks the new generation without waiting for Observation. Changing the key does not cancel the caller’s task or retract values the caller already copied.

When migrating from beta.9, remove `invalidationSignal:` from the local source. Read the underlying state in the bucket’s key closure. If the application only receives events, advance an observable generation in its event handler or call `reset()` directly. The bucket can only react once the application updates that state.

## What happens during reset

A detected key change and an explicit reset follow the same ordering. A load that first detects the change is new work. It waits for cleanup and then runs.

1. The bucket clears the snapshot, error, freshness and cursor in the main-actor turn that detects the change. It cancels older reads and fetches and revokes queued mutations. A direct, mapped or indexed read now sees `.unavailable`. Superseded snapshot calls return normally and page calls throw `CancellationError`.
2. A reserved write finishes without publishing its result. If an interrupted optimistic edit reached storage, the bucket attempts to undo it before sending `.reset` to the store. A running endpoint can still return its output, but its response cannot start a refresh or publish a confirmation.
3. New loads and mutations wait for cleanup. They follow their normal policies even if cleanup failed. Cancellation is cooperative, so slow storage can delay the next operation. [Operation ordering](operation-ordering.md)

A second reset supersedes the first. The newer reset takes over any pending rollback and waits for reserved writes. An explicit `reset()` always requests cleanup, even when the key is equal. Calling it after a key change has already started a reset can therefore request another write.

A failed reset never restores the old publication or puts the reset failure in `bucket.error`. An explicit reset throws to the caller. A key change has no waiting caller. Use [Debug diagnostics](diagnostics.md) to inspect the failure. The same key does not retry automatically. A later key change or explicit reset can retry.

Cancelling an explicit reset before it starts leaves the bucket untouched. Cancellation after clearing never restores the old publication or undoes a committed reset.

## Choose what survives a reset

| Storage | Effect of a successful reset |
| --- | --- |
| In memory | Discard the snapshot. A construction seed is never reapplied. |
| Local page query | Discard the loaded rows and cursor. The database is untouched. |
| Custom snapshot or page store | Handle `.reset` and return `.unavailable`. Retain the rows for the next read or delete them. |

**A key change does not guarantee deletion.** A load queued during reset can read retained rows as soon as cleanup ends. For example, if a profile store fails to delete Alice’s rows, a local or automatic load can read Alice’s profile again. [Write requests](persistence.md#return-the-stored-snapshot)

For an account switch, [scope each storage address to the account](partitioning.md). Capture the account in the store and endpoint closures so a delayed write still targets the intended account. Stop submitting old-session work. A saved mutation such as `let save = profile.save` uses the queue in effect when called. If cleanup must succeed before a reused bucket can load again, keep new loads paused in the application and await `try await bucket.reset()`. Handle any failure before allowing those loads.

Every bucket supports `Resetting`. A session owner can take `any Resetting` without knowing the snapshot type. A screen can use the same instance as `any Source<Profile>` to observe and load the profile.

## Understand observable resets

An active iterator that already received an outcome receives a clearing update before a replacement, even when Swift Observation coalesces the changes. The update carries `.unavailable` and no error. Updates already buffered remain in the iterator. End the old subscription at an account boundary if those values must never reach the next screen. A new iterator starts from current state.

[Compositions](composition.md#observe-outcomes-and-resets) check keys from built-in `Input(source)` dependencies before returning cached values or errors. Required inputs propagate resets. Optional inputs supply `nil` while unavailable.
