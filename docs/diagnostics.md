# Diagnose a Continuum operation

In Console, filter by subsystem `eu.lelfe.continuum`. Failed confirmation and rollback writes appear as errors in every build. For the surrounding sequence of events, enable debug messages in Console and set `Continuum.debug` at app startup.

```swift
import Continuum

#if DEBUG
Continuum.debug = .normal
#endif
```

The process-wide setting is safe to access from any concurrency domain.

| Level | Optional output in Debug |
| --- | --- |
| `.off` | Default. Only the always-on errors below remain. |
| `.normal` | Requests, cache decisions, shared work, cancellations, failures and outcomes. |
| `.trace` | Normal output plus configuration, source attempts, writes, mutation steps, composition evaluations and individual relationship lookups. |

## Investigate a persistence error

These two messages use `Logger.error` in the `persistence` category, even in Release or with `Continuum.debug = .off`. Both indicate that local storage may disagree with the published value.

| Message | What happened | What to check |
| --- | --- | --- |
| `persist-confirmation failed` | The endpoint succeeded. Saving its confirmation failed. The caller still receives the output and `bucket.error` stays unchanged. | Check the store’s replacement write. The next automatic load refreshes the stale bucket. Repeating the mutation could duplicate the server action. |
| `rollback failed` | The store could not restore a previous snapshot, for example after the server rejected an optimistic edit. | Check the stored value before relying on it again. The caller still receives the original mutation error. A reset can also fail while restoring a previous write. |

An initial write failure, a rejected endpoint, or a failed refresh follows the usual [mutation error rules](remote-mutations.md#handle-mutation-results). These failures use optional diagnostics. A store that throws `CancellationError` while saving a confirmation or restoring storage still triggers the corresponding persistence error.

## Follow an operation

Look for the same operation ID across categories. Here are selected lines from a rename whose endpoint succeeded and whose confirmation failed to save.

```text
[mutation][A755BC57] ⇢ requested rename bucket="posts" instance=91EAF870 queued=false
[mutation][A755BC57] • published optimistic edit bucket="posts" instance=91EAF870
[mutation][A755BC57] • published confirmation bucket="posts" instance=91EAF870
[persistence][A755BC57] ✗ persist-confirmation failed instance=91EAF870 error=StoreError
[mutation][A755BC57] ✓ completed rename bucket="posts" instance=91EAF870 count=14 established=true
```

The completion refers to the mutation. The persistence error explains why the next automatic load validates the snapshot again. Use the instance ID to follow that bucket across calls. Each partition has its own instance.

- **Loads and pages.** Filter by `load`, `pagination` and `operation`. Joined requests identify the active operation. Supersession identifies its replacement. A caller can stop waiting while the shared work continues. Calling `loadNext()` too early reports a missing initial load.
- **Freshness.** The `lifecycle` event shows storage and `staleAfter` in seconds, or `unlimited`. A load can report `freshness=stale reason=explicit` after `markStale()`, a successful remote mutation or a failed confirmation write. [Freshness rules](loading.md#mark-a-bucket-stale)
- **Edits and resets.** Check `mutation`, `persistence` and `invalidation`. At `.normal`, `invalidation key changed` records detection. Follow the same operation ID to see whether cleanup completed or failed. A [key-triggered reset failure](invalidation.md#what-happens-during-reset) leaves `bucket.error` empty. Trace shows skipped edits, acknowledgments, confirmations, rollbacks and refreshes. Stored mutation properties use their Swift names when available. The fallback is `mutate`.
- **Derived values.** A `composition` load shares its operation ID with the work it starts. Check `available` and `errors` together. A transform failure includes its error type. Each `relationship` lookup gets a generated attempt ID. A retry gets a new ID and `retry=true`. Observation can trigger new work outside an explicit load.

## Know what is logged

Optional diagnostics use `Logger.debug` and compile out of Release. They include bucket names, generated identifiers, counts, policies and error types. Use stable labels such as `name: "posts"`. Keep personal data out of bucket names.

Always-on errors omit bucket names. In Debug they include generated identifiers for correlation. In Release they report only the failed write and error type. Neither path logs snapshot contents, mutation arguments or results, partition or invalidation keys, related IDs, cursors or free-form error descriptions.

[Persistence](persistence.md) · [Operation ordering](operation-ordering.md) · [Composition](composition.md)
