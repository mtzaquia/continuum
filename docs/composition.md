# Compose live values

A `Composition` derives an observable, asynchronously iterable result from current inputs. Create and access it on the main actor. Retain it for as long as the feature needs the result.

## Declare inputs

```swift
let overview = Composition {
  Input(repo.card)
  Input(repo.fundingSources[cardID]).optional()
  Input { preferences.currencyCode }
} transform: { card, sources, currency in
  CardOverview(card: card, sources: sources ?? [], currency: currency)
}
```

| Input | Behavior |
| --- | --- |
| `Input(source)` | Observe an `UpdateSource` and forward composition load requests to it. |
| `Input(source, loads: false)` | Observe a source without loading it through this input. |
| `Input { expression }` | Read an always-available value and track the observable properties it reads. |
| `.optional()` | Supply the available value, or `nil` when the input is unavailable. Any input error still contributes to `Composition.error`. |

An available required input supplies its value, including an empty collection or a domain `nil`. An unavailable required input makes the output unavailable. The input's error can be reported with either availability state. `.optional()` keeps a single optional layer when the value is already optional.

The builder selects conditional branches at construction. Both sides of `if/else` supply the same types in order. An `if` without `else` makes each input in that branch optional.

## Load the composition

```swift
await overview.load(using: .remoteWhenAvailable)
```

| Composition policy | How bucket inputs load |
| --- | --- |
| `.automatic` | Reuse fresh local data. Fetch remotely on a miss or when validation is due, when the bucket has a remote source. A stale local snapshot can stay visible during the refresh. |
| `.local` | Read local data regardless of freshness. A local miss leaves the input unavailable. |
| `.remoteWhenAvailable` | Fetch directly from the remote source when the bucket has one. Read local data for local-only buckets. |

`load(using:)` loads independent sources concurrently. The same source loads once per top-level call, even across nested compositions. `isLoading` stays true while one or more calls are active. Before returning, `load` processes pending observations of the composition's inputs. When only errors change, it can update `error` without rerunning the transform.

Call reset, pagination, entry loading, and mutations on the source that owns the data. [Bucket loading policies](loading.md)

## Observe outcomes and resets

Read `latest` under Swift Observation or iterate a bucket or composition with `for await`.

```swift
for await update in overview {
  switch update.value {
  case .available(let value): render(value)
  case .unavailable: clear()
  }
  showError(update.error)
}
```

Each iterator starts with the current update if a value or error is present. Initial unavailability without an error is silent. An error produces an update and iteration continues. Swift Observation can coalesce changes. [Ownership and buffering](resource-lifetime.md)

A required Continuum source's reset clears the prior composed result even when the reset and its replacement coalesce. The clearing event is `.unavailable` with no error. An optional input treats reset as `nil`. For an external source, the composition clears the result when it observes unavailability with no error.

## Observe composition errors

`Composition.error` exposes the same mapped error as `latest.error`. It includes errors from required and optional inputs in declaration order. Nested compositions contribute their underlying errors in place, followed by any error thrown by the current transform.

An error-only change can produce an update without running the transform again. Use the error carried by the element when iterating so the error and value refer to the same emission. A source may report a new error even when it describes the same failure.

`mapFailures:` receives the full list when errors are present. It defaults to an ordered `CompositionError`. Keep the mapper free of side effects.

## Resolve related entries

Use `Input(root).resolving(_:from:)` when a collection refers to entries in an indexed bucket.

```swift
let rows = Composition {
  Input(posts).resolving(\.authorID, from: authors)
} transform: { snapshot in
  snapshot.root.map { post in
    FeedRow(post: post, author: snapshot.related[post.authorID])
  }
}

await rows.load()
```

The root array supplies row order. The dictionary supplies authors by ID. `FeedRow` in this example accepts an optional author because a Swift dictionary subscript returns an optional.

The input reuses matching entries in the related bucket, including a selected partition. It checks local storage for missing IDs and can fetch them remotely when the source provides `loadEntry:`. Distinct missing IDs load concurrently. An entry absent from local storage with no remote entry loader reports `ContinuumError.missingLocalData`. The input publishes the root and related entries together.

- Call `posts.loadNext()` to advance the cursor. The complete pair updates as related lookups finish. A failed page is retried on `posts`.
- Call `rows.load()` to load the root and settle or retry missing entries. The root applies its own load policy, including freshness for `.automatic`. A cached root can publish during a refresh as soon as its related entries are available. New lookups start after the root load settles. The load waits for the resulting pair to settle, including when another page arrives during lookup. Use `Input(root, loads: false)` to observe the root and resolve related entries while managing the root's loads separately.
- A `.local` load resolves missing related entries from the local store. With `.remoteWhenAvailable`, the root follows its source policy, while the relationship reuses available entries and can fetch missing IDs through its entry loader.
- A lookup failure leaves the prior complete pair visible and appears in `rows.error`. This includes cancellation when a related-bucket mutation or reload interrupts a lookup for an entry that is still missing. The related bucket's `error` reflects its snapshot and page loads. Without a complete pair, a required input fails the composition. Use `.optional()` if the transform can accept a missing pair. Reset either bucket to invalidate the pair. After a related-bucket reset, call `rows.load()` to resolve the current root again.

## Observe an external source

`UpdateSource<Snapshot>` is the public input contract behind `Input(source)`. Apps and libraries can conform a main-actor observable class with a `Sendable` snapshot. Implement `loadForComposition(using:)` to respond to composition loads using the sources available to that input. Its default is a no-op for external sources that only publish updates. The source owns its fetch, reset, and subscription behavior.

```swift
import Continuum
import Observation

@MainActor
@Observable
final class UnreadCountSource: UpdateSource {
  private(set) var latest = Update<Int>(value: .unavailable)
  private let fetch: @MainActor (CompositionLoadPolicy) async -> Update<Int>

  init(fetch: @escaping @MainActor (CompositionLoadPolicy) async -> Update<Int>) {
    self.fetch = fetch
  }

  func loadForComposition(using policy: CompositionLoadPolicy) async {
    let update = await fetch(policy)
    guard !Task.isCancelled else { return }
    latest = update
  }
}

@MainActor
func makeBadge(from unreadCount: UnreadCountSource) -> Composition<String> {
  Composition { Input(unreadCount) } transform: { String($0) }
}
```

`availability` and `error` default to the corresponding fields of `latest`. If the source stores them separately, expose those properties directly so observers can track the value without tracking errors. Build `latest` from the same fields. On reset, publish `.unavailable` with no error.
