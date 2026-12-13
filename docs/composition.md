# Compose live values

A `Composition` derives an observable, asynchronously iterable result from current inputs. Create and access it on the main actor. Retain it for as long as the feature needs the result.

A composition reads all its inputs when you create it. Whenever Swift Observation reports a change, it reads their latest values and errors together. If every required input has a value, it runs `transform` and publishes one `Update`. Otherwise the result is unavailable and still reports any input errors.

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

Only the declared inputs establish dependencies. For example, `Input { preferences.currencyCode }` makes currency changes update the overview. Reading the currency inside `transform` or `mapFailures` alone leaves it unchanged until a declared input changes.

The builder selects conditional branches at construction. Both sides of `if/else` supply the same types in order. An `if` without `else` makes each input in that branch optional.

## Load the composition

```swift
await overview.load(using: .remoteWhenAvailable)
```

| Composition policy | How bucket inputs load |
| --- | --- |
| `.automatic` | Reuse fresh publications, refresh stale snapshots directly from remote, and read local storage first for unloaded buckets. |
| `.local` | Read local data regardless of freshness. A local miss leaves the input unavailable. |
| `.remoteWhenAvailable` | Fetch directly from the remote source when the bucket has one. Read local data for local-only buckets. |

`load(using:)` loads independent sources concurrently. Each top-level call asks each participating source to load once, even across nested compositions. For example, if two sections use the same profile bucket, both wait for its refresh. If the second section reaches the bucket after the refresh succeeds or fails, it uses that outcome. A new call can retry the source.

`isLoading` stays true while one or more calls are active. Before returning, `load` processes pending observations of the composition's inputs. A cache hit that leaves all inputs untouched skips the transform.

Cancelling a composition load propagates cancellation to its child tasks. External sources can check `Task.isCancelled`. A bucket keeps its shared fetch running, so the cancelled call can still wait for that fetch to settle. Relationship lookups continue while the input observes its root. [Cancellation and shared reads](operation-ordering.md#understand-cancellation)

Call reset, pagination, and mutations on the source that owns the data. [Bucket loading policies](loading.md)

## Observe outcomes and resets

Read `value` and `error` under Swift Observation. When you iterate a bucket or composition with `for await`, each `Update` contains both fields.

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

When a required Continuum source resets, active iterators receive a clearing event before any replacement or failure, even when Swift Observation coalesces those changes. This also applies through nested compositions. The clearing event is `.unavailable` with no error. An optional input treats reset as `nil`. For an external source, the composition clears the result when it observes unavailability with no error.

## Observe composition errors

`Composition.error` includes errors from required and optional inputs in declaration order. Nested compositions contribute their underlying errors in place, followed by any error thrown by the current transform.

A failed refresh can leave a bucket's value available. The composition runs `transform` again with that value and publishes the result alongside the error. A change to an observed property can also cause a computed input to report the same value and error again. Keep `transform` free of side effects.

When iterating, read the error from the same update as the value. A later update may already have changed `composition.error`.

`mapFailures:` receives the full list when errors are present. It defaults to an ordered `CompositionError`. Keep the mapper free of side effects.

## Resolve related entries

When posts refer to authors by ID, use `resolving` to look up each distinct author. The closure can check a bucket's published items before calling a service.

```swift
let rows = Composition {
  Input(posts).resolving(\.authorID) { id in
    if let author = try? authors[id].get() { return author }
    return try await api.author(id)
  }
} transform: { snapshot in
  snapshot.root.map { post in
    FeedRow(post: post, author: snapshot.related[post.authorID])
  }
}

await rows.load()
```

The input observes `posts` and owns one lookup per distinct author ID. Lookups run concurrently. Once all succeed, the input publishes one `ResolvedSnapshot` with the original collection as `root` and a dictionary keyed by author ID. An identified root retains ID lookup. An ordinary array retains duplicates. An empty root publishes an empty pair.

The resolver keeps results in this input. Reading `authors` inside the closure neither subscribes to changes nor writes fetched authors back. If edits to `authors` should update the rows immediately, declare `Input(authors)` separately and use its current values in the transform.

- **Load.** `rows.load()` loads the root and waits for its relationships to settle. Policies apply to the root. Even `.local` can call the API through this closure. Use `Input(posts, loads: false)` to manage root loads yourself while still resolving published posts.
- **Paginate or edit.** Call `posts.loadNext()` to advance the cursor. The page can finish before its authors arrive. Pages and edits reuse existing results and pending work for IDs still present. An ID that leaves the root is discarded.
- **Refresh.** A successful full remote load of `posts` resolves every ID again, even if the same posts return. A local cache hit reuses existing results. A complete cached pair can appear while a refresh runs.
- **Failure.** While lookups are pending or if one fails, the last complete pair stays visible. If several authors fail, the input reports the first failure in post order, regardless of which request finished first.
- **Retry.** Call `rows.load()` to retry failed lookups. The root applies its own freshness policy first. Only attempts that had already failed when the call began and are still current get retried. Overlapping calls share a retry. Retry a failed page request on `posts`.
- **Reset.** Resetting `posts` clears the pair and cancels outstanding lookups. Resetting `authors` alone leaves the pair intact.

## Observe an external source

`UpdateSource<Snapshot>` is the public input contract behind `Input(source)`. Apps and libraries can conform a main-actor observable class with a `Sendable` snapshot. Implement `loadForComposition(using:)` to respond to composition loads using the sources available to that input. Its default is a no-op for external sources that only publish updates. The source owns its fetch, reset, and subscription behavior.

```swift
import Continuum
import Observation

@MainActor
@Observable
final class UnreadCountSource: UpdateSource {
  var value: Availability<Int> { current.value }
  var error: (any Error)? { current.error }

  private var current = Update<Int>(value: .unavailable)
  private let fetch: @MainActor (CompositionLoadPolicy) async -> Update<Int>

  init(fetch: @escaping @MainActor (CompositionLoadPolicy) async -> Update<Int>) {
    self.fetch = fetch
  }

  func loadForComposition(using policy: CompositionLoadPolicy) async {
    let update = await fetch(policy)
    guard !Task.isCancelled else { return }
    current = update
  }
}

@MainActor
func makeBadge(from unreadCount: UnreadCountSource) -> Composition<String> {
  Composition { Input(unreadCount) } transform: { String($0) }
}
```

Custom sources provide both `value` and `error`. This example stores an `Update` privately. Sources that store the two properties separately can expose them directly. A source that never fails can return `nil` for `error`. On reset, publish `.unavailable` with no error.
