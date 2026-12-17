# Compose live values

A `Composition` derives an observable, asynchronously iterable result from current inputs. Create and access it on the main actor. Retain it for as long as the feature needs the result.

A composition reads all its inputs when you create it. Whenever Swift Observation reports a change, it reads their latest values and errors together. If every required input has a value, the composition runs `transform`. A missing required value or a thrown transform makes the output unavailable. Input errors remain visible in either case.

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
| `Input(source)` | Observe a `Source` and ask it to load. [Policy forwarding](#load-the-composition) depends on the source. |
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

The policy travels through nested compositions to their bucket inputs, even when a bucket is passed as `any Source<Profile>`.

**Custom sources receive `load()` for every policy.** If `Input(source)` wraps your own `Source` conformance, `.remoteWhenAvailable` can reuse cached data and `.local` can still make a network request. This also applies to custom sources that conform to `LocalLoading` or `RemoteLoading`. [Pass a load closure](#forward-a-policy-to-a-custom-source) to make the choice explicit.

For a [local page query](pagination.md#read-pages-from-a-database), `.automatic` keeps the loaded rows. Both `.local` and `.remoteWhenAvailable` restart at page one.

`load(using:)` loads independent sources concurrently. Each top-level call asks each participating source to load once, even across nested compositions. For example, if two sections use the same profile bucket, both wait for its refresh. If the second section reaches the bucket after the refresh succeeds or fails, it uses that outcome. A new call can retry the source.

`composition.isLoading` tracks calls to load the composition. An independent bucket refresh can change the output while this flag stays false. Before returning, `load` processes pending observations of the composition's inputs. A cache hit that leaves all inputs untouched skips the transform.

Cancelling a composition load propagates cancellation to its child tasks. The composition stops waiting for buckets and relationship lookups. A bucket can still publish a result and update the composition after the cancelled call returns. Relationship lookups continue while the input observes its root. External load closures run in the composition's task group, so the call still waits for them to return. Check `Task.isCancelled` in custom work that should stop promptly. [Cancellation and shared reads](operation-ordering.md#understand-cancellation)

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

When a required Continuum source resets, active iterators with a prior outcome receive a clearing event before any replacement or failure, even when Swift Observation coalesces those changes. This also applies through nested compositions. The clearing event is `.unavailable` with no error. An optional input treats reset as `nil`. For an external source, the composition clears the result when it observes unavailability with no error.

## Observe composition errors

`Composition.error` includes errors from required and optional inputs in declaration order. Nested compositions contribute their underlying errors in place, followed by any error thrown by the current transform.

A failed refresh can leave a bucket's value available. The composition runs `transform` again with that value and publishes the result alongside the error. A change to an observed property can also cause a computed input to report the same value and error again. Keep `transform` free of side effects.

When iterating, read the error from the same update as the value. A later update may already have changed `composition.error`.

`mapFailures:` receives the full list when errors are present. The default `CompositionError.errors` preserves order. Its localized description comes from the first error. A parent composition reads the child’s underlying list even if the child maps it to a custom error. Keep the mapper free of side effects.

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

The input observes `posts` and owns one lookup per distinct author ID. Lookups can start as soon as the root has a value, even before `rows.load()`. Lookups run concurrently. Once all succeed, the input publishes one `ResolvedSnapshot` with the original collection as `root` and a dictionary keyed by author ID. An identified root retains ID lookup. An ordinary array retains duplicates. An empty root publishes an empty pair.

The resolver keeps results in this input. Reading `authors` inside the closure neither subscribes to changes nor writes fetched authors back. If edits to `authors` should update the rows immediately, declare `Input(authors)` separately and use its current values in the transform.

- **Load.** `rows.load()` loads the root and waits for its relationships to settle. Policies apply to the root. Even `.local` can call the API through this closure. Use `Input(posts, loads: false)` to manage root loads yourself while still resolving published posts. To keep this input offline, provide a resolver that only reads local data.
- **Paginate or edit.** Call `posts.loadNext()` to advance the cursor. The page can finish before its authors arrive. Pages, local edits and optimistic confirmations reuse existing results and pending work for IDs still present. An ID that leaves the root is discarded.
- **Refresh.** A successful full remote load or local page restart resolves every ID again, even if the same posts return. This includes the refresh after a [remote mutation](remote-mutations.md#run-an-endpoint-and-refresh). The mutation waits for the root load. Related lookups can still be running when it returns. A local cache hit reuses existing results. A complete cached pair can appear while a refresh runs.
- **Failure.** While lookups are pending or if one fails, the last complete pair stays visible. If several authors fail, the input reports the first failure in post order, regardless of which request finished first.
- **Retry.** Call `rows.load()` to retry failed lookups. The root applies its own freshness policy first. Only attempts that had already failed when the call began and are still current get retried. Overlapping calls share a retry. Retry a failed page request on `posts`.
- **Reset.** Resetting `posts` clears the pair and cancels outstanding lookups. Resetting `authors` alone leaves the pair intact.

## Observe an external source

Use `Input { session.user }` to read a plain observable expression. Use `Input(update:)` when the input can be unavailable or carry an error. Add a `load:` closure to participate in composition loads.

```swift
import Continuum
import Observation

@MainActor @Observable
final class UnreadCount {
  var current = Update<Int>(value: .unavailable)
}

@MainActor
func makeBadge(
  from count: UnreadCount,
  fetch: @escaping @MainActor (CompositionLoadPolicy) async -> Update<Int>
) -> Composition<String> {
  Composition {
    Input(id: count, update: { count.current }) { policy in
      let result = await fetch(policy)
      guard !Task.isCancelled else { return }
      count.current = result
    }
  } transform: { String($0) }
}
```

Read observable properties inside `update:`. An unavailable value with no error signals a reset. The external object owns its loading and subscriptions.

Pass the same object as `id:` to share one load across branches of a composition. Only one of those closures runs, so use a separate identity for each independent request. Without an ID, each separately constructed input loads independently.

## Forward a policy to a custom source

Suppose `profiles` is your own `Source<Profile>` and also implements `load(using: CompositionLoadPolicy)`. Pass the concrete object to the closures so Swift can call that overload.

```swift
let profile = Composition {
  Input(id: profiles, update: {
    Update(value: profiles.value, error: profiles.error)
  }) { policy in
    await profiles.load(using: policy)
  }
} transform: { $0 }

await profile.load(using: .remoteWhenAvailable)
```

The closure receives the requested policy. Your implementation decides how to honour it. Use the same adapter everywhere that shares this identity in a composition. Mixing `Input(profiles)` and the adapter under the same ID lets whichever branch loads first decide how to load. To observe without requesting a load, use `Input(profiles, loads: false)`.

## Map a source to another type

Use `MappedSource` when callers need the same data under another type, such as a domain model in place of a transport model. It holds no snapshot. The upstream source keeps the cache, freshness and cursor.

```swift
let profile: any Source<Profile> & RemoteLoading = MappedSource(api.profile) { Profile($0) }
let feed: any Source<[Post]> & RemoteLoading & Paginating = MappedSource(api.posts) { $0.map(Post.init) }

await profile.load(using: .remote)
try await feed.loadNext()
```

A mapped source offers each capability its upstream has: `LocalLoading` or `RemoteLoading`, `Paginating` and `Resetting`. Every call reaches the upstream. `isLoading` and `pagination` are the upstream's. `error` is the upstream's error unchanged. A throwing transform makes the value unavailable and reports the thrown error. If both fail, `error` is a `CompositionError`.

The transform runs once for each upstream change. Updates made elsewhere arrive asynchronously, as in any composition. A load, page, reset or mutation made through the mapped source publishes its result before the call returns.

A mapped source can be an `Input`. The composition forwards its load policy to the upstream.

To offer mutations in the mapped type, pass a mutation set whose `Snapshot` is the mapped type. [Forward each operation](remote-mutations.md#forward-to-another-bucket) to the upstream's own mutation.

```swift
let posts = MappedSource(
  api.posts,
  mutations: PostMutations(
    create: .forward { draft in Post(try await api.posts.mutations.create(PostBody(draft))) },
    delete: .remote { id in try await service.delete(id) }
  )
) { $0.map(Post.init) }
```

The mapped source cannot write the upstream snapshot. It skips the local edit of an optimistic `.update { … } remote: { … }` and still calls its endpoint, as an unloaded bucket does. A `.remote` operation refreshes the upstream after its endpoint succeeds. Calls start immediately. Forwarded operations keep the upstream bucket's order.
