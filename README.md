# 🎞️ Continuum

Continuum is a Swift library for loading, observing and editing shared data. Keep one bucket for the data several screens need. A refresh can fail while the last successful value stays on screen.

- A **bucket** owns one snapshot, such as a profile or an ordered list of posts. Its sources decide how to read, fetch and store data.
- **`Partitioned`** creates a bucket on first access to each key. Use it when each account, filter or shelf needs independent state.
- **`Mapped`** lets an app read a shared bucket as a domain model. The app can adapt individual mutation calls while the shared library owns the endpoints.
- A **composition** derives a live result from several inputs. It observes their values and errors and can load them together.

```swift
await posts.load()
if case .available(let items) = posts.value { showPosts(items) }
if let error = posts.error { showRefreshError(error) }
```

## Install

Continuum requires Swift tools 6.3 and supports iOS 17+ and macOS 14+. Link the `Continuum` product to your target. The examples below use this checkout.

| Version | Swift Package Manager dependency | Guide |
| --- | --- | --- |
| This checkout | `.package(path: "../Continuum")` for a sibling checkout | [Five-minute start](#five-minute-start) |
| 3.0 prerelease | `.package(url: "https://github.com/mtzaquia/continuum.git", exact: "3.0.0-beta.7")` | [Beta.7 guide](https://github.com/mtzaquia/continuum/tree/v3.0.0-beta.7#readme) |
| Stable 2.x | `.package(url: "https://github.com/mtzaquia/continuum.git", from: "2.1.0")` | [2.1.0 guide](https://github.com/mtzaquia/continuum/tree/v2.1.0#readme) |

In Xcode, add the local package or use the [repository URL](https://github.com/mtzaquia/continuum) with **Exact Version** for a [published beta](https://github.com/mtzaquia/continuum/releases) or **Up to Next Major Version** for 2.1.0.

This checkout lets you call `try await posts.create(draft)` directly. Published beta.6 and beta.7 use `try await posts.mutations.create(draft)`. See [Migrate from beta.7](docs/migrating-from-beta-7.md) for saved calls, custom conformances and name collisions.

Still on [beta.5](https://github.com/mtzaquia/continuum/tree/v3.0.0-beta.5#readme)? The [beta.6 migration guide](docs/migrating-from-beta-5.md) covers named mutations, direct outputs and `markStale()`. For earlier betas, start with the guide for [beta.4](docs/migrating-from-beta-4.md), [beta.3](docs/migrating-from-beta-3.md) or [beta.2](docs/migrating-from-beta-2.md).

## Five-minute start

A bucket loads posts and a composition turns them into titles. Call `await showPostTitles()` from an async context. Replace the sample data in `.snapshot` with your client call when you're ready.

```swift
import Continuum

nonisolated struct Post: Identifiable, Sendable {
  let id: Int
  let title: String
}

@MainActor
func showPostTitles() async {
  let posts = Bucket(
    IdentifiedArrayOf<Post>.self,
    remote: .snapshot { [Post(id: 1, title: "Hello, Continuum")] }
  )
  let titles = Composition { Input(posts) } transform: { posts in
    posts.map(\.title)
  }

  await titles.load()

  if case .available(let value) = titles.value { print(value) }
  if let error = titles.error { print(error) }
}
```

The call prints `["Hello, Continuum"]`. Loading the composition also loads `posts`. In an app, retain the bucket and composition in a feature owner. Both use Swift Observation on the main actor. When `posts` publishes a new snapshot, the composition updates the titles automatically.

## Choose a consumer API

Ask for the [capabilities](docs/loading.md#combine-capabilities) the caller uses. A refresh action can take `any RemoteLoading` alone. A screen that also displays the result can take `any Source<Profile> & RemoteLoading`.

| What the caller needs | Use |
| --- | --- |
| Display and load a bucket, mapped bucket or composition | `any Source<Snapshot>` |
| Reread a local-only bucket | `any LocalLoading` |
| Choose a local read, refresh remotely or mark a remote-backed bucket stale | `any RemoteLoading` |
| Display and page through a collection | `any Source<Posts> & Paginating` |
| Submit an edit | `any Mutating<PostMutations>` |
| Reset a bucket | `any Resetting` |

All six capabilities are `Sendable`. You can [pass them to child tasks](docs/loading.md#refresh-sources-concurrently) while keeping bucket state on the main actor.

Read `value` and `error` independently. An empty collection or an optional `nil` can be a loaded value. Use `.unavailable` for a missing snapshot.

Each [named mutation](docs/remote-mutations.md) declares its own output. For example, `let post = try await posts.create(draft)` lets you open the new post by ID even if it lands on a later page. If the change also affects a different bucket, call [`markStale()`](docs/loading.md#mark-a-bucket-stale) on that bucket to refresh it the next time it loads.

| Operation | Where to handle failure |
| --- | --- |
| `await source.load()` | Observe `source.error` alongside `source.value`. |
| `try await feed.loadNext()` | Catch the error at the call site. Retry the same page explicitly. |
| [Remote mutation](docs/remote-mutations.md#run-an-endpoint-and-refresh) with `.remote` | Catch endpoint failures. A successful endpoint triggers a fresh load. Observe `posts.error` if that load fails. |
| [Optimistic edit](docs/remote-mutations.md#confirm-an-optimistic-edit) with `.update` and `remote:` | Catch edit, initial write and endpoint failures. If saving the confirmation fails, the call returns its output and the next automatic load refreshes the snapshot. |
| `try await bucket.reset()` | Catch the error. A failed reset restores the prior committed state while it still owns the bucket. |

## Documentation

The guides assume `import Continuum` and main-actor access. Examples use app-specific models, services and rendering functions. For a compact guide to the API and its source files, see [llms.txt](llms.txt).

- [Configure bucket sources and load data](docs/loading.md).
- [Partition a bucket](docs/partitioning.md) by account, filter, or another identity.
- [Map a shared bucket to a domain model](docs/mapping.md) and adapt individual mutation calls.
- [Compose live values](docs/composition.md), [resolve related entries](docs/composition.md#resolve-related-entries), or [observe an external source](docs/composition.md#observe-an-external-source).
- Paginate a [database query](docs/pagination.md#read-pages-from-a-database) or [remote feed](docs/pagination.md#append-pages-to-a-list) and retry a failed page.
- [Persist snapshots](docs/persistence.md), [choose remote or optimistic mutations](docs/remote-mutations.md), or [reset invalid data](docs/invalidation.md).
- [Understand ordering and cancellation](docs/operation-ordering.md), [manage lifetime](docs/resource-lifetime.md), and [inspect diagnostics](docs/diagnostics.md).

## Sample app

Open [SampleApp.xcodeproj](SampleApp/SampleApp.xcodeproj) and run the `SampleApp` scheme on an iOS simulator. The [sample](SampleApp/README.md) shows cached data during refresh, typed edits, page retries and independent partitions.

[Support Continuum](https://www.buymeacoffee.com/mtzaquia)

## License

Copyright (c) 2026 @mtzaquia

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
