# 🎞️ Continuum

Continuum is a Swift library for loading, observing, and combining typed snapshots.

- A **bucket** owns one snapshot and its load, mutation, and reset operations. Choose an [identified array](docs/loading.md#read-indexed-items) as its snapshot for ordered access and lookup by ID.
- **`Partitioned`** creates and retains one bucket per key, such as one list per account.
- A **composition** derives one result from observable inputs and coordinates their loads. Adapt external state with [input closures](docs/composition.md#observe-an-external-source).

## Install

Continuum requires Swift 6.3 and supports iOS 17+ and macOS 14+. Add the package in Swift Package Manager and link the `Continuum` product to your target.

```swift
.package(url: "https://github.com/mtzaquia/continuum.git", from: "2.1.0")
```

In Xcode, add the same repository URL and choose **Up to Next Major Version** starting at `2.1.0`. Use the examples for your installed version. [v2.1.0 guide](https://github.com/mtzaquia/continuum/tree/v2.1.0#readme) · [GitHub releases](https://github.com/mtzaquia/continuum/releases)

For the 3.0 prerelease, select **Exact Version** in Xcode or pin the package in your manifest. [Beta.3 release](https://github.com/mtzaquia/continuum/releases/tag/v3.0.0-beta.3) · [Changes since 2.1.0](CHANGELOG.md#300-beta3) · [Migrate from beta.2](docs/migrating-from-beta-2.md)

```swift
.package(url: "https://github.com/mtzaquia/continuum.git", exact: "3.0.0-beta.3")
```

The examples below and the topic guides follow the current checkout. If you use beta.3, see the [beta.3 documentation](https://github.com/mtzaquia/continuum/tree/v3.0.0-beta.3#readme) or review the [unreleased loading changes](CHANGELOG.md#unreleased).

## Five-minute start

This example uses 3.0.0-beta.3. For the stable release, see the [2.1.0 examples](https://github.com/mtzaquia/continuum/tree/v2.1.0#five-minute-start).

Use `Bucket(Profile.self)` for a profile and `Bucket(IdentifiedArrayOf<Post>.self)` for posts indexed by ID. In this example, a bucket loads posts and a composition turns them into titles. Replace the example `.snapshot` closure with your client call.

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

The composition loads `posts` and derives the titles from its snapshot. Retain the bucket in your repository and the composition for as long as you need the derived value. Observe `value` and `error` directly or iterate the bucket or composition with `for await` to receive both in each `Update`. [Source configuration and loading state](docs/loading.md)

## Documentation

The guides describe the API at this repository revision, including the [3.0.0-beta.3 changes](CHANGELOG.md#300-beta3). For a tagged release, use the guides at that tag.

- [Configure bucket sources and load data](docs/loading.md).
- [Partition a bucket](docs/partitioning.md) by account, filter, or another identity.
- [Compose live values](docs/composition.md), [resolve related entries](docs/composition.md#resolve-related-entries), or [observe an external source](docs/composition.md#observe-an-external-source).
- Paginate a [database query](docs/pagination.md#read-pages-from-a-database) or [remote feed](docs/pagination.md#append-pages-to-a-list) and retry a failed page.
- [Persist snapshots](docs/persistence.md), [apply optimistic mutations](docs/remote-mutations.md), or [reset invalid data](docs/invalidation.md).
- [Understand ordering and cancellation](docs/operation-ordering.md), [manage lifetime](docs/resource-lifetime.md), and [inspect diagnostics](docs/diagnostics.md).

## Sample app

Open [SampleApp.xcodeproj](SampleApp/SampleApp.xcodeproj) and run the `SampleApp` scheme on an iOS simulator. The [sample](SampleApp/README.md) shows local-then-remote loading, mutation rollback, paging, and independent partitions.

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
