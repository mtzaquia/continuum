# 🎞️ Continuum

Continuum is a Swift library for loading, observing, and combining typed snapshots.

- A **bucket** owns one snapshot and its load, mutation, and reset operations. An indexed bucket can also load individual entries.
- A **partitioned bucket** creates independent buckets by key, such as one list per account.
- A **composition** derives one result from observable inputs and coordinates their loads. Apps and other libraries can supply their own inputs through `UpdateSource` and opt into loading with `load(using:)`.

## Install

Continuum requires Swift 6.3 and supports iOS 17+ and macOS 14+. Add the package in Swift Package Manager and link the `Continuum` product to your target.

```swift
.package(url: "https://github.com/mtzaquia/continuum.git", from: "2.1.0")
```

In Xcode, add the same repository URL and choose **Up to Next Major Version** starting at `2.1.0`. [Changelog](CHANGELOG.md) · [GitHub releases](https://github.com/mtzaquia/continuum/releases)

To try the 3.0 prerelease, use the exact version `3.0.0-beta.1`. [Migration notes](CHANGELOG.md#300-beta1)

```swift
.package(url: "https://github.com/mtzaquia/continuum.git", exact: "3.0.0-beta.1")
```

## Five-minute start

Use `Key<Value>` for one value or `IndexedKey<ID, Value>` for an ordered collection. In this example, a bucket loads posts and a composition turns them into titles. Replace the example `RemoteSource` closure with your client call.

```swift
import Continuum

nonisolated struct Post: Identifiable, Sendable {
  let id: Int
  let title: String
}

@MainActor
func showPostTitles() async {
  let posts = Bucket(
    IndexedKey<Post.ID, Post>("posts"),
    remote: RemoteSource { [Post(id: 1, title: "Hello, Continuum")] }
  )
  let titles = Composition { Input(posts) } transform: { posts in
    posts.map(\.title)
  }

  await titles.load()

  switch titles.latest {
  case .result(.success(let value)): print(value)
  case .result(.failure(let error)): print(error)
  case .reset: break
  }
}
```

A bucket uses an in-memory local source by default. Pass a custom `LocalSource` as `local:` to read and write your own store. Call `load()` to read local data and refresh remotely when needed. Read `latest` under Swift Observation or iterate the bucket or composition with `for await`. A failed refresh can leave a usable value in `titles.latest` and report the failure in `titles.error`. Retain the bucket in your repository and the composition for as long as its derived value is needed. [Loading state](docs/loading.md#read-loading-state)

## Documentation

The guides describe the API at this repository revision. For a tagged release, use the guides at that tag.

- [Load snapshots and entries](docs/loading.md) and choose a load policy.
- [Partition a bucket](docs/partitioning.md) by account, filter, or another identity.
- [Compose live values](docs/composition.md), resolve related entries, or [observe an external source](docs/composition.md#observe-an-external-source).
- [Paginate a bucket](docs/pagination.md) and retry a failed page.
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
