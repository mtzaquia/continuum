# Migrate from 3.0.0-beta.4 to beta.5

Pin `3.0.0-beta.5` and keep `import Continuum`. Existing bucket initializers, load policies and error handling stay the same.

## Check custom conformances

`Source`, `LocalLoading`, `RemoteLoading`, `Paginating` and `Mutating` now require `Sendable`. Continuum's buckets and compositions already satisfy the requirements of their protocols. If you implement a custom source or test double, check that Swift can verify its isolation. For a class whose mutable state belongs to the main actor, annotate the class itself with `@MainActor`.

You can pass `any RemoteLoading` or `any Source<Posts> & RemoteLoading` directly to [child tasks](loading.md#refresh-sources-concurrently). If your repository isn't sendable, read the properties you need before starting `async let`. The bucket's state remains on the main actor.

## Choose who can reset a bucket

Every bucket supports `Resetting`. A screen can display, refresh and edit cards while a session owner receives just the ability to reset the same bucket.

```swift
import Continuum

enum CardEdit: Sendable { case removeAll }
typealias Cards = any Source<[String]> & RemoteLoading & Mutating<CardEdit>

@MainActor
final class CardRepository {
  private let storage = Bucket(
    [String].self,
    remote: .snapshot { ["Personal", "Business"] },
    mutate: { (edit: CardEdit) in
      switch edit {
      case .removeAll: .update { _ in .available([]) }
      }
    }
  )

  var cards: Cards { storage }
  var sessionData: any Resetting { storage }
}
```

Call `try await repository.sessionData.reset()` at sign-out. The screen observes the cleared value through `repository.cards`. A custom store can [retain or delete its data](invalidation.md#choose-what-survives-a-reset). Compositions observe their inputs resetting.

## Update older paginated declarations

The original [beta.4 revision](https://github.com/mtzaquia/continuum/commit/45dc1b88fd7b41a06645a3dc7320cfe09f615056) used `PaginatedSource`. If you already use `Paginating`, skip this step.

| Original beta.4 | Beta.5 |
| --- | --- |
| `any PaginatedSource<Posts>` | `any Source<Posts> & Paginating` |
| `S: PaginatedSource<Posts>` | `S: Source<Posts> & Paginating` |
| `extension Feed: PaginatedSource` | `extension Feed: Source, Paginating` |

A control that only reads `pagination` and calls `loadNext()` can accept `any Paginating`. Include `Source<Posts>` when it also loads the first page, displays posts or observes errors.
