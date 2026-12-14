# Migrate from 3.0.0-beta.4 to independent capabilities

This checkout replaces `PaginatedSource`. If your app uses only concrete buckets, compositions or `Source`, you can keep those declarations. Bucket construction, loading policies and error handling are unchanged.

## Replace paginated source declarations

| Beta.4 | This checkout |
| --- | --- |
| `any PaginatedSource<Posts>` | `any Source<Posts> & Paginating` |
| `S: PaginatedSource<Posts>` | `S: Source<Posts> & Paginating` |
| `extension Feed: PaginatedSource` | `extension Feed: Source, Paginating` |

A control that only reads `pagination` and calls `loadNext()` can accept `any Paginating`. Include `Source<Posts>` when it also loads the first page, displays posts or observes errors.

## Expose just the operations a repository needs

For example, a screen may need to display cards, force a refresh and submit edits. The repository can keep its concrete bucket for reset and return that same instance through a computed property.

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
}
```

`RemoteLoading` supports `.automatic`, `.local` and `.remote`. Use `LocalLoading` on local-only buckets for `.automatic` and `.local`. A composition keeps its [own load policies](composition.md).

For [partitioned storage](partitioning.md#annotate-a-partition), declare the capability type when creating the partition or expose a method that returns one bucket per key. A concrete `Partitioned` cannot be converted as a whole.
