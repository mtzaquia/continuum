# Check an existing 3.0.0-beta.4 installation

The `v3.0.0-beta.4` tag moved. If you already installed beta.4, check Continuum’s `state.revision` in `Package.resolved`. The version number alone cannot distinguish the two APIs.

- [`45dc1b8`](https://github.com/mtzaquia/continuum/commit/45dc1b88fd7b41a06645a3dc7320cfe09f615056) was the original beta.4. It used `PaginatedSource`.
- [`298c587`](https://github.com/mtzaquia/continuum/commit/298c587d86d22e8aaf9dfc4f6cb7faca644142cd) introduced independent capabilities. The [current beta.4 tag](https://github.com/mtzaquia/continuum/tree/v3.0.0-beta.4#readme) includes that API and updated documentation.

## Update paginated source declarations

When moving from the original revision, change declarations that mention `PaginatedSource`. Bucket construction, loading policies and error handling are unchanged.

| Original beta.4 | Current beta.4 |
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
