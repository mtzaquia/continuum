# Partition a bucket

Use `PartitionedBucket` when the same snapshot shape has independent identities. For example, each account can have its own ordered list of posts.

```swift
let postsByAccount: PartitionedIdentifiedBucket<Account.ID, Post, RemoteKind.Snapshot> = PartitionedBucket(
  IndexedKey("account-posts"),
  partitionedBy: Account.ID.self,
  remote: { accountID in
    RemoteSource { try await client.posts(accountID: accountID) }
  }
)

let posts = postsByAccount[accountID]
try await posts.load()
```

Subscripting creates a `Bucket` on first access and reuses it for equal keys. The `local:`, `remote:`, and `mutate:` factories each receive the partition key when its bucket is created. Omit `local:` to give each partition its own in-memory store. Load, mutate, reset, paginate, or pass the selected bucket to `Input`. Each bucket owns its own snapshot, load error, freshness, in-flight work, and pagination cursor.

Every bucket in a container has the same remote kind. Swift infers `RemoteKind.None` when you omit `remote:`, `RemoteKind.Snapshot` for a whole-snapshot source, `RemoteKind.Forward` for appending pagination, and `RemoteKind.Bidirectional` for replacing pagination. Adding `loadEntry:` wraps the inferred kind in `RemoteKind.WithEntries`, such as `RemoteKind.WithEntries<RemoteKind.Snapshot>`. The subscript preserves the kind and its capabilities.

Partition keys must be `Hashable & Sendable`. Combine fields in a value type when several fields identify one snapshot. The container retains every accessed bucket. For unbounded keys such as search text, scope the container to a session. [Resource lifetime](resource-lifetime.md)

## Choose a bucket type

| Snapshot | Standalone | Partitioned |
| --- | --- | --- |
| One value (`Key`) | `ValueBucket<Value, Remote>` | `PartitionedValueBucket<Partition, Value, Remote>` |
| Collection indexed by `Identifiable.id` | `IdentifiedBucket<Value, Remote>` | `PartitionedIdentifiedBucket<Partition, Value, Remote>` |
| Collection with a custom index | `IndexedBucket<ID, Value, Remote>` | `PartitionedIndexedBucket<Partition, ID, Value, Remote>` |

For a custom index, pass `indexedBy:` with a sendable key path or closure. When storing a key path separately, preserve its `& Sendable` type. For buckets with typed operations, use the [mutation aliases](remote-mutations.md#annotate-a-typed-bucket).
