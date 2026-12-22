# Partition a bucket

Use `Partitioned` to create one bucket per key, such as a list of posts for each account. Configure an ordinary bucket inside the factory.

```swift
let postsByAccount = Partitioned { (accountID: Account.ID) in
  Bucket(
    IdentifiedArrayOf<Post>.self,
    remote: .snapshot { IdentifiedArrayOf(uniqueElements: try await client.posts(accountID: accountID)) }
  )
}

let posts = postsByAccount[accountID]
await posts.load()
```

The first subscript for a key runs the factory synchronously on the main actor. Concurrent requests for equal keys get the same bucket. A caller outside the main actor can use `await postsByAccount[accountID]` when both the key and the result are sendable. Keep the factory short and perform I/O in the source closures.

Create a fresh bucket inside the factory for independent snapshots, errors, freshness, mutations and pagination. If you use custom persistence, include the partition key in the storage address. Resetting a bucket preserves its identity and active subscriptions. Each selected bucket can participate in a [composition](composition.md).

The partition key selects an instance. An [invalidation key](invalidation.md#choose-an-invalidation-key) clears the state of that instance. For example, put `invalidationKey: { session.generation }` on each bucket in the factory to invalidate previously selected accounts together. Each bucket observes the generation independently and runs its own cleanup. Selecting another account alone leaves existing buckets intact.

Partition keys must be hashable. The container retains every selected object for its lifetime. For unbounded keys such as search text, scope the container to a session. [Resource lifetime](resource-lifetime.md)

To [map an existing partition](mapping.md#map-partitions-and-pages), keep its concrete bucket type until you call `Mapped`. Each selected key gets an independent cache.

## Annotate a partition

Choose the [capabilities](loading.md#combine-capabilities) at construction if every caller needs the same interface.

```swift
typealias Posts = IdentifiedArrayOf<Post>

let feeds = Partitioned<Account.ID, any Source<Posts> & RemoteLoading> { id in
  Bucket(Posts.self, remote: .snapshot {
    Posts(uniqueElements: try await client.posts(accountID: id))
  })
}
await feeds[accountID].load(using: .remote)
```

Swift cannot convert a `Partitioned` of concrete buckets into a `Partitioned` of protocol values. To keep extra capabilities such as `Resetting` private, expose a method that returns one bucket at a time. Using `postsByAccount` from the first example, the method returns the same instance the repository owns.

```swift
@MainActor
func posts(for id: Account.ID) -> any Source<Posts> & RemoteLoading {
  postsByAccount[id]
}
```
