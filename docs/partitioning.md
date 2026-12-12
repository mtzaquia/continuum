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
try await posts.load()
```

The first subscript for a key runs the factory synchronously on the main actor. Concurrent requests for equal keys get the same instance. A caller outside the main actor can use `await postsByAccount[accountID]` with a sendable key. Keep the factory short and perform I/O in the source closures.

Create a fresh bucket inside the factory for independent snapshots, errors, freshness, mutations and pagination. If you use custom persistence, include the partition key in the storage address. Resetting a bucket preserves its identity and active subscriptions. Each selected bucket can participate in a [composition](composition.md).

Keys must be hashable. The container retains every selected object for its lifetime. For unbounded keys such as search text, scope the container to a session. [Resource lifetime](resource-lifetime.md)

## Annotate a partition

Use `Partitioned<Partition, BucketType>` when a property or protocol requires a type annotation. The returned bucket keeps its [remote capabilities](loading.md#configure-sources) and [typed mutations](remote-mutations.md#annotate-a-typed-bucket).

```swift
typealias Posts = IdentifiedArrayOf<Post>

@MainActor
protocol PostRepository {
  var postsByAccount: Partitioned<Account.ID, Bucket<Posts, Never, RemoteKind.Snapshot>> { get }
}
```
