# Map a shared bucket to a domain model

A shared library can own the profile bucket and its endpoints while your app defines `Profile`. Use `Mapped` in the app to convert the library’s `ProfileDTO` into a `Profile`. Edits from either module reach the same bucket.

## Read the domain model

In this example, the shared module exports `Repository` and `ProfileDTO`. Its `profile` property is a remote-backed bucket. Create and use the mapping on the main actor.

```swift
import Continuum
import Generated

nonisolated struct Profile: Sendable {
  let name: String
  init(_ dto: ProfileDTO) { name = dto.name }
}

@MainActor
func showProfile(_ repository: Repository) async {
  let profile = Mapped(repository.profile, transform: Profile.init)
  await profile.load()
  if case .available(let person) = profile.value { print(person.name) }
  if let error = profile.error { print(error) }
}
```

The result conforms to `Source<Profile>`. It forwards the original bucket’s loading state and error. The first read of an available snapshot runs the transform. Retain the mapped bucket so repeated reads and iterators share its cached result. An unavailable snapshot skips the transform. An available optional `nil` still reaches it.

A mapped read checks the original bucket’s [invalidation key](invalidation.md) before reusing a cached result. A changed key makes the mapped value unavailable in the same turn. Equal keys preserve the cached conversion.

When the bucket replaces its snapshot, the next read converts the new value. This also applies if you read an optimistic edit and the store later returns a different instance that compares equal. The next read uses the stored instance without a second [observation notification](persistence.md).

Keep the transform pure and nonthrowing. It runs synchronously on the main actor. Use a [composition](composition.md) for additional observable dependencies or a transform that can throw. You can pass a mapped bucket to `Input`. Including both the mapped bucket and its original in a composition shares the original load.

## Adapt a mutation

Suppose the shared bucket declares `rename` as `Mutation<String, ProfileDTO>`. The mapped bucket forwards that exact operation. The app can keep the mapped source and the adapted call together, exposing only domain types to the editor.

```swift
nonisolated struct Rename: Sendable {
  let name: String
}

@MainActor
struct ProfileEditor {
  let profile: any Source<Profile>
  let rename: BoundMutation<Rename, Profile>

  init(_ repository: Repository) {
    let mapped = Mapped(repository.profile, transform: Profile.init)
    profile = mapped
    rename = mapped.rename
      .mapInput { (edit: Rename) in edit.name }
      .mapOutput(Profile.init)
  }
}
```

Call `await editor.profile.load()` to load the profile and `let saved = try await editor.rename(Rename(name: "Sam"))` to submit the edit. The editor can live for the lifetime of the screen.

Both adapters also work directly on a bucket’s bound mutation. Each call converts its input before submission. The original bucket queues the edit, handles [persistence and rollback](remote-mutations.md) and publishes changes for all observers. The mapped view follows optimistic edits and corrections without a reverse conversion.

`mapOutput` converts the successful return value independently of the snapshot cache. A server response may differ from the stored value. If the operation throws, the error reaches the caller and the output transform never runs.

## Map partitions and pages

`Mapped` accepts a concrete `Bucket` or a [partition](partitioning.md) of concrete buckets. Apply it before narrowing the interface to `any Source`. For a composition, perform the conversion in its own transform. Swift uses the concrete type to forward `LocalLoading`, `RemoteLoading`, `Paginating`, `Mutating` and `Resetting` when available. Give reset access only to the owner of invalidation.

```swift
let profiles = Mapped(repository.profiles, transform: Profile.init)
let selected: any Source<Profile> & RemoteLoading = profiles[userID]
await selected.load(using: .remote)
```

Each key creates one mapped bucket on first access, with its own cache. Keep the mapped partition for as long as you want to share those results. Resetting a mapped bucket resets the original for all consumers.

For a paginated bucket of post records, the transform receives the **whole merged snapshot**. It can change the collection type. Here each post has a unique ID.

```swift
let posts = Mapped(repository.posts) { records in
  IdentifiedArrayOf(uniqueElements: records.map(Post.init))
}
await posts.load()
if posts.pagination.hasNextPage { try await posts.loadNext() }
```

A successful append invalidates the cached collection. The next read converts all loaded records. A page failure throws at the call site and preserves the cursor for retry.
