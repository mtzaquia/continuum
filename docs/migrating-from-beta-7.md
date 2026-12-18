# Migrate from 3.0.0-beta.7 to direct mutation calls

This checkout exposes each named mutation directly on the bucket. Keep the same mutation set and `mutations:` initializer argument. The same change applies to mapped buckets, selected partitions and callers that hold `any Mutating<PostMutations>`.

## Update call sites

| Beta.7 | This checkout |
| --- | --- |
| `try await posts.mutations.create(draft)` | `try await posts.create(draft)` |
| `try await feeds[id].mutations.clear()` | `try await feeds[id].clear()` |
| `let rename = mapped.mutations.rename.mapOutput(Profile.init)` | `let rename = mapped.rename.mapOutput(Profile.init)` |
| `let create = posts.mutations.create` | `let create = posts.create` |

If you passed the entire `BoundMutations<PostMutations>` value to a feature, pass the bucket as `any Mutating<PostMutations>` instead. For a feature that creates posts only, pass `posts.create` as `BoundMutation<Draft, Post>`. A saved call retains the bucket and uses its current queue, including after a reset.

## Resolve name collisions

Swift checks the members visible on the caller's static type before looking up a mutation. For example, suppose a generated set declares a `reset` edit. On a bucket that also exposes `Resetting`, these calls have different effects.

```swift
try await posts.reset()                       // Reset the bucket.
try await posts[dynamicMember: \.reset]()     // Submit the declared edit.
```

Through `any Mutating<PostMutations>` alone, `reset()` selects the edit because that interface omits `Resetting`. Prefer specific names such as `resetDraft` to keep the meaning consistent. When generating declarations, check for conflicts with members of the bucket and its capabilities, including `value`, `load`, `loadNext` and `reset`.

## Forward calls from a custom conformance

If a wrapper conformed to `Mutating` by returning a `mutations` property, forward the key path to the backing bucket. The `Sendable` constraint lets callers use the lookup in child tasks.

```swift
@MainActor
struct PostEditor: Mutating {
  typealias Operations = PostMutations
  let posts: any Mutating<PostMutations>

  subscript<Input, Output>(
    dynamicMember key: KeyPath<Operations, Operations.Mutation<Input, Output>> & Sendable
  ) -> BoundMutation<Input, Output> {
    posts[dynamicMember: key]
  }
}
```

The wrapper inherits dynamic member lookup from `Mutating`. A caller can use `try await editor.create(draft)` and the original bucket still runs the edit. See [named mutations](remote-mutations.md) and [mapping a shared bucket](mapping.md).
