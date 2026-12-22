# Manage source and observation lifetime

Retain buckets in a repository or feature owner. A `Partitioned` container keeps each selected bucket until the container is released. A separately retained bucket can outlive that container. Reset preserves the bucket’s identity and [key observation](invalidation.md#choose-an-invalidation-key). The bucket retains its key closure. Capture a session object directly if capturing its owner would create a cycle.

A saved [mutation](remote-mutations.md#bind-the-operations-to-a-bucket) such as `let create = posts.create` retains its bucket. Each invocation uses the current queue, including after a reset. Avoid capturing the bucket or its owner strongly in a mutation closure that the bucket stores.

A composition retains its inputs, including the lookup work coordinated by a relationship input. Avoid capturing a feature owner strongly from an input or transform closure if that owner also retains the composition. An external input owns the tasks or subscriptions it starts.

A [mapped bucket](mapping.md) retains its original bucket, transform and most recent cached result. A mapped partition retains the original partition and the mapped buckets for accessed keys.

## Own iterators deliberately

Buckets, compositions and mapped buckets use Swift's `AsyncStream` iterator. Each iterator retains its source and owns an independent subscription. Cancel the consuming task or release the iterator to end it. Iteration uses unbounded buffering, so a slow consumer can retain every result already emitted. Swift Observation can coalesce changes before emission.

An [invalidation key](invalidation.md) protects fresh reads. A clearing update follows any older results already buffered. If a session change makes those results unsafe to display, cancel the old consumer and create a new iterator for the new session.

A new iterator receives the current value or error, if present. An idle source stays silent. After a prior outcome, an active iterator receives a [reset](invalidation.md#understand-observable-resets) before a replacement even if Observation coalesces the changes.

Iteration observes `Update.value` and `Update.error`. Read `isLoading` and `pagination` directly with Observation for progress. Ending iteration removes that subscription. [Cancelling a load](operation-ordering.md#understand-cancellation) stops that caller’s wait while the bucket can continue working.

[Partitioning](partitioning.md) · [Compositions](composition.md)
