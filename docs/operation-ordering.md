# Coordinate overlapping operations

Each bucket, including each selected partition, owns its operation order. Memory publication happens on the main actor, and local I/O is serialized per bucket across suspension points.

| Incoming operation | Interaction with earlier work |
| --- | --- |
| `.automatic` | Waits for mutations and resets. A fresh in-memory hit returns while other reads continue. Otherwise the load shares active snapshot work or starts with the local source. A miss or stale snapshot can trigger a remote fetch. |
| `.local` | Waits for mutations and resets, then reads the local source. An active refresh can finish independently. |
| `.localThenRemote` | Waits for mutations and resets, then supersedes active paging and shares or starts a load that reaches remote. It can extend an automatic load’s local phase into a remote refresh. |
| `.remote` | Waits for pending mutations and resets, then supersedes active reads. |
| `load(id:using:)` | An automatic load can return a published entry immediately. Fetches wait for mutations and initial loading. They share work per ID unless `.remote` replaces it. Reconciliation uses the mutation queue and supersedes active pages while preserving the cursor. |
| `loadNext()` and `loadPrevious()` | Wait for mutations, resets, and initial loading, then use the committed snapshot and links. Concurrent requests in the same direction share work. An opposite request with a destination supersedes the active page. |
| `mutate(_:)` | Waits for prior mutations. Active loads, entry fetches, and pages continue until the mutation begins its first snapshot edit. |
| `reset()` | Clears the publication and revokes ownership before suspending. Cancels reads and queued mutations. An endpoint already running can return to its caller, while any late edit loses ownership of the snapshot. |

## Finish persistence in order

A writable source can finish a write after cancellation. The bucket waits for it to return before the next local operation, so an old write finishes before reset clears storage. Source closures and mutation handlers must return or throw for queued work to advance. Awaiting another queued operation on the same bucket from one of those closures can deadlock. [Persistence](persistence.md)

## Understand cancellation

A caller cancelling its wait leaves a shared snapshot or page flight running. Reset, a mutation that starts a snapshot edit, or forced remote loading supersedes reads as described above. After reset, callers awaiting the earlier load receive `CancellationError`.

Cancelling a mutation rolls back unconfirmed edits while the mutation owns the snapshot. Cancelling a reset restores its previous state while it still owns it. Both calls throw `CancellationError` and may finish restoring storage after cancellation. An endpoint already in progress can still produce a server side effect.

[Loading snapshots](loading.md) · [Remote mutations](remote-mutations.md)
