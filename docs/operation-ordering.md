# Coordinate overlapping operations

Each bucket, including each selected partition, can run one local read and one remote fetch at a time. Snapshot and page requests share the remote slot. Mutations run in order. Once a local write is reserved, competing operations wait for the write and its publication to finish.

## Read while a refresh runs

Suppose a remote refresh is waiting for a response and a second caller requests `.local`. The local caller can see the stored snapshot and return immediately after the read. The remote caller keeps waiting. A successful response replaces the cached value with the committed result. If the refresh fails, the bucket keeps the cached value alongside the error.

The same applies when the local read starts first. Once the remote has reserved its write, an earlier local read can finish but cannot publish over the commit. A local read also leaves the snapshot alone if it starts or finishes while a page is being fetched. That keeps the collection and cursor together.

## Choose which work to share

| Incoming operation | Interaction with earlier work |
| --- | --- |
| `.automatic` | Joins a snapshot fetch. Reuses fresh publications and refreshes stale ones directly from remote. An unloaded bucket reads local storage first, sharing an active read. Only automatic callers wait for a follow-up refresh. |
| `.local` | Joins a local read or starts one. Can run during a snapshot fetch. Waits for mutations, resets and commits. |
| `.remote` | Joins a snapshot fetch, supersedes a page fetch and leaves a local read running. Waits for mutations, resets and commits. A forced refresh requested during a commit starts a new fetch afterward. |
| `loadNext()` | Waits for mutations, resets and initial loading. Concurrent requests share the same page through publication. |
| `mutate(_:)` | Waits for prior mutations. Active reads continue until the plan edits the snapshot. An edit waits for an active commit before reading its input, including when a remote-first endpoint finishes during the write. |
| `reset()` | Waits for an active commit, then clears the publication, revokes ownership and cancels reads and queued mutations. An endpoint already running can return to its caller, while any late edit loses ownership of the snapshot. |

## Finish persistence in order

Local I/O is serialized across suspension points. Forced refreshes and subsequent pages go straight to `write:` after fetching. A failed write must leave storage unchanged. A page keeps its cursor for retry, including when a [pending confirmation](persistence.md#know-when-writes-happen) must be saved first. If another refresh arrives during its commit, each caller receives the outcome of its own refresh. [Commit ordering](persistence.md#commit-ordering)

Source closures and the closures in a mutation plan must finish for queued work to advance. Awaiting another queued operation on the same bucket from one of those closures can deadlock.

## Understand cancellation

Cancelling a caller leaves shared snapshot and page loads running. Once the shared load settles, the cancelled caller throws `CancellationError`.

Joined callers receive the same result or error. If another operation supersedes their work, every caller of the superseded operation receives `CancellationError`. A late response cannot publish a value or error. Resetting or editing the snapshot cancels both active reads.

Cancelling a mutation rolls back unconfirmed edits while the mutation owns the snapshot. A failed or cancelled reset that interrupts an optimistic edit restores the last committed publication and attempts to restore its corresponding stored value. If a second reset supersedes the first before its write starts, it inherits the original rollback point. Acknowledged and confirmed edits survive that rollback. An endpoint already in progress can still produce a server side effect. Refresh explicitly if its late response might have changed server state.

[Loading snapshots](loading.md) · [Remote mutations](remote-mutations.md)
