# Coordinate overlapping operations

Each bucket, including each selected partition, lets one snapshot or page fetch own the result at a time. A superseded fetch can still be finishing in the background. A remote-backed bucket can also read its local cache during a fetch. Mutations run in order. Once a local write is reserved, competing operations wait for the write and its publication to finish. [Reset](invalidation.md#what-happens-during-reset) can clear the publication immediately while the write finishes.

For a [local page query](pagination.md#read-pages-from-a-database), `.local` joins an initial read or supersedes an active next page and restarts the query. A superseded `loadNext()` throws `CancellationError`. The cache rules below apply to remote-backed buckets.

## Read while a refresh runs

Suppose a remote refresh is waiting for a response and a second caller requests `.local`. The local caller can see the stored snapshot and return immediately after the read. The remote caller keeps waiting. A successful response replaces the cached value with the committed result. If the refresh fails, the bucket keeps the cached value alongside the error.

A local load requested during a mutation waits for the entire mutation, including its refresh.

For overlapping loads outside the mutation queue, the local read can also start first. Once the remote has reserved its write, an earlier local read can finish but cannot publish over the commit. A local read also leaves the snapshot alone if it starts or finishes while a page is being fetched. That keeps the collection and cursor together.

## Choose which work to share

| Incoming operation | Interaction with earlier work |
| --- | --- |
| `.automatic` | Joins a snapshot fetch. Reuses fresh publications and refreshes stale ones directly from remote. An unloaded bucket reads local storage first, sharing an active read. Only automatic callers wait for a follow-up refresh. |
| `.local` | Joins a local read or starts one. Can run during a snapshot fetch. Waits for mutations, resets and commits. |
| `load(using: .remote)` | Joins a snapshot fetch, supersedes a page fetch and leaves a local read running. Waits for mutations, resets and commits. A forced refresh requested during a commit starts a new fetch afterward. |
| `loadNext()` | Waits for mutations, resets and initial loading. Concurrent requests share the same page through publication. |
| `.update` mutation | Waits for prior mutations and active commits before reading its input. An edit supersedes active reads. A skipped edit leaves them running. |
| `.remote` mutation | Waits for prior mutations. Reads can finish during the endpoint. On success, waits for any active commit, supersedes older reads and starts a fresh full load. The mutation keeps its place in the queue through publication. |
| `reset()` or a change to [`invalidationKey:`](invalidation.md#choose-an-invalidation-key) | Clears the publication, cancels older loads and revokes queued mutations immediately. Storage cleanup follows any reserved write. An endpoint already running can still return to its caller. |

An operation belongs to the queue in effect when the main actor accepts it. A load or edit that detects a changed key joins the new queue. A second reset revokes work waiting behind the first. A [saved mutation](resource-lifetime.md) uses the current queue when invoked, even if you saved it before reset.

A [stale mark](loading.md#mark-a-bucket-stale) changes which fetch can satisfy a load. Suppose a refresh starts, then a push notification calls `markStale()`. The refresh can publish its response but cannot clear the newer mark. A subsequent automatic or forced remote load waits for that fetch to finish and starts a new one. Concurrent callers can share the new fetch. Marking alone never queues more work.

## Finish persistence in order

Each custom store’s reads and writes are serialized within its bucket, including across suspension points. Forced remote refreshes skip the cache read. Subsequent pages normally go straight to `write:` after fetching. A failed write must leave storage unchanged. A page keeps its cursor for retry, including when a [pending confirmation](persistence.md#know-when-writes-happen) must be saved first. If another refresh arrives during a commit, it starts a separate fetch after the commit finishes. [Commit ordering](persistence.md#commit-ordering)

Source and mutation closures must finish for queued work to advance. Awaiting another queued operation on the same bucket from one of those closures can deadlock.

## Understand cancellation

If a local read, remote fetch or snapshot write throws `CancellationError`, the bucket finishes loading without publishing a failure or retrying. It keeps the value and error visible at that point, including any cached value published before a remote refresh. A cancelled local read does not trigger a remote fetch. Translate transport-specific cancellation errors into `CancellationError` in your source if they should be silent.

The bucket owns the load. Each caller can stop waiting independently. When a caller cancels, `load()` and `load(using:)` return promptly and `loadNext()` throws `CancellationError`. Check `Task.isCancelled` before starting follow-up work after a snapshot load.

- **Already started.** The bucket finishes the shared operation even if every caller cancels. An automatic read can still trigger its refresh. A page can still advance the cursor. The bucket's loading flags track that work until it finishes.
- **Still queued.** A cancelled caller waiting behind a mutation or commit leaves without starting a new fetch. Cancelling a page request while it waits for the initial page also skips the next page.

For example, if two screens request the same page and one disappears, its task can handle cancellation immediately. The other screen still receives the page or its error. Cancelling a caller never changes `bucket.error` by itself.

Resetting or editing the snapshot cancels active local reads and fetches. Supersession leaves the caller’s own task running. For session-specific follow-up work, check the session generation again after awaiting a load. Superseded snapshot loads return silently and superseded page calls throw `CancellationError`. A late response cannot publish a value or error. Cancellation is cooperative. A source may keep running after its callers return, and a slow local operation can delay the next storage request.

Cancelling a mutation rolls back unconfirmed edits while the mutation owns the snapshot. Once a `.remote` endpoint returns successfully, the bucket finishes its refresh even if the caller cancels. The cancelled call then throws `CancellationError`. Reset can still prevent or supersede that refresh.

If reset interrupts an optimistic edit, it attempts to undo the unconfirmed write before asking the store to reset. A superseding reset takes over any pending cleanup. A failed or cancelled reset leaves cleared memory empty. Subsequent loads can read data still in storage. An endpoint already in progress can still produce a server side effect. If the endpoint throws after changing server state, request a fresh load when appropriate for the current session.

[Loading snapshots](loading.md) · [Remote mutations](remote-mutations.md)
