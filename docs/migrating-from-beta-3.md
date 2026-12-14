# Migrate from 3.0.0-beta.3 to beta.4

This guide covers the [beta.4 API](https://github.com/mtzaquia/continuum/tree/v3.0.0-beta.4#readme). Keep `import Continuum` and start with load calls and store closures. The compiler can infer most bucket types. Continue with [beta.4 to beta.5](migrating-from-beta-4.md) for sendable capabilities and reset.

## Separate snapshot and page failures

- Remove `try` from `await bucket.load()` and `await bucket.load(using:)`. Read `value` and `error` separately on buckets and compositions. Replace `source.latest.value` and `source.latest.error` with those same properties. Iteration still delivers both in each `Update`.
- Keep `try await bucket.loadNext()`. Catch a page failure at the call site and offer a retry. The cursor and snapshot error stay unchanged. Calling before the first page commits still throws `ContinuumError.initialPageNotLoaded`.
- When a caller cancels, snapshot loads return promptly and page calls throw `CancellationError`. Shared work can still publish. Check `Task.isCancelled` before follow-up actions. A snapshot source throwing `CancellationError` leaves the published value and error intact. [Cancellation](operation-ordering.md#understand-cancellation)

## Update explicit types

| Beta.3 | Beta.4 |
| --- | --- |
| `RemoteKind.None` | `LoadingKind.Local` |
| `RemoteKind.Snapshot` | `LoadingKind.Remote` |
| `RemoteKind.Paginated` | `LoadingKind.RemotePaginated` |
| `RemoteSourceKind` | `BucketLoadingKind` |

A [local page query](pagination.md#read-pages-from-a-database) infers `LoadingKind.LocalPaginated`. It owns the cursor and keeps the loaded rows in memory.

## Handle reset separately

A snapshot store’s `write:` closure now receives `LocalWrite<Snapshot>`. Switch on `.replace(let value)` to apply the supplied `Availability` and `.reset` to apply the store’s reset policy.

A paginated store now receives `PaginatedLocalWrite<Snapshot>`. Keep `.initialPage` and `.nextPage`. Change `.replace(let snapshot)` to `.replace(.available(let snapshot))`. Split the old `.clear` case into two requests.

- `.replace(.unavailable)` removes the stored snapshot.
- `.reset` can retain or clear the data. Return `.unavailable` either way.

If a cache should still evict on both requests, handle them in the same switch case. [Custom page store](pagination.md#store-pages-yourself) · [Snapshot store](persistence.md#return-the-stored-snapshot)

## Choose the capabilities a caller needs

Use `any Source<Snapshot>` for a view that loads a bucket or composition. Iteration through an existential uses `for try await`. Add `& Paginating` for forward paging or `& Mutating<PostEdit>` to submit edits. A caller that only requests a remote refresh can take `any RemoteLoading` alone. [Combine capabilities](loading.md#combine-capabilities)

## Adapt external inputs

For an external `UpdateSource` used only by a composition, remove the conformance and supply `Input(update:)`. Move the work in `loadForComposition(using:)` into the input’s `load:` closure. Pass `id:` to share the load across branches. A custom `Source` passed directly receives plain `load()` for every policy. [Forward the policy explicitly](composition.md#forward-a-policy-to-a-custom-source).
