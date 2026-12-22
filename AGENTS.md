# AGENTS.md

- If using XcodeBuildMCP, use the installed XcodeBuildMCP skill before calling XcodeBuildMCP tools.
- Do not mention agents or agent tooling in commit messages, pull request titles, or pull request descriptions.
- Merge pull requests with squash merge; merge commits are not allowed for this repository.

## Continuum

- Start with [llms.txt](llms.txt) for the public contracts and source map. Match examples to the consumer's resolved version. Migration guides describe the versions named in their titles.
- In consumer examples, [combine capabilities](docs/loading.md#combine-capabilities) according to the calls the consumer makes. Use `Source` for observation and automatic loads. Explicit loading, paging, mutations and reset can each stand alone. Expose `Resetting` only to callers that own invalidation.
- When changing capabilities, cover the public API in [BucketTypeTests](Tests/ContinuumTests/BucketTypeTests.swift). Check local and remote policies separately, including that local-only buckets reject `.remote`. Exercise a [partitioned repository](docs/partitioning.md#annotate-a-partition) without requiring callers to name a loading kind.
- When changing [invalidation](docs/invalidation.md), test immediate reads before Observation runs, idle observation, delayed results, queued edits and storage failures. Cover [keys and derived reads](Tests/ContinuumTests/InvalidationKeyTests.swift), [storage](Tests/ContinuumTests/LocalSourceTests.swift) and [overlapping operations](Tests/ContinuumTests/OperationOrderingTests.swift).
- Check behaviour against the relevant suite in [Tests/ContinuumTests](Tests/ContinuumTests). Run `swift test` for the package. The [Ensemble fixture](IntegrationTests/EnsembleConsumer/README.md) and [sample app](SampleApp/README.md) exercise consumers separately.
- When a public contract changes, keep the Swift comments, affected guides, examples and [changelog](CHANGELOG.md) in sync. Check [llms.txt](llms.txt) for the same rule.
