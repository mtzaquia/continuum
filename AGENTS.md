# AGENTS.md

- If using XcodeBuildMCP, use the installed XcodeBuildMCP skill before calling XcodeBuildMCP tools.
- Do not mention agents or agent tooling in commit messages, pull request titles, or pull request descriptions.
- Merge pull requests with squash merge; merge commits are not allowed for this repository.

## Continuum

- Start with [llms.txt](llms.txt) for the public contracts and source map. Match examples to the consumer's resolved version. Migration guides describe the versions named in their titles.
- Check behaviour against the relevant suite in [Tests/ContinuumTests](Tests/ContinuumTests). Run `swift test` for the package. The [Ensemble fixture](IntegrationTests/EnsembleConsumer/README.md) and [sample app](SampleApp/README.md) exercise consumers separately.
- When a public contract changes, keep the Swift comments, affected guides, examples and [changelog](CHANGELOG.md) in sync. Check [llms.txt](llms.txt) for the same rule.
