# ADR 0067: Run CI automatically for Devin PRs

Status: accepted

Date: 2026-12-16

## Context

Maintainer approval on each PR head delays CI feedback for Devin updates.
Copy-pr-bot already supports automatic CI for verified GitHub bot activity
under [ADR 0064](0064-run-ci-for-dependabot.md).

## Decision

Add `devin-ai-integration[bot]` to copy-pr-bot's `trusted_bots` list so its
ready-for-review PRs can run CI when all commits have verified signatures and
trusted committers. This partially supersedes the per-head CI approval rule in
[ADR 0034](0034-publish-source-and-charts-with-external-contributions.md).

## Consequences

Copy-pr-bot recognizes the app as a trusted PR author and committer. Eligible
PRs can start CI on creation or update without a maintainer comment. Code
review, DCO, and required checks still govern merging.

## Alternatives Rejected

Keeping per-head approval for verified Devin updates delays CI feedback until
a maintainer can review and approve each new head.
