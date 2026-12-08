# ADR 0064: Run CI automatically for Dependabot PRs

Status: accepted

Date: 2026-12-08

> **Implementation note (2026-12-08):** The repository config lists
> `dependabot[bot]`, pending confirmation from a live automatic CI run.

## Context

The per-head approval required by [ADR 0034](0034-publish-source-and-charts-with-external-contributions.md)
delays routine dependency CI. Copy-pr-bot can verify the identity of GitHub bot
accounts and check the signatures and committers of their PR commits.

## Decision

Allow copy-pr-bot to mirror ready-for-review PRs authored by `dependabot[bot]`
when all commits have verified signatures and trusted committers. This
partially supersedes ADR 0034's per-head approval requirement for non-maintainers.

## Consequences

Dependabot can start CI as soon as it opens or updates an eligible PR. Maintainers
retain approval authority for untrusted heads. Code review, DCO, and required
checks continue to govern merging.

## Alternatives Rejected

Per-head maintainer approval for verified Dependabot updates adds a manual step
before maintainers can see the CI results they use to review those updates.
