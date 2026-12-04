# ADR 0063: Resolve Checkpoint Ownership in Job Manager

Status: accepted

Date: 2026-12-03

## Context

A Slurm log producer can report a composite task ID or a raw numeric ID.
The raw ID can equal the parent array's ID. Job Manager has the registered
scheduler identity and workload specification needed to resolve the owner.

## Decision

Retain composite task IDs in `job_id` and retain the existing attempt UUID
formula. Project the validated raw task ID into the indexed, storage-only
`canonical_job_id` column when registering array tasks. Existing standalone
records continue to resolve by `job_id`, with the new column left null.
Watcher publishes the existing checkpoint envelope with its original source
labels and explicit attempt evidence.

Job Manager first checks whether the source ID names a group. It also checks
the job ID and indexed raw alias for individual ownership. Resolve a coordinated
group through its ID or a known member. The registered job spec's `nvrx` setting
determines the scope and must be consistent across group members and attempts.

Independent array tasks must use a task-level checkpoint log identifier,
either the raw allocation ID (`%j`) or a composite task ID (`%A_%a`).
A parent-only identifier (`%A` by itself) is reserved for coordinated mode.
Using it for independent tasks is a misconfiguration. When the parent ID
equals a task's raw ID, the collected numeric label is identical for both
patterns, so Job Manager cannot detect this misconfiguration reliably.

For independent tasks, resolve checkpoint saves using the existing explicit
attempt and log/time matching rules and append them by source UUID. Retry
unresolved or conflicting saves through bounded redelivery. Job Manager logs
checkpoint loads and returns before lookup. Checkpoints do not create Advice
issues.

Coordinated groups do not contribute to individual checkpoint history.
Coordinated checkpoint storage, transport of the mode from SAC, and group
recovery policy are deferred.

This partially supersedes [ADR 0054](0054-recover-slurm-array-tasks-independently.md)
for checkpoint resolution and checkpoint auditing. Watcher and Job Manager
omit checkpoint detection and association events from the audit trail.
Frequent checkpoint events would obscure recovery decisions and scheduler
actions. Checkpoint history remains available to recovery policy.

## Consequences

The public 1.1 recovery path operates independently per task. The storage
migration must precede consumers that query the new column.

## Alternatives Rejected

- Using raw IDs as primary job identity would change existing task and attempt
  references.
- Copying group checkpoints into member attempts would create progress for
  tasks that did not save a checkpoint.
