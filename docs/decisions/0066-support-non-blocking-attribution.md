# ADR 0066: Support Non-Blocking Attribution

Status: accepted

Date: 2026-12-09

## Context

Under [ADR 0064](0064-stage-blocking-recovery-before-attribution.md), Job Manager can
publish restart Advice while FAST attribution runs. The Slurm Advisor Controller
(SAC) requeues with a hold, then waits for Job Manager to finalize the Advice before
applying constraints and releasing the successor. Attribution still determines
when the successor becomes eligible for scheduling.
Latency-sensitive workloads can accept the risk of a restart without new node
exclusions in exchange for earlier scheduling eligibility.

## Decision

### Resolve the mode when Job Manager authorizes recovery

Add an optional `attribution_mode` to the APS job spec with values `blocking`
and `non_blocking`. An omitted, null, or empty field inherits the Job Manager
default, which ships as `blocking`. Either explicit valid value overrides
the service default. Reject unsupported non-empty values through job-spec
validation. The dashboard job details show the configured job-spec value or
“Service default” for an inherited setting.

Job Manager resolves and persists the effective mode on the scheduler-neutral
Advice recommendation, alongside `finalized`,
so both stages use the same decision across service restarts, configuration
changes, and attribution redelivery. Existing Advice without a mode keeps
blocking semantics. Attribution mode controls recovery timing independently
of the scheduler action mode and provider availability.

### Use one restart Advice with successive generations

Job Manager authorizes a non-blocking restart as soon as the existing
recovery trigger and policy allow it, independently of attribution dispatch
or completion. Application cancellation, retry limits, checkpoint stopping,
and existing anomaly and recovery eligibility still govern that decision.
SAC continues to require applicable `RESTARTED(N)` Advice before requeueing
source attempt N, following [ADR 0045](0045-require-advice-before-slurm-requeue.md).

SAC uses [`scontrol requeue`](https://slurm.schedmd.com/scontrol.html)
for non-blocking recovery. Blocking recovery retains `scontrol requeuehold`,
constraint application, and release under ADR 0064. Non-blocking recovery
issues no hold or release and preserves holds imposed by other actors.

Attribution continues for source N under the existing rules. If FAST
attribution completes, Job Manager finalizes the same Advice with any
effective node exclusions and advances its generation. The current generation
carries the same restart intent, so it can also handle a result that arrives
before SAC sees the restart-only generation. A confirmed restart suppresses
another requeue across generations. The excluded nodes remain stable once
populated, and duplicate results do not reopen completed work. A result with
no exclusions needs no further scheduler work. Late attribution cannot
override sticky termination or revive a restart that expired or was rejected
before any restart was confirmed.

Fresh scheduler evidence of the restart lets the restart-only generation
converge even if attribution is still outstanding. Job Manager carries confirmed
restart evidence forward so a finalized generation can use it after Slurm
purges the successor. An exclusion-bearing generation converges once restart
is confirmed and the exclusion outcome is resolved, including when the
opportunity is missed or the update is rejected.
Command completion alone remains insufficient evidence of restart convergence.
This narrows the required-constraint convergence rule in
[ADR 0025](0025-filter-and-terminally-reconcile-actionable-advice.md) for
non-blocking recovery. Ownership, generation fencing, and expiration remain
with SAC under [ADR 0026](0026-classify-advice-expiration-in-scheduler-controller.md)
and [ADR 0027](0027-route-each-advice-generation-to-one-reconciler.md).

### Limit exclusions to the scheduling opportunity

After observing a restart, SAC attempts an exclusion update when fresh Slurm
state shows that the same job's current attempt is unheld and pending for
resources (Slurm reason `Resources`).
Other pending reasons can be observed until the opportunity opens or expires.
After a confirmed restart, expiry closes the remaining exclusion opportunity
without abandoning recovery.
SAC targets the scheduler job ID, using the task ID for an array job. If
the observed attempt is newer than N+1, SAC warns with both attempt
numbers and proceeds if the job is eligible. Slurm checks that the job
is still pending when applying a changed exclusion list. A requeue between
observation and the command can move the update to a newer pending attempt
under the same job ID.

Use the scheduler response together with fresh observations to determine the
outcome. Confirmed exclusions on the current post-restart attempt count as
applied, including constraints already satisfied before a command. A
state-change rejection or definitive update failure closes the opportunity
with the corresponding reason.
An ambiguous result, such as a timeout, requires fresh evidence before
retrying or classifying the update. A successful requeue remains a successful
recovery even if none of the exclusions are applied.

### Record the exclusion outcome separately from restart success

SAC reports exclusion outcomes through generation-scoped convergence
reasons. Job Manager projects them onto the same eligible per-node FAST
attribution records defined by
[ADR 0061](0061-restore-attribution-results-and-exclusion-outcomes.md).
Persist `APPLIED` for confirmed constraints and `NOT_APPLIED` for exclusions
with evidence of a terminal miss or failure. Preserve `UNKNOWN` when evidence
is inconclusive and `NOT_APPLICABLE` for findings that never requested an
exclusion. Non-blocking convergence alone cannot imply `APPLIED`.
Accept and project outcomes idempotently so duplicate, delayed, or stale
reports cannot overwrite confirmed outcomes or affect a different generation.

Publish the outcome and reason through the existing best-effort Audit Trail,
with the Advice identity and generation, source and successor attempt
identities, and affected exclusions. Record skipped opportunities as well as
attempted updates. Attribution persistence and recovery proceed independently
of audit delivery under [ADR 0038](0038-catalog-audit-event-payloads-and-identifiers.md).
For non-blocking recovery, successful requeue is the command-timing milestone
for restart latency under
[ADR 0048](0048-start-recovery-traces-in-backend-and-share-observations.md).
Later exclusion reconciliation does not add a second restart milestone.

## Consequences

Opted-in workloads can become schedulable while attribution is still running.
Slurm may allocate a node that the eventual diagnosis would have excluded.
The existing blocking default preserves exclusion ordering for workloads
that require it. DAG release, termination, watchdog behavior, and the
attribution provider contract keep their existing behavior.

Enable the new mode only after Job Manager, the Gateway, and SAC understand
the mode and outcome contract. An older controller can interpret new
restart-only Advice as a held restart followed by release. Before enabling
the feature on a supported Slurm version, verify pending-to-running races,
array-task targeting, and scheduler rejection handling through the
production scheduler interface. Scheduler-action changes require human
review.

## Alternatives Rejected

- Wait for attribution before issuing unheld requeue. This still puts
  attribution latency on the path to scheduling eligibility.
- Let SAC requeue directly on failure. This bypasses Job Manager's restart
  decision and can race a backend stop decision.
- Hold the successor briefly for attribution. This adds scheduling delay
  even for workloads that choose immediate eligibility.
- Treat missed exclusions as failed recovery. This loses the distinction
  between a successful restart and a missed opportunity to steer placement.
