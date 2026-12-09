# ADR 0064: Stage Blocking Recovery Before Attribution

Status: accepted

Date: 2026-12-07

> **Implementation note (2026-12-07):** Job Manager carries a provisional
> abandonment that rules out requeue in the finalized generation's pending
> status, so SAC can still finish an observed held successor. Attempts with
> an existing attribution request claim retain the attribution-first path.

[ADR 0066](0066-support-non-blocking-attribution.md) extends the staged flow to
opted-in jobs that can requeue without a hold.

## Context

In the current automatic Slurm failure-recovery path, Job Manager publishes
`RESTARTED` Advice after FAST attribution. The Slurm Advisor Controller (SAC)
then requeues with a hold, applies any node exclusions, and releases the
successor. Waiting for attribution before requeueing consumes part of Slurm's
retention window for the failed source record. If Slurm purges that record
first, SAC can lose the opportunity to restart the job. FAST attribution
also delays remediation when Watcher detects an actionable anomaly, such
as a hang, while the attempt is still running.

The former eager path issued `requeuehold` from the scheduler observation
alone, allowing a successor before Job Manager had evaluated recovery policy.
[ADR 0045](0045-require-advice-before-slurm-requeue.md) removed that path.
Requeue timing and scheduling eligibility can be controlled separately while
retaining Job Manager's authority to authorize recovery.

## Decision

### Authorize the held restart early

Job Manager applies the same restart policy to committed scheduler failure
evidence and to committed actionable Watcher anomalies matched to the exact
attempt. An actionable Watcher anomaly can authorize a restart while the
source attempt is still running. Evaluate application cancellation, retry
limits, checkpoint-progress stopping, applicable DAG gates, and event-specific
eligibility before publishing `RESTARTED(N)` with `finalized=false`.

Reuse the shared actionable anomaly classification in
[`ACTIONABLE_ANOMALY_TYPES`](../../recovery_libs/recovery_libs/schema/job_manager/models.py)
as the type filter. Apply the existing state and policy checks for
types with additional conditions, including completion policy for `END`.
Eligibility to request attribution alone does not authorize a restart.
If both trigger paths report the same attempt, they share a single restart
recommendation.

Use one Advice identity for source N and add an optional, scheduler-neutral
`finalized` boolean to the nested `AdviceRecommendation`. The recommendation
can be Ready and actionable while `finalized=false`, meaning the Advisor is
still computing the information needed to finish it. For Slurm restart
Advice, this authorizes creation of a held successor. `finalized=true`
authorizes finishing the recommendation, which for Slurm means applying
any required constraints and releasing the successor. An absent value
preserves the existing interpretation of `RESTARTED` Advice as ready to
complete. The outer Advice message and readiness semantics stay the same.

### Keep the successor held until the recommendation is ready

SAC issues `scontrol requeuehold` against applicable source N as soon as it
sees the actionable recommendation. It leaves N+1 held while the current
recommendation has `finalized=false`. Fresh observations of a requeued
source or successor suppress repeat requeues across reconciliation passes
and generations.
Pending attribution alone cannot make the Advice converge or authorize a
constraint update or release.

Job Manager persists the applicable FAST result for source attempt N,
sets `finalized=true`, and publishes the final constraints on the same
Advice. Use the existing FAST result delivery rules for the attribution
request associated with the recovery. Results from unrelated requests or
attempts cannot finalize it. Job Manager advances the generation
in the same Advice update, including when the result has zero exclusions.
If SAC first sees the finalized generation, it uses fresh scheduler state to
determine what remains to do. An eligible source can still be
requeued with a hold. An exact held successor skips requeue. Once the
successor is eligible for update, SAC applies the
constraints to exact attempt N+1 and releases it after any required update
succeeds. A transient failure applying required constraints leaves the
successor held for retry. SAC reports convergence after fresh scheduler
evidence confirms the finalized recommendation.

Keep one reconciliation status per Advice ID and generation, with only the
current generation's status exposed by the API. When SAC first sees the
finalized generation, an absent status leaves prior scheduler actions
unknown. SAC checks fresh scheduler state to decide which work remains.
Report `CONVERGED` only for a finalized recommendation. Earlier generations
can still record terminal abandonment for expiry or permanent rejection.

Keep sticky termination authoritative and preserve existing attempt
fencing. Duplicate and out-of-order results must not undo finalization,
replace populated constraints, or reopen canceled or stale recovery.
A later result must not revive an expired or rejected requeue against the
source. If an exact held successor already exists, the ready generation
may still complete the update and release while applicable. Preserve the
generation ownership and controller-owned expiry rules in
[ADR 0026](0026-classify-advice-expiration-in-scheduler-controller.md) and
[ADR 0027](0027-route-each-advice-generation-to-one-reconciler.md).

### Release on the existing empty FAST fallback

Preserve the attribution pipeline's existing failure handling. If a FAST
failure yields an empty result for Job Manager, that result satisfies the
FAST gate and finalizes the Advice with no new exclusions. Release can
proceed without a FAST retry. When enabled and applicable, the existing
SLOW phase can still perform attribution later and has no effect on
scheduler reconciliation. If Job Manager receives no applicable FAST
result, the Advice stays unfinalized.

Keep the existing watchdog timeout as the fallback if attribution or the
controller stalls after creating a hold. This means blocking is the normal
controller policy and the watchdog can still release after its timeout
without exclusions. SAC records the observed disposition if release happened
elsewhere and required constraints cannot safely be applied, following
[ADR 0025](0025-filter-and-terminally-reconcile-actionable-advice.md).

### Record reconciliation in the Audit Trail

Use the existing Audit Trail to record Advice publication and finalization,
the requeue-and-hold attempt and result, entry into the wait for FAST, the
constraint update or reason it was skipped, release and its result, and
terminal convergence or abandonment. Include retryable command failures,
observed prior completion of a step, and watchdog release through its
existing audit path. Record an empty FAST result as such. Include the
fallback reason where the attribution pipeline observes it. Repeated polls
of the same waiting state need no additional event.

Correlate events with the Advice identity and observed generation, source
and successor attempt identities as available, and the existing recovery
sequence. Preserve the best-effort Audit Trail delivery contract in
[ADR 0038](0038-catalog-audit-event-payloads-and-identifiers.md) and the
shared action observations in
[ADR 0048](0048-start-recovery-traces-in-backend-and-share-observations.md).

Keep source-attempt attribution and the existing exclusion evidence contract
under [ADR 0061](0061-restore-attribution-results-and-exclusion-outcomes.md).
A confirmed hold is progress toward restart. The successful release remains
the restart timing milestone under
[ADR 0048](0048-start-recovery-traces-in-backend-and-share-observations.md).

## Consequences

Policy evaluation and Advice delivery still precede requeue. Overlapping
attribution with the held restart removes FAST-result latency from the
time to create the successor and keeps the attribution gate on scheduler
eligibility during normal reconciliation.

Upgrade Job Manager, the Gateway, and SAC together through the coordinated
stack release. The upgraded SAC continues reconciling existing Advice that
omits `finalized`. A legacy SAC can release early if it consumes an explicit
`finalized=false` recommendation, so mixed-version operation must avoid that
producer-to-consumer combination. Qualify the sequence through the production
controller and scheduler interfaces. Cover an actionable Watcher anomaly on a
running job, an attribution-only signal that leaves it running, and failure and
Watcher triggers for the same attempt. Also cover legacy Advice, delayed and
zero-exclusion results, release on an empty FAST fallback, a result arriving
before the first controller poll, duplicate reconciliation, retry of failed
updates, and correlated audit outcomes. Scheduler-action changes require
human review.

## Alternatives Rejected

- Wait for attribution before publishing restart Advice. This leaves FAST
  latency in the source record's retention window.
- Restore scheduler-side eager requeue on failure. This can create a
  successor before the backend's stop policy is evaluated.
- Use an empty exclusion list as the wait signal. A completed result can
  legitimately produce zero exclusions and must still allow release.
