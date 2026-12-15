# ADR 0067: Publish Terminal Slurm Status After Comment Loss

Status: accepted

Date: 2026-12-11

Partially supersedes the fresh onboarding requirements in
[ADR 0014](0014-route-slurm-jobs-by-aps-environment.md) and
[ADR 0037](0037-filter-sac-bootstrap-by-aps-environment.md) for terminal status
publication on an existing, previously admitted attempt.

## Context

Slurm job tooling can update a job comment independently of Recovery. If a
tracked attempt disappears from `squeue` and its accounting record has lost the
`APS` or `HEIMDALL` specification, dropping that record can leave Recovery
displaying a nonterminal state indefinitely, even when Slurm reports completion.
An accounting row can also carry a nonterminal state after the attempt
disappears from `squeue`. Treating the row's presence as terminal evidence can
end tracking before Slurm reports the outcome.

## Decision

When fresh Slurm accounting provides a terminal outcome for the exact
`(job_id, attempt_index)` of an existing Recovery record and the onboarding
specification is missing, permit publishing its terminal status and available
lifecycle timestamps. Require prior ownership established through admitted
`squeue` tracking or a verified existing Slurm attempt discovered from Job
Manager. An Advice target alone does not establish prior admission. Validate
ownership of the existing record in the same backend transaction that updates
the status. Keep previously admitted attempts discoverable when their live
comments lose enrollment before they disappear from `squeue`.

Preserve the stored recovery configuration. An explicit environment mismatch
or applicable `ignore` decision still blocks publication. The terminal status
exception grants no authority for Advice reconciliation or scheduler actions.
Log a warning when using the exception, including the attempt and the
admission reason.

Bound per-attempt accounting polls that successfully return either no matching
row or a nonterminal row while the attempt is absent from `squeue`. A command
failure leaves this allowance available. A freshly admitted `squeue`
observation resets the allowance. A terminal observation leaves publication
retryable until it succeeds or Job Manager definitively rejects ownership.
Report exhaustion without inventing a terminal state. Keep the newest
exhausted attempt per job for the life of the process, or until fresh admitted
`squeue` evidence supersedes it, to block unsafe later Advice actions targeting
the same or an older attempt. This refines the retry behavior in
[ADR 0046](0046-preserve-successful-slurm-accounting-results.md).

## Consequences

Recovery can close an existing attempt after scheduler comment loss while
continuing to use fresh enrollment and routing for discovery and scheduler
actions. An unresolved attempt can remain nonterminal in Recovery after the
controller exhausts its accounting poll allowance.

## Alternatives Rejected

- Apply the full accounting admission check to terminal status publication.
  Comment loss can strand a previously tracked attempt in a nonterminal state.
- Admit every targeted accounting record. A lookup seeded by Advice alone
  would be sufficient to bypass fresh enrollment.
- Poll nonterminal accounting indefinitely. An inconsistent scheduler record
  could consume polling capacity for the lifetime of the controller.
