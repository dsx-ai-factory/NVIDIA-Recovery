# Job Array Support Implementation Plan

This is the delivery plan for
[ADR 0054](../decisions/0054-recover-slurm-array-tasks-independently.md), not a
claim that array support is implemented. The ADR owns identity, policy, and
scope; this document keeps implementation sequencing outside the decision.

## Implementation Progress

The task identity phase normalizes plain and wrapped Slurm array IDs, preserves
task zero, skips synthetic ranges, and rejects malformed or conflicting identity.
Job Manager projects the array ID into `job_group_id`; storage preserves known
identity across partial upserts and checks conflicts under the existing row lock.
HTTP/MySQL tests cover sibling grouping, distinct attempts, metadata round trips,
and rejected updates.

Task recovery reuse is covered by the tests and documentation in
[PR #64](https://github.com/dsx-ai-factory/NVIDIA-Recovery/pull/64), following
the task identity implementation in
[PR #62](https://github.com/dsx-ai-factory/NVIDIA-Recovery/pull/62).
No additional recovery business logic is needed for canonical task IDs.
Generic recovery hardening is a separate follow-up in
[PR #70](https://github.com/dsx-ai-factory/NVIDIA-Recovery/pull/70).
Checkpoint association is implemented under
[ADR 0063](../decisions/0063-resolve-checkpoint-ownership-in-job-manager.md).
The [array task scenarios](../../tests/e2e/scenarios/58-array-task-recovery)
exercise independent retry budgets across a controller restart, checkpoint
saves through raw and composite log labels, and task-scoped audit reads.
Live qualification remains a release gate.

Focused verification:

```bash
make GO_PACKAGES=slurm-advisor-controller verify-go
scripts/ci/test-python.sh --package job-manager --package recovery-libs
uv run --locked --package job-manager pytest -q job_manager/tests/integration/test_array_identity.py
```

## Starting Point

Repository inspection at `8cb8739` found reusable partial support:

- [Squeue conversion](../../slurm-advisor-controller/internal/slurm/json_conversion.go)
  already builds composite task IDs and skips unset task IDs, but its numeric
  wrapper does not accept the plain integer forms handled by the reference.
- [Sacct conversion](../../slurm-advisor-controller/internal/slurm/sacct_conversion.go)
  already groups rows by composite ID, but assumes a plain array parent and a
  wrapped task ID. Attempt indices are reconstructed from accounting groups;
  consistency with active restart counts needs coverage for interleaved tasks
  and incomplete history.
- [Job publication](../../slurm-advisor-controller/internal/heimdall/upsert.go)
  already carries the four Slurm identity keys in scheduler metadata.
- [Job Manager metadata projection](../../job_manager/job_manager/job_scheduler_metadata.py)
  projects `slurm_array_job_id` into `job_group_id`. Job records and
  `/job_groups` expose that grouping relationship.
- [Retry policy](../../recovery_libs/recovery_libs/advice/requeue.py) evaluates
  the attempt index and checkpoint history selected by `job_id`. Correct task
  identity can reuse this policy without a new array budget.
- [Job Manager event matching](../../job_manager/job_manager/service.py)
  resolves checkpoint ownership using registered job and group records, then
  uses the resolved task ID to match and update the attempt.
- Watcher forwards the original checkpoint event. Checkpoint detections and
  associations are omitted from the audit trail under
  [ADR 0063](../decisions/0063-resolve-checkpoint-ownership-in-job-manager.md).

The Warthog reference inspected for this proposal is
`warthog_libs/warthog_libs/storage/dataclass.py`: `parse_slurm_int`,
`parse_slurm_array_task_id`, and the `squeue`/`sacct` identity parsers. Reuse the
plain/wrapped numeric parsing, task-zero handling, and synthetic-row distinction.
Reuse this repository's existing job-group persistence; do not import the
reference's in-job cycles or orchestrator lifecycle.
Add sanitized local fixtures; implementation and tests must not require a
checkout of that reference repository.

## Delivery Order

The delivery order is decision, task identity (#62), recovery-reuse coverage
(#64), generic hardening (#70), checkpoint association, then end-to-end
qualification. Each change remains independently reviewable. This is the order
of implementation and review, not permission to enable each partial feature in
production: checkpoint-based stop decisions require phase 4 association evidence,
and production array recovery requires phase 5 qualification.

| PR | Scope | Evidence required |
| --- | --- | --- |
| 1: Decision | Review ADR 0054 and this plan; record acceptance when selected. | Identity, retry, checkpoint, audit, and scope choices reviewed together. |
| 2: Task identity | Normalize SAC `squeue`/`sacct` parsing, preserve metadata through publication and backend round trips, and validate conflicting identity at the owning boundary. Extend Job Manager's `project_job_scheduler_fields()` to project `slurm_array_job_id` into the existing `job_group_id` field. | Both numeric representations produce the same task ID; task zero survives; synthetic ranges and invalid identities produce no actionable job; array tasks share their array ID as group ID while standalone IDs remain unchanged. |
| 3a: Task recovery reuse | Reuse the existing standalone recovery business logic with canonical task identity from PR #62; change production logic only if isolation tests expose a gap. | Two siblings have independent retry allowances and checkpoint-history queries; command retry/bootstrap, scheduler selectors, and watchdog timers remain task-specific. |
| 3b: Generic recovery hardening | Separately strengthen accounting reconstruction, successor discovery, snapshot precedence, identity validation, and log ownership for standalone jobs and array tasks. These are observation/ownership safeguards, not a new array recovery sequence. | Partial/reordered history cannot misidentify attempts; delayed Advice cannot mutate a successor; conflicting identity and ambiguous log ownership fail closed. Document format compatibility and remaining limitations explicitly. |
| 4: Checkpoint association | Resolve the checkpoint owner in Job Manager using the registered mode and indexed task alias under [ADR 0063](../decisions/0063-resolve-checkpoint-ownership-in-job-manager.md). Persist saves against the resolved attempt. | Saves update the matching task attempt; loads leave saved progress unchanged; delayed registration retries; ambiguous events do not alter progress; sibling checkpoints cannot postpone another task's stop decision. |
| 5: End-to-end qualification | Close audit propagation/query gaps across producers, update the release audit catalog, add isolated array scenarios, and update current support/operations documentation. | Real task failures, checkpoint ingestion, persisted audit reads, and unaffected siblings are demonstrated through production interfaces. |

Tests that prove a change belong in its owning PR; the final PR adds integration
evidence rather than deferring correctness checks. If a seam already satisfies
the contract, retain it and add only justified behavioral coverage.

### Task recovery implementation

Phase 3a requires no additional production business logic on top of task identity.
Behavioral tests exercise the existing retry/checkpoint policy, Advice controller,
scheduler commands, and watchdog using distinct canonical task IDs. Group identity
does not select recovery work or share retry allowance. The bootstrap test proves
that command failures retry the same attempt while a sibling's observed successor
converges independently.

Checkpoint-policy tests supply histories already associated with canonical task
IDs. They prove task-scoped lookup and policy reuse, not that ingested checkpoint
events reach those histories. Until phase 4 resolves event identity before lookup
and persistence, a task can appear to have no saved checkpoint despite saving one,
causing a configured checkpoint-based stop threshold to end recovery early.
Phase 3a adds no runtime gate or array-specific checkpoint-policy exception.

Accounting reconstruction and log ownership hardening belong to phase 3b, not to
the independent-task recovery state machine. Phase 3a does not establish safety
with incomplete accounting history or qualify supported Slurm versions. Its
two-task harness scenario is additional integration coverage, not a substitute
for phase 5 qualification. Checkpoint ingestion changes remain phase 4.

For each concrete array task, use the array submission ID as `job_group_id`,
`<array_job_id>_<array_task_id>` as `job_id`, and that task's attempt index as
`job_attempt_index`. Carry the Slurm IDs in `scheduler_metadata`; project only
the array ID into the existing Job Manager group field. Keep group-level listing
and filtering available for siblings, while Advice, retries, checkpoints, and
audits continue to use the task's `job_id` and attempt. The indexed raw-task
alias stays internal to Job Manager storage.

## Checkpoint Log Identifiers

Use `%j` or `%A_%a` to label independent array task logs. A bare `%A`
identifies the parent array and is reserved for coordinated mode.
Job Manager uses the registered execution mode to interpret a numeric label
that matches both the array ID and a task's raw allocation ID. A bare
`%A` in independent mode is a misconfiguration that Job Manager cannot
reliably distinguish from `%j` after collection. The raw-ID collision case
in the E2E suite uses `%j` so it exercises the supported producer contract.

## Behavioral Acceptance

- With an effective `max_requeue_times` of two, task A stops after its second
  requeue while task B can still use its own remaining allowance. Include a
  controller restart and backend rediscovery. Verify the configured system cap
  still applies. Failed command retries are not successful workload requeues.
- Exercise the task whose raw job ID equals the array submission ID. Every
  mutating command still selects the composite task ID. Unrelated siblings
  continue unchanged, including pending tasks represented by a synthetic row.
- Interleave accounting rows from multiple tasks and attempts, including
  duplicate rows and incomplete responses. Never merge siblings, turn a step
  into an attempt, or reset an established attempt index from partial history.
  Verify `squeue` and `sacct` resolve the same attempt UUID.
- Cover array IDs and task IDs in supported plain/wrapped forms, task zero,
  unset wrappers, negative or sentinel values, invalid types, and a concrete
  task appearing after a synthetic pending-range observation.
- Upsert two tasks from one array and a standalone job through the existing
  API. Verify the tasks persist with the same `job_group_id`, distinct
  composite `job_id` values and independent attempt indices; group-filtered
  reads include both tasks and exclude the standalone job. Partial metadata
  updates must preserve the established group, and conflicting array identity
  must be rejected.
- Ingest checkpoints through the production log/event path using both composite
  task IDs and raw task IDs, including a raw task ID equal to its parent ID.
  Cover conflicting identity, labels without a matching task, shared paths,
  explicit attempts awaiting registration, delayed events from an older attempt,
  and duplicate delivery at the appropriate test levels. Checkpoint loads must
  leave saved progress unchanged.
- Query persisted audits through the authenticated gateway by task ID and by
  exact attempt UUID. Verify anomaly detection, decisions, actions, and terminal
  outcomes where the scenario exercises them. Task A queries must
  exclude B; whole-job reads for A must include A's retries. Verify audit payload
  identity agrees with its envelope and sibling event deduplication is separate.
- Keep ordinary jobs, observe mode, environment/partition admission, action
  acknowledgement, delayed Advice, and the watchdog's existing release policy
  covered. Audit delivery failures must not trigger a scheduler action retry.

Use focused parser, policy, producer, and gateway contract tests with sanitized
fixtures. Run owning `make verify-<area>` targets and the Slurm controller
harness for scheduler changes. Final E2E scenarios follow
[ADR 0052](../decisions/0052-run-e2e-tests-as-isolated-staged-scenarios.md), using
production submission, ingestion, and HTTP observation interfaces. Assertions
must establish task isolation and persisted outcomes, not merely generated
metadata text. Scheduler-action changes require human review.

### Run the array task scenarios

Run on a disposable action-enabled Slurm stack. The scenarios launch their
own arrays. They temporarily configure Job Manager retry policy, and the
retry-budget scenario also restarts Slurm Advisor Controller.

```bash
E2E_PROFILE=advisor-act E2E_SCENARIOS=58-array-task-recovery make e2e
```

The checkpoint cases send application output through the configured collector
and Watcher. The recovery cases inspect live Slurm state and accounting,
persisted Job Manager records, and exact-attempt and whole-task gateway
audit reads. Parser tests verify that synthetic pending-range rows are
skipped and that a concrete task in the same response is retained. A controller
test covering the transition from a synthetic range in one observation to a
concrete task in a later observation is still pending.

## Rollout and Compatibility

Deploy event and metadata readers before enabling their producers.
Qualify every deployed Slurm JSON version using
captured, sanitized output. Recovery is Advice-only (ADR 0045); the eager
compatibility path has been removed. Backend retry and checkpoint stop policy
precede creation of a successor.

Do not enable checkpoint-based stop decisions for array workloads until phase 4
demonstrates checkpoint association through the production ingestion path. This
is a rollout prerequisite, not an automatic runtime exemption implemented by
phase 3a. Keep production array recovery disabled until the remaining accounting,
checkpoint-association, and phase 5 qualification requirements are satisfied.

Apply the indexed `canonical_job_id` migration before deploying the new Job
Manager consumer. Coordinated group event storage is deferred. Before enabling array recovery, inspect
existing array-related records for raw-ID/composite-ID
duplicates and missing identity metadata. Preserve historical IDs and audit
records; if reconciliation is needed, design and review it separately instead
of guessing a migration. Resolve how incomplete retained accounting can confirm
an attempt before enabling mutation; if identity cannot be established, defer
the action and report the gap.

Disable scheduler actions for affected array workloads before rolling back to
a controller whose task parsing or action targeting is unqualified. Retain
metadata and audit history, and do not turn composite IDs back into array IDs.
Update the current architecture's simple-job limitation only after the final
qualification evidence passes.
