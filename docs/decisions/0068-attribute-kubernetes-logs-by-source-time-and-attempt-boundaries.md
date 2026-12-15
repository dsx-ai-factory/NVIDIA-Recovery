# ADR 0068: Attribute Kubernetes Logs by Source Time and Reported Attempt Boundaries

Status: proposed

Date: 2026-11-25

## Context

Enrollment propagates one `recovery.nvidia.com/job-id` to a Kubernetes
workload's Pod templates; native replacements inherit it, and Alloy and
Discovery export it as `job_id`. Pushing attempts down to Pods would change
templates or add admission for every attempt, creating churn.

The existing path resolves attempts by time:

- **Watcher delivery:** an explicit `slurm_job_attempt` wins. Otherwise the
  source timestamp is tested only against the latest attempt (start at or before
  the timestamp, end at or after it, open when no end); a missing start never
  matches. A match is stamped as the explicit attempt.
- **Watcher audit:** historical matching picks the unique containing attempt,
  bounds a missing end by the next newer start, and returns none on overlap.
- **Job Manager:** an explicit attempt is authoritative and waits for
  registration. Otherwise it tries filename, then the same latest-attempt window.
  Unmatched events can receive bounded redelivery.

The initial discovery publisher reported submit time only. Timestamp matching
requires persisted execution boundaries and a reliable attempt index.

## Decision

Attribute Kubernetes events through this existing scheduler-neutral path:
source timestamp against scheduler-reported attempt boundaries. Do not add
per-attempt Pod labels, extra admission, or Kubernetes identity code to Watcher.

- Alloy exports `job_id` from the enrollment label and preserves source
  timestamp (never collection time), Pod UID, container, and node. It collects
  before any job row exists. Pod facts help prove and audit behavior; they do
  not select attempts.
- For the source name and path, propose reusing Watcher's composite label
  remapping, as the Run:ai deployment does. Derive `log.file.name` and
  `log.file.path` from the query-visible Pod UID and container name. This gives
  each Pod container a stable logical source identifier without requiring Alloy
  to emit a physical filename. The identifier carries no attempt information.
  No-output detection needs separate qualification because it also checks the
  published job's `log_file_paths`.
- The Kubernetes discovery controller owns the attempt index, execution start
  and end, and allocated node membership for each attempt. It derives these
  from workload and owned Pod lifecycle evidence without Pod attempt labels.
  It publishes known boundaries as `kubernetes_start_time` and
  `kubernetes_end_time` in scheduler metadata and leaves unknown boundaries
  unset. Native restarts are in scope. Which native signals define a boundary
  is undecided, since JobSet
  restart status can lag Pods and ignores suspend/resume, and PyTorchJob
  `OnFailure` restarts containers inside one Pod.
- Attribute a line only when its full source-time uncertainty interval falls
  within exactly one attempt in a consistent view of attempt history. Use a
  qualified bound on skew between node and scheduler clocks. An open attempt
  requires evidence that no unregistered successor could have produced the
  line. Lines with uncertain or overlapping boundaries remain queryable by
  job and ineligible for recovery.
- Host logs remain node- and time-scoped.

Current code does not meet the target rule:

1. A latest attempt without an end absorbs a successor's lines until the
   successor registers, in both Watcher delivery and Job Manager.
2. Window tests are inclusive at both ends and tolerate no skew between node
   clocks and scheduler times.
3. Delivery tests only the latest attempt and can stamp that match as explicit
   even when the separate audit matcher finds ambiguity.
4. Attempt history is paged without a consistent snapshot.
5. Kubernetes boundary evidence is incomplete across restart modes. A native
   restart count can identify a successor without establishing when the prior
   execution stopped emitting logs.

A log ingested behind Watcher's query cursor can remain queryable in the
backend without reaching Watcher. An event that reaches Job Manager before its
attempt is registered can receive bounded redelivery. Redelivery does not
replay logs behind the query cursor.

Until the following have independent evidence, no recovery-eligible workflow
selects Kubernetes logs, which use an application-log domain distinct from
Slurm's ([ADR 0006](0006-standardize-log-labels-and-syslog-ingestion.md)):

- Boundaries are published before a successor's Pods can log.
- Each supported controller's native boundary signals are qualified
  ([ADR 0058](0058-qualify-workload-map-independently.md)).
- The clock-skew bound is qualified for the deployment, and lines whose
  uncertainty crosses an attempt boundary remain ineligible.
- Recovery-eligible matching uses a consistent attempt history. Watcher and
  Job Manager enforce uniqueness in the delivery path, including while a
  successor may be unregistered. Latest-only and audit-only matches cannot
  confer eligibility. End-to-end tests cover concurrent history changes,
  skew, overlap, and early, late, tied, and missing boundaries.
- Pod labels are shown to belong to the enrolled workload UID, since any Pod
  creator can set a label.

## Consequences

Workloads gain no churn and Watcher gains no Kubernetes identity code, but
accuracy depends on boundary quality. Near boundaries the target rule trades
missed recovery for avoided wrong-attempt recovery. Log-derived Kubernetes
recovery stays unavailable until the gates above are met; none is validated.

## Alternatives Rejected

- **Per-attempt Pod labels or admission:** churn and an added start-path failure.
- **Parent attempt read at collection time:** collector lag mislabels old lines.
- **Native counters alone:** not whole-workload and not universal.
