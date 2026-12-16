# ADR 0068: Attribute Kubernetes Logs by Source Time and Reported Attempt Boundaries

Status: proposed

Date: 2026-11-25

> **Implementation note (2026-12-16):** The [collector profile](https://github.com/dsx-ai-factory/NVIDIA-Recovery/pull/126)
> ends at Loki. Existing Watcher queries select `slurm-app-log`, so Kubernetes
> selection and Pod UID mapping remain unverified.

## Context

Enrollment stamps a stable job UUID on Pod templates. Native controllers
can replace Pods without consulting Recovery. Updating templates on every
attempt would create churn and put admission on the restart path.

## Decision

Reuse the same attempt matching as Slurm. Alloy reads
`recovery.nvidia.com/job-id` as `job_id` and preserves source time, Pod UID,
container and node. Keep attempt identity off Pods. Trust Kubernetes labels
and metadata for telemetry. A copied label can mix unrelated output into a
job's logs. A log label alone never authorizes a workload change.

[Discovery](0065-publish-kubernetes-workloads-through-workload-map.md) upserts attempts and observed execution times. Advance the attempt
when controller evidence indicates a job-wide restart that may reload a
checkpoint, such as JobSet recreating its child Jobs. A container retry or
isolated worker replacement alone stays in the same attempt. We accept
missing some in-process restarts, suspend/resume cycles and worker-group
restarts when controllers expose no reliable generation.

Watcher may stamp the latest known attempt when the line's source time
falls in its execution window. Job Manager continues to honor explicit
attempts and use its existing fallback otherwise. Historical audit matching
does not override delivery. Keep discovery and log collection asynchronous.
Neither controller publication before the first line nor a serialized
history snapshot is required.

Select `appName="kubernetes-app-log"` in Kubernetes workflows. Treat a Pod
as one logical log source across containers, keyed by Pod UID. Preserve
container metadata for diagnosis. Verify selection, field mapping and ordinary attempt association in the
integrated workflow with a known job and a whole-job restart.

## Consequences

Clock skew, timestamp rounding, overlapping shutdown output and delayed
registration can lose a match or assign a line to the wrong attempt. An
open attempt can absorb early output from its successor. We accept these
limits to reuse the existing delivery path without clock calibration or
a second Kubernetes matcher.

Logs arriving behind the polling cursor may remain searchable but unseen
by Watcher. Job Manager redelivery cannot recover an unread line. Sidecar
output may also mask a quiet worker. Revisit replay, lag Events or container
filtering when observed failures justify their cost. These are outside the
initial collector scope.

## Alternatives Rejected

- **Per-attempt Pod mutation** adds restart coordination and admission work.
- **Reading the current attempt during collection** mislabels buffered output.
- **Counting every retry** splits a continuing job into artificial attempts.
