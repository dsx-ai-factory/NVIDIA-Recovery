# Publish late start times for superseded JobSet attempts

Status: Approved

## Problem

When a JobSet advances its restart counter, discovery closes the older attempt
with the evidence available at that point. A Pod watch can later deliver a
sandbox-ready transition for that older attempt. The placement index retains
the timestamp under the correct attempt, but reconciliation skips the closed
attempt. Its start can stay missing in Job Manager until workload deletion.
[Discovery ADR](../decisions/0065-publish-kubernetes-workloads-through-workload-map.md)

## Proposed change

During reconciliation of a present JobSet, check tracked attempts for the same
namespace, workload UID, and job ID with an index below the observed restart
generation. Use the exact attempt's retained minimum sandbox-ready time from
the placement index. The Pod's child Job must supply the restart generation.
If the child Job delete arrives before readiness, the index retains timing
attribution for a previously classified Pod with the same UID, owner UID, and
job ID. The deleted Job's Pods stop contributing live node membership.
The existing Pod watch already queues the JobSet when
this evidence changes. Keep the existing initial supersession write.
[Discovery reconciler](../../kubernetes-job-controller/discovery.go) ·
[Pod watch](../../kubernetes-job-controller/manager.go) ·
[Placement index](../../kubernetes-job-controller/pod_placement.go)

For an acknowledged terminal attempt, use the existing terminal enrichment
path to fill a missing start or move it earlier. Preserve the stored outcome,
termination reason, end time, and nodes. A missing, equal, later, or
incompatible candidate is a no-op. For a pending terminal write, retain the
new timing separately and retry the exact pending request. Apply the retained
timing after acknowledgment against the stored outcome and timestamps. Use
the existing exact-row read-back for ambiguous replies and the reconcile
queue for transient errors. An enrichment error should still allow publication
of the current attempt, and a permanent rejection should stop retries for that
write. The existing Job Manager merge supports the update.
The same job-ID uniqueness check gates current attempt publication and new
enrichments for the present workload, including its current terminal attempt.
A previously sent terminal write can still settle against the exact attempt.
[Job Manager storage guard](../../recovery_libs/recovery_libs/storage/mysql_storage.py)

Keep startup inventory limited to open attempts. This fix can publish late
evidence while the terminal attempt is still tracked in memory. If discovery
restarts before the enrichment commits, it may lose the chance to update an
already-closed attempt. Reading terminal history at startup would expand the
inventory and is outside this design.
[Startup inventory](../../kubernetes-job-controller/inventory.go)

## Verification

- Deliver an attempt-0 Pod's readiness update through the watch path after
  attempt 1 has been published. With the JobSet still present, verify that row
  0 gains its start and keeps its outcome, end, and nodes. Row 1 keeps its own
  timing. Replaying the same evidence causes no additional write.
- Cover an ambiguous initial closure and an ambiguous enrichment. Verify that
  the original closure is retried unchanged when needed and that a committed
  enrichment is recognized on read-back.
- Verify that evidence from the current attempt, a different workload UID, or
  an unclassified generation cannot update the older row.
