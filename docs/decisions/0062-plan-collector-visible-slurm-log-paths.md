# ADR 0062: Plan Collector-Visible Slurm Log Paths

Status: proposed

Date: 2026-11-17

## Context

The optional Slurm log materializer uses source basenames in a flat directory.
Different sources can have the same basename, and arbitrary names may not carry
the job ID or extension expected by a collector. Changing a link name without
changing the published path breaks the filename relationship used by Watcher
and Job Manager. [ADR 0002](0002-carry-slurm-log-paths-in-scheduler-metadata.md)
keeps that relationship behind scheduler metadata and the Job Manager projection
boundary. [ADR 0004](0004-materialize-slurm-log-links.md) describes the existing
ownership and asynchronous filesystem behavior; its acceptance remains unresolved.

## Decision

Propose an independently opt-in naming extension to the existing materializer.
`SLURM_ADVISOR_LOG_LINKS_RENAME_ENABLED` (Helm:
`controller.logLinks.renameEnabled`) defaults to false and requires materialization
to be enabled. Existing APS-prefixed primary paths retain their basenames.
Other eligible primary paths get a deterministic `.log` name containing a bounded
sanitized stem, the first 64 bits of the source path's SHA-256 digest, the attempt
index, canonical Slurm job ID, and UTC submission time. The digest avoids ordinary
basename collisions; existing collision refusal remains the final authority.
Missing submission identity never causes the controller to invent a timestamp.

One pure naming function serves publication and materialization. Fresh active
and final accounting records publish the planned renamed paths through
`scheduler_metadata.slurm_log_file_paths`; Job Manager continues to project that
list without new public Advisor fields or scheduler-specific gateway behavior.
`scheduler_metadata.app_log_link_targets` maps each renamed path to its original
source. It is an adapter-produced description, not authority for filesystem access.
Planning preserves original scheduler snapshots and caches and performs no
filesystem I/O. Unplannable or out-of-root paths retain their source metadata.

Published paths describe an eventually consistent plan, not successful file
creation. Filesystem work stays asynchronous and independently validates source
roots, ancestors, and ownership. Failures must not block job-state publication
or Advice. Generated names are verified during manifest recovery, including
after disabling the naming option. Adjacent application logs retain existing
basename behavior; a primary is not linked again by the adjacent scanner.

Each attempt keeps its own links: a requeue does not remove superseded attempt
links, and the existing retention cleanup still applies. Path discovery ignores
paths reported while an attempt is pending or requeued, because Slurm expands
output patterns from stale allocation data while a requeued attempt waits.
Accounting discovery also ignores attempts cancelled before they ran. Job
Manager compares link sources through `app_log_link_targets` when it drops paths
carried over from an earlier attempt.

Per-attempt links therefore require each attempt to write its own log files,
extending the unique per-attempt path default in
[ADR 0002](0002-carry-slurm-log-paths-in-scheduler-metadata.md). A shared file
that receives generated names gets a new link for each attempt; the collector
reads that link from the start and ingests the earlier attempt's lines again
under the later attempt. A shared file whose basename matches the full APS
convention, `<job name>_<job ID>_date_YY-MM-DD_time_HH-MM-SS` followed by any
suffix, instead keeps one link, so both attempts' lines appear under the same
name.
`log_file_paths_shared_across_attempts` keeps such a path in Job Manager but
does not prevent that re-ingestion. A requeued job keeps its job ID,
so a workload meets the requirement for step output by naming it with the
restart count, for example
`srun -o logs/train-%j-${SLURM_RESTART_COUNT:-0}.out`. The batch shell expands
the variable before `srun` runs, so Slurm records a distinct path for each
attempt. Slurm output patterns have no restart-count field, so batch stdout such
as `slurm-%j.out` remains shared after `scontrol requeue` or
`scontrol requeuehold`. Adjacent application logs keep their basenames and are
not renamed; names that already include a timestamp or restart cycle stay
distinct across attempts. Workloads recovered outside the controller by
submitting a new job receive a new job ID, but still need job-specific source
paths: a new job that writes to an earlier job's file gets its own generated
link to it, because an APS name carries the earlier job's ID, and the earlier
output is ingested again.

Renaming is not qualified for requeued workloads: batch stdout is shared by
every attempt of a requeued job, so enabling renaming re-ingests earlier batch
output under each later attempt. This option must remain disabled for workloads
that may be requeued until re-ingestion of shared files is prevented (see Future
Work).

## Consequences

Arbitrary primary filenames can use existing collector filename conventions
without renaming source files. Operators must keep collector job-ID extraction,
file extensions, shared mounts, and backend filename matching compatible with
the generated namespace, including canonical array-task IDs.

Changing or disabling the option leaves existing links and collector positions
in place. Operators need a controlled transition to avoid duplicate readers or
replay. Generated records add an optional `submit_time` manifest field without
changing the format version. The manifest reader ignores fields it does not
recognize, so later optional fields stay readable, and behavior that depends on
a field is gated on its presence rather than on the version. Controllers built
before this change reject unknown fields, and therefore the whole manifest,
while any generated record remains. Rolling back to such a build requires
disabling renaming and letting cleanup retire generated links first, or handling
the remaining links manually. That cost is accepted in favor of a format that
does not special-case new fields. Do not edit the manifest to force a downgrade.
These procedures concern links and ownership metadata, never deletion of source
logs.

Testing must cover:

- requeued attempts that publish only their own paths, ignore paths Slurm
  reports before the attempt runs, and ignore attempts cancelled before they ran
- Job Manager retry filtering that compares link sources for renamed paths and
  preserves the explicit sharing policy

Tests must not add hidden test-only ingress.

This proposal records the implemented opt-in contract for review and does not
accept ADR 0004 or alter scheduler-action authorization.

## Alternatives Rejected

- Rename source files: interferes with workload-owned output paths.
- Rename links without publishing their names: breaks filename correlation.
- Wait for filesystem completion before publishing jobs: allows optional log
  compatibility work to delay recovery.
- Interpret the mapping in API Gateway: crosses the scheduler-neutral boundary.
- Change default naming immediately: silently changes collector streams and
  position behavior for existing installations.
- Remove superseded attempt links after a requeue: stops new lines from being
  labeled with an earlier attempt, but a shared file is still read again under
  the new link, so it does not prevent re-ingestion.
- Reuse the earliest attempt's link for a shared source: avoids re-ingestion
  but files later attempts' lines under the earlier attempt's name.

## Future Work

Files shared across attempts are not supported. If they become a requirement,
two directions avoid mixing attempts under one name. The controller could give
each attempt its own batch stdout by updating the held job's output path between
`scontrol requeuehold` and release; that changes where the workload's output is
written and is a new scheduler action. Alternatively, the materializer could
write each later attempt's entry as a file holding only the bytes added after
that attempt started; that leaves workload files untouched but turns link
creation into continuous copying. Neither is implemented, and both need live
Slurm checks of output handling on requeue.
