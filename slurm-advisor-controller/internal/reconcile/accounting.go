// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package reconcile

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/dsx-ai-factory/nvidia-recovery/slurm-advisor-controller/internal/cluster"
	"go.uber.org/zap"
)

// Allow delayed or incomplete accounting observations to converge without
// polling an indefinitely stale Slurm record every sync.
const maxConsecutiveAccountingMisses = 20

func (c *Controller) readAccounting(ctx context.Context, snapshot *ControllerSnapshot, observation *SyncObservation) error {
	for key := range c.accountingMisses {
		_, candidate := snapshot.JobKeys[key]
		_, active := snapshot.ActiveJobs[key]
		if active || !candidate {
			delete(c.accountingMisses, key)
		}
	}
	if len(c.latestExhaustedAccountingAttempt) != 0 {
		for key := range snapshot.ActiveJobs {
			if index, exhausted := c.latestExhaustedAccountingAttempt[key.JobID]; exhausted && key.AttemptIndex >= index {
				delete(c.latestExhaustedAccountingAttempt, key.JobID)
			}
		}
	}

	requests := accountingRequestKeys(*snapshot)
	eligible := requests[:0]
	for _, key := range requests {
		index, exhausted := c.latestExhaustedAccountingAttempt[key.JobID]
		if (!exhausted || key.AttemptIndex != index) && c.accountingMisses[key] < maxConsecutiveAccountingMisses {
			eligible = append(eligible, key)
		}
	}
	if len(eligible) == 0 {
		return nil
	}

	startedAt := time.Now()
	jobs, err := c.JobReader.FinalizedJobs(ctx, eligible)
	observeSource(observation, SourceSlurmAccounting, err, len(jobs), time.Since(startedAt))
	if ctx.Err() != nil {
		return errors.Wrap(err, "read targeted finalized Slurm jobs")
	}

	c.admitAccountingJobs(snapshot, jobs)
	return errors.Join(errors.Wrap(err, "read targeted finalized Slurm jobs"), c.recordAccountingMisses(ctx, *snapshot, eligible, jobs, err == nil))
}

// Exhaustion removes a polling key without establishing whether the attempt
// finished. Older Advice still targets the same Slurm job ID.
func (c *Controller) accountingAdviceBlocked(key cluster.JobAttemptRef) bool {
	index, exists := c.latestExhaustedAccountingAttempt[key.JobID]
	return exists && key.AttemptIndex <= index
}

func (c *Controller) admitAccountingJobs(snapshot *ControllerSnapshot, jobs []cluster.JobExecutionRecord) {
	admitted := make([]cluster.JobExecutionRecord, 0, len(jobs))
	for _, job := range jobs {
		key := jobAttemptRef(job)
		if _, active := snapshot.ActiveJobs[key]; active {
			if environmentAdmission(c.controllerEnvironment(), job).Admitted {
				admitted = append(admitted, job)
			}
			continue
		}
		if c.admitJob(snapshot, job) {
			admitted = append(admitted, job)
			continue
		}
		if c.retainMissingEnrollment(*snapshot, key) && isTerminalAccountingState(job.State) {
			snapshot.statusOnlyAccountingJobs[key] = job
		}
	}
	for _, job := range admitted {
		if !environmentAdmissionBlocks(*snapshot, jobAttemptRef(job)) {
			addAccountingJob(snapshot, job)
		}
	}
	// Apply all fresh rejection decisions before allowing a status-only write.
	for key := range snapshot.statusOnlyAccountingJobs {
		if !c.retainMissingEnrollment(*snapshot, key) {
			delete(snapshot.statusOnlyAccountingJobs, key)
		}
	}
}

// Comment loss can precede queue disappearance. Keep the exact discovery key
// until accounting resolves it, even though the fresh job is still excluded
// from action and Advice evaluation.
func (c *Controller) retainMissingEnrollment(snapshot ControllerSnapshot, key cluster.JobAttemptRef) bool {
	_, tracked := snapshot.trackedJobs[key]
	explicitRejection, rejected := snapshot.latestExplicitEnvironmentRejection[key.JobID]
	return tracked &&
		c.modePolicy().DefaultMode != cluster.JobModeIgnore &&
		snapshot.EnvironmentAdmissions[key].Reason == EnvironmentAdmissionNotOnboarded &&
		(!rejected || explicitRejection < key.AttemptIndex)
}

func isTerminalAccountingState(state cluster.JobState) bool {
	// REQUEUED is terminal for this exact attempt and is published as failed.
	return isFinalJobState(state) || state == cluster.JobStateRequeued
}

func (c *Controller) recordAccountingMisses(
	ctx context.Context,
	snapshot ControllerSnapshot,
	requests []cluster.JobAttemptRef,
	jobs []cluster.JobExecutionRecord,
	complete bool,
) error {
	returned := make(map[cluster.JobAttemptRef]cluster.JobState, len(jobs))
	for _, job := range jobs {
		returned[jobAttemptRef(job)] = job.State
	}
	var errs []error
	for _, key := range requests {
		if _, active := snapshot.ActiveJobs[key]; active {
			continue
		}
		status, found := returned[key]
		if found && isTerminalAccountingState(status) {
			delete(c.accountingMisses, key)
			continue
		}
		if !found && !complete {
			continue
		}
		if c.accountingMisses == nil {
			c.accountingMisses = make(map[cluster.JobAttemptRef]int)
		}
		misses := c.accountingMisses[key] + 1
		if misses == maxConsecutiveAccountingMisses {
			if err := c.SeenJobs.Forget(ctx, key); err != nil {
				errs = append(errs, errors.Wrapf(err, "forget job %s attempt %d after accounting retry limit", key.JobID, key.AttemptIndex))
				continue
			}
			if c.latestExhaustedAccountingAttempt == nil {
				c.latestExhaustedAccountingAttempt = make(map[string]int32)
			}
			recordLatestAttempt(c.latestExhaustedAccountingAttempt, key)
			if c.Logger != nil {
				c.Logger.Warn("Slurm accounting retry limit reached without a terminal state",
					zap.String("job_id", key.JobID), zap.Int32("attempt_index", key.AttemptIndex), zap.Int("polls", misses))
			}
		}
		c.accountingMisses[key] = misses
	}
	return errors.Join(errs...)
}
