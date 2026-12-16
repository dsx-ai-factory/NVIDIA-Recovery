// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package reconcile

import (
	"context"
	"slices"

	"github.com/cockroachdb/errors"
	pb "github.com/dsx-ai-factory/nvidia-recovery/api-gateway/gen/go/heimdall/v1"
	"github.com/dsx-ai-factory/nvidia-recovery/slurm-advisor-controller/internal/cluster"
	"go.uber.org/zap"
)

func isNonBlockingRestart(advice *pb.Advice) bool {
	recommendation := advice.GetAdvice()
	return recommendation.GetState() == pb.AdviceState_ADVICE_STATE_RESTARTED &&
		recommendation.GetAttributionMode() == "non_blocking"
}

func restartObserved(advice *pb.Advice, job cluster.JobExecutionRecord) bool {
	return job.AttemptIndex > advice.GetAttemptIndex() ||
		(job.AttemptIndex == advice.GetAttemptIndex() && job.State == cluster.JobStateRequeued)
}

// Job Manager can carry forward a previously confirmed requeue when
// finalization advances the Advice generation. It remains valid after the
// scheduler purges the job, although it never proves a placement outcome.
func priorNonBlockingRestartConfirmed(advice *pb.Advice) bool {
	status := advice.GetReconciliationStatus()
	return status.GetObservedGeneration() == advice.GetGeneration() &&
		status.GetDisposition() == pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_PENDING &&
		status.GetReason() == pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_DESIRED_STATE_OBSERVED
}

func completeNonBlockingRestartWithoutSuccessor(
	advice *pb.Advice, expired bool, audit *AdviceApplicationObservation,
) (AdviceSyncResult, error) {
	if len(requestedOpportunisticExclusions(advice)) == 0 {
		return nonBlockingRestartConverged(advice, pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_DESIRED_STATE_OBSERVED)
	}
	if !expired {
		return skippedAdviceResult(advice, AdviceSkipMissingSnapshotJob)
	}
	audit.RestartObservations = append(audit.RestartObservations, "constraints_skipped_successor_not_observable")
	return nonBlockingRestartConverged(advice, pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_RESTARTED_EXCLUSIONS_UNCONFIRMED)
}

// applyNonBlockingRestart reconciles the requeue and any later exclusion
// opportunity independently. Exclusions target the same job's current pending
// attempt after restart.
func (c *Controller) applyNonBlockingRestart(
	ctx context.Context, advice *pb.Advice, job cluster.JobExecutionRecord, mode cluster.JobMode,
	live, expired bool, observation *SyncObservation, audit *AdviceApplicationObservation,
) (AdviceSyncResult, error) {
	if priorNonBlockingRestartConfirmed(advice) && job.AttemptIndex <= advice.GetAttemptIndex() {
		return completeNonBlockingRestartWithoutSuccessor(advice, expired, audit)
	}
	if job.AttemptIndex < advice.GetAttemptIndex() {
		return skippedAdviceResult(advice, AdviceSkipFutureAttempt)
	}
	if !restartObserved(advice, job) {
		if job.State == cluster.JobStateUnspecified {
			return skippedAdviceResult(advice, AdviceSkipMissingFreshSchedulerState)
		}
		if reason := blockedRestartRetry(advice); reason != pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_UNSPECIFIED {
			return terminalAdviceResult(advice, AdviceSkipStaleAttempt,
				pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_ABANDONED, reason)
		}
		if job.Held {
			audit.RestartObservations = append(audit.RestartObservations, "waiting_for_unheld_source")
			return AdviceSyncResult{}, nil
		}
		return c.requeueWithoutHold(ctx, advice, job, mode, observation, audit)
	}

	audit.RestartObservations = append(audit.RestartObservations, "requeue_already_observed")
	exclusions := requestedOpportunisticExclusions(advice)
	if len(exclusions) == 0 {
		return nonBlockingRestartConverged(advice, pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_DESIRED_STATE_OBSERVED)
	}

	if job.AttemptIndex == advice.GetAttemptIndex() && !expired {
		// REQUEUED proves the restart, but scheduler constraints must come
		// from the successor's own record.
		return AdviceSyncResult{}, nil
	}
	if !live || job.AttemptIndex <= advice.GetAttemptIndex() || job.State == cluster.JobStateUnspecified {
		audit.RestartObservations = append(audit.RestartObservations, "constraints_skipped_successor_not_observable")
		return nonBlockingRestartConverged(advice,
			pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_RESTARTED_EXCLUSIONS_UNCONFIRMED)
	}

	if includesRequestedExclusions(job.NodeConstraints.Exclusions, exclusions) {
		audit.RestartObservations = append(audit.RestartObservations, "constraints_already_satisfied")
		return nonBlockingRestartConverged(advice, pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_DESIRED_STATE_OBSERVED)
	}

	switch {
	case expired:
		audit.RestartObservations = append(audit.RestartObservations, "constraints_skipped_opportunity_expired")
	case job.State != cluster.JobStatePending:
		audit.RestartObservations = append(audit.RestartObservations, "constraints_skipped_successor_started")
	case job.Held || job.Reason != "Resources":
		audit.RestartObservations = append(audit.RestartObservations, "waiting_for_resource_pending_successor")
		return AdviceSyncResult{}, nil
	case len(overlapStrings(job.NodeConstraints.Inclusions, exclusions)) > 0:
		audit.RestartObservations = append(audit.RestartObservations, "constraints_skipped_invalid")
	default:
		return c.updateOpportunisticExclusions(ctx, advice, job, mode, exclusions, observation, audit)
	}
	return nonBlockingRestartConverged(advice, pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_RESTARTED_WITHOUT_EXCLUSIONS)
}

func requestedOpportunisticExclusions(advice *pb.Advice) []string {
	recommendation := advice.GetAdvice()
	if !isNonBlockingRestart(advice) || (recommendation.Finalized != nil && !recommendation.GetFinalized()) {
		return nil
	}
	return sortedUniqueStrings(recommendation.GetNodeConstraints().GetExclusions())
}

func includesRequestedExclusions(observed, requested []string) bool {
	for _, node := range requested {
		if !slices.Contains(observed, node) {
			return false
		}
	}
	return true
}

func nonBlockingRestartConverged(advice *pb.Advice, reason pb.AdviceReconciliationReason) (AdviceSyncResult, error) {
	return terminalAdviceResult(advice, AdviceSkipAlreadySatisfied,
		pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_CONVERGED, reason)
}

func (c *Controller) requeueWithoutHold(
	ctx context.Context, advice *pb.Advice, job cluster.JobExecutionRecord, mode cluster.JobMode,
	observation *SyncObservation, audit *AdviceApplicationObservation,
) (AdviceSyncResult, error) {
	if mode != cluster.JobModeAct {
		observeAdviceAction(observation, ActionAdviceRequeue, mode, ObservationOutcomePlanned)
	}
	err := c.runAdviceSchedulerAction(ctx, audit, SchedulerActionRequeue, true, mode, func(ctx context.Context) error {
		return c.ActionExecutor.JobRequeue(ctx, job.JobID)
	})
	if err == nil {
		if mode == cluster.JobModeAct {
			observeAdviceAction(observation, ActionAdviceRequeue, mode, ObservationOutcomeSuccess)
		}
		return AdviceSyncResult{}, nil
	}
	observeAdviceAction(observation, ActionAdviceRequeue, mode, ObservationOutcomeError)
	if errors.Is(err, cluster.ErrJobRequeueIneligible) {
		return terminalAdviceResult(advice, AdviceSkipAdviceRejected,
			pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_ABANDONED,
			pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_ADVICE_REJECTED)
	}
	if errors.Is(err, cluster.ErrJobRequeuePermanent) {
		return terminalAdviceResult(advice, AdviceSkipUnsupportedRecommendation,
			pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_ABANDONED,
			pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_UNSUPPORTED_RECOMMENDATION)
	}
	return AdviceSyncResult{}, errors.Wrapf(err, "run advice action %s for job %s: requeue", advice.GetHeimdallJobId(), job.JobID)
}

func (c *Controller) updateOpportunisticExclusions(
	ctx context.Context, advice *pb.Advice, job cluster.JobExecutionRecord, mode cluster.JobMode, exclusions []string,
	observation *SyncObservation, audit *AdviceApplicationObservation,
) (AdviceSyncResult, error) {
	if mode != cluster.JobModeAct {
		observeAdviceAction(observation, ActionAdviceNodeUpdate, mode, ObservationOutcomePlanned)
	}
	err := c.runAdviceSchedulerAction(ctx, audit, SchedulerActionUpdateConstraints, false, mode, func(ctx context.Context) error {
		expectedAttempt := int64(advice.GetAttemptIndex()) + 1
		if c.Logger != nil && int64(job.AttemptIndex) != expectedAttempt {
			c.Logger.Warn("Applying late exclusions to a newer pending attempt",
				zap.String("job_id", job.JobID),
				zap.String("advice_id", advice.GetHeimdallJobId()),
				zap.Int64("generation", advice.GetGeneration()),
				zap.Int64("expected_attempt", expectedAttempt),
				zap.Int32("observed_attempt", job.AttemptIndex),
			)
		}
		// Slurm replaces ExcNodeList, so merge exclusions already observed on
		// the current attempt to preserve workload and operator constraints.
		merged := sortedUniqueStrings(append(slices.Clone(job.NodeConstraints.Exclusions), exclusions...))
		return c.ActionExecutor.JobUpdatePendingExclusions(ctx, job.JobID, merged)
	})
	if err == nil {
		if mode == cluster.JobModeAct {
			observeAdviceAction(observation, ActionAdviceNodeUpdate, mode, ObservationOutcomeSuccess)
			audit.RestartObservations = append(audit.RestartObservations, "waiting_for_constraints_confirmation")
		}
		return AdviceSyncResult{}, nil
	}
	observeAdviceAction(observation, ActionAdviceNodeUpdate, mode, ObservationOutcomeError)
	if errors.Is(err, cluster.ErrPendingConstraintUpdateRejected) {
		audit.RestartObservations = append(audit.RestartObservations, "constraints_skipped_scheduler_rejected")
		return nonBlockingRestartConverged(advice,
			pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_RESTARTED_WITHOUT_EXCLUSIONS)
	}
	return AdviceSyncResult{}, errors.Wrapf(err, "run advice action %s for job %s: opportunistic exclusion update",
		advice.GetHeimdallJobId(), job.JobID)
}
