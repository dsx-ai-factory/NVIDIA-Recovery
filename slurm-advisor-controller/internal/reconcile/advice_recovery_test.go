// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package reconcile

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/dsx-ai-factory/nvidia-recovery/api-gateway/gen/go/heimdall/v1"
	"github.com/dsx-ai-factory/nvidia-recovery/slurm-advisor-controller/internal/cluster"
	"github.com/dsx-ai-factory/nvidia-recovery/slurm-advisor-controller/internal/state"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestNonBlockingRestartRequeuesBeforeAttributionAndUpdatesPendingSuccessor(t *testing.T) {
	mutator := newMockJobMutator(t)
	client := &fakeControllerClient{}
	controller := Controller{ActionExecutor: mutator, HeimdallClient: client}
	advice := nonBlockingAdviceFixture(t, false)
	source := cluster.JobExecutionRecord{JobID: "123", AttemptIndex: 2, State: cluster.JobStateRunning, Held: true}
	reconcile := func(job cluster.JobExecutionRecord, wantReason pb.AdviceReconciliationReason) {
		t.Helper()
		result, err := reconcileAdviceFixture(&controller, context.Background(), advice, job, cluster.JobModeAct, nil)
		if err != nil {
			t.Fatal(err)
		}
		if wantReason == pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_UNSPECIFIED {
			if len(result.TerminalOutcomes) != 0 {
				t.Fatalf("generation %d unexpectedly concluded: %v", advice.Generation, result)
			}
		} else if len(result.TerminalOutcomes) != 1 ||
			result.TerminalOutcomes[0].Disposition != pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_CONVERGED ||
			result.TerminalOutcomes[0].Reason != wantReason {
			t.Fatalf("generation %d outcome = %v, want CONVERGED with %s", advice.Generation, result, wantReason)
		}
	}
	pending := pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_UNSPECIFIED
	converged := pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_DESIRED_STATE_OBSERVED
	reconcile(source, pending) // Preserve an external source hold.
	source.Held = false
	mutator.EXPECT().JobRequeue(gomock.Any(), source.JobID).Return(nil)
	reconcile(source, pending) // A successful command is not scheduler-state evidence.
	successor := cluster.JobExecutionRecord{
		JobID: source.JobID, AttemptIndex: 3, State: cluster.JobStatePending, Reason: "Priority",
		NodeConstraints: cluster.NodeConstraints{Exclusions: []string{"outside-policy"}},
	}
	reconcile(successor, converged)
	finalized := true
	advice.Advice.Finalized = &finalized
	advice.Generation = 2
	advice.Advice.NodeConstraints = &pb.NodeConstraints{Exclusions: []string{"node-1"}}
	reconcile(successor, pending) // A priority wait is not a resource opportunity.
	successor.Reason = "Resources"
	successor.Held = true
	reconcile(successor, pending) // No update command or release for an external hold.
	successor.Held = false
	mutator.EXPECT().JobUpdatePendingExclusions(gomock.Any(), successor.JobID, []string{"node-1", "outside-policy"}).Return(nil)
	reconcile(successor, pending)
	successor.State = cluster.JobStateRunning
	successor.NodeConstraints.Exclusions = []string{"node-1", "outside-policy"}
	reconcile(successor, converged)
}

func TestNonBlockingExclusionsUpdateNewerPendingAttemptAndWarn(t *testing.T) {
	mutator := newMockJobMutator(t)
	core, logs := observer.New(zap.WarnLevel)
	controller := Controller{ActionExecutor: mutator, Logger: zap.New(core)}
	advice := nonBlockingAdviceFixture(t, true)
	job := cluster.JobExecutionRecord{
		JobID: "123", AttemptIndex: 4, State: cluster.JobStatePending, Reason: "Resources",
	}
	mutator.EXPECT().JobUpdatePendingExclusions(gomock.Any(), job.JobID, []string{"node-1"}).Return(nil)

	result, err := reconcileAdviceFixture(&controller, context.Background(), advice, job, cluster.JobModeAct, nil)
	if err != nil || len(result.TerminalOutcomes) != 0 {
		t.Fatalf("reconcile = (%v, %v), want a pending outcome until exclusions are observed", result, err)
	}
	entries := logs.All()
	if len(entries) != 1 {
		t.Fatalf("warnings = %v, want one warning with expected and observed attempts", entries)
	}
	fields := entries[0].ContextMap()
	if fields["expected_attempt"] != int64(3) || fields["observed_attempt"] != int32(4) {
		t.Fatalf("warning fields = %v, want expected attempt 3 and observed attempt 4", fields)
	}
}

func TestNonBlockingFinalizedRestartConvergesAfterExclusionOpportunityCloses(t *testing.T) {
	for _, tc := range []struct {
		name          string
		state         cluster.JobState
		attempt       int32
		commandError  error
		expired       bool
		wantReason    pb.AdviceReconciliationReason
		wantTransient bool
	}{
		{
			name: "successor scheduled before update", state: cluster.JobStateRunning, attempt: 3,
			wantReason: pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_RESTARTED_WITHOUT_EXCLUSIONS,
		},
		{
			name: "pending update rejected", state: cluster.JobStatePending, attempt: 3,
			commandError: cluster.ErrPendingConstraintUpdateRejected,
			wantReason:   pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_RESTARTED_WITHOUT_EXCLUSIONS,
		},
		{
			name: "timeout awaits another scheduler observation", state: cluster.JobStatePending, attempt: 3,
			commandError: context.DeadlineExceeded, wantTransient: true,
		},
		{
			name: "expired opportunity preserves successful restart", state: cluster.JobStatePending, attempt: 3,
			expired:    true,
			wantReason: pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_RESTARTED_WITHOUT_EXCLUSIONS,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutator := newMockJobMutator(t)
			controller := Controller{ActionExecutor: mutator}
			advice := nonBlockingAdviceFixture(t, true)
			if tc.expired {
				controller.Options.AdviceMaxAge = time.Minute
				advice.DesiredStateChangedAt = timestamppb.New(time.Now().Add(-time.Hour))
			}
			successor := cluster.JobExecutionRecord{
				JobID: "123", AttemptIndex: tc.attempt, State: tc.state, Reason: "Resources",
			}
			if tc.commandError != nil {
				mutator.EXPECT().JobUpdatePendingExclusions(gomock.Any(), successor.JobID, []string{"node-1"}).Return(tc.commandError)
			}
			result, err := reconcileAdviceFixture(&controller, context.Background(), advice, successor, cluster.JobModeAct, nil)
			if tc.wantTransient {
				if !errors.Is(err, tc.commandError) || len(result.TerminalOutcomes) != 0 {
					t.Fatalf("reconcile = (%v, %v), want a fresh observation before retry", result, err)
				}
				return
			}
			if err != nil || len(result.TerminalOutcomes) != 1 ||
				result.TerminalOutcomes[0].Disposition != pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_CONVERGED ||
				result.TerminalOutcomes[0].Reason != tc.wantReason {
				t.Fatalf("reconcile = (%v, %v), want CONVERGED with %s", result, err, tc.wantReason)
			}
		})
	}
}

func TestNonBlockingRestartUsesDurableRequeueEvidenceAfterPurge(t *testing.T) {
	controller := Controller{ActionExecutor: newMockJobMutator(t), HeimdallClient: &fakeControllerClient{}}
	controller.Options.AdviceMaxAge = time.Minute
	advice := nonBlockingAdviceFixture(t, true)
	advice.ReconciliationStatus = &pb.AdviceReconciliationStatus{
		ObservedGeneration: advice.GetGeneration(),
		Disposition:        pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_PENDING,
		Reason:             pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_DESIRED_STATE_OBSERVED,
	}
	snapshot := newControllerSnapshot(time.Now())
	result, err := controller.reconcileAdviceItem(context.Background(), snapshot, nil, advice, nil)
	if err != nil || len(result.TerminalOutcomes) != 0 {
		t.Fatalf("before expiry = (%v, %v), want to wait for successor", result, err)
	}
	advice.DesiredStateChangedAt = timestamppb.New(snapshot.ObservedAt.Add(-time.Hour))
	result, err = controller.reconcileAdviceItem(context.Background(), snapshot, nil, advice, nil)
	if err != nil || len(result.TerminalOutcomes) != 1 ||
		result.TerminalOutcomes[0].Disposition != pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_CONVERGED ||
		result.TerminalOutcomes[0].Reason != pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_RESTARTED_EXCLUSIONS_UNCONFIRMED {
		t.Fatalf("after expiry = (%v, %v), want confirmed restart and unknown exclusions", result, err)
	}
}

func nonBlockingAdviceFixture(t *testing.T, finalized bool) *pb.Advice {
	t.Helper()
	advice := newAdvice(t, adviceFixture{
		adviceID: "restart", jobID: "123", attemptIndex: 2,
		state:    adviceState(pb.AdviceState_ADVICE_STATE_RESTARTED),
		metadata: map[string]any{"scheduler": cluster.SchedulerSlurm},
	})
	mode := "non_blocking"
	advice.Advice.AttributionMode = &mode
	advice.Advice.Finalized = &finalized
	advice.Generation = 1
	if finalized {
		advice.Generation = 2
		advice.Advice.NodeConstraints = &pb.NodeConstraints{Exclusions: []string{"node-1"}}
	}
	advice.DesiredStateChangedAt = timestamppb.Now()
	return advice
}

func TestStagedRestartWaitsForFinalizedAdvice(t *testing.T) {
	ctx := context.Background()
	mutator := newMockJobMutator(t)
	client := &fakeControllerClient{}
	controller := Controller{ActionExecutor: mutator, HeimdallClient: client}
	advice := newAdvice(t, adviceFixture{
		adviceID: "restart", jobID: "123", attemptIndex: 2,
		state: adviceState(pb.AdviceState_ADVICE_STATE_RESTARTED),
	})
	finalized := false
	advice.Generation = 1
	advice.Advice.Finalized = &finalized
	source := cluster.JobExecutionRecord{JobID: "123", AttemptIndex: 2, State: cluster.JobStateRunning}
	successor := cluster.JobExecutionRecord{JobID: "123", AttemptIndex: 3, State: cluster.JobStatePending, Held: true}
	reconcile := func(job cluster.JobExecutionRecord, wantErr error) {
		t.Helper()
		if _, err := reconcileAdviceFixture(&controller, ctx, advice, job, cluster.JobModeAct, nil); !errors.Is(err, wantErr) {
			t.Fatalf("reconcile generation %d, attempt %d: %v, want %v", advice.Generation, job.AttemptIndex, err, wantErr)
		}
	}

	mutator.EXPECT().JobRequeueHold(gomock.Any(), source.JobID).Return(nil)
	reconcile(source, nil)
	reconcile(successor, nil)
	if len(client.statusUpdates) != 0 {
		t.Fatalf("provisional restart recorded terminal status: %v", client.statusUpdates)
	}

	finalized = true
	advice.Generation = 2
	advice.Advice.NodeConstraints = &pb.NodeConstraints{Exclusions: []string{"node-1"}}
	unavailable := errors.New("temporary scheduler failure")
	mutator.EXPECT().JobNodeUpdate(gomock.Any(), successor.JobID, []string{"node-1"}, nil, 0).Return(unavailable)
	reconcile(successor, unavailable)
	gomock.InOrder(
		mutator.EXPECT().JobNodeUpdate(gomock.Any(), successor.JobID, []string{"node-1"}, nil, 0).Return(nil),
		mutator.EXPECT().JobRelease(gomock.Any(), successor.JobID).Return(nil),
	)
	reconcile(successor, nil)
	if len(client.statusUpdates) != 0 {
		t.Fatalf("command success recorded as observed convergence: %v", client.statusUpdates)
	}

	successor.Held = false
	successor.State = cluster.JobStateRunning
	successor.NodeConstraints.Exclusions = []string{"node-1"}
	reconcile(successor, nil)
	if len(client.statusUpdates) != 1 {
		t.Fatalf("status updates = %v, want one", client.statusUpdates)
	}
	status := client.statusUpdates[0].Status
	if status.GetObservedGeneration() != 2 || status.GetDisposition() != pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_CONVERGED {
		t.Fatalf("status = %v, want generation 2 converged", status)
	}
}

func TestFinalizedRestartFirstObservation(t *testing.T) {
	for _, fenced := range []bool{false, true} {
		name := "permits requeue before successor"
		if fenced {
			name = "rejected provisional requeue cannot be revived"
		}
		t.Run(name, func(t *testing.T) {
			mutator := newMockJobMutator(t)
			controller := Controller{ActionExecutor: mutator}
			advice := newAdvice(t, adviceFixture{
				adviceID: "restart", jobID: "123", attemptIndex: 2,
				state: adviceState(pb.AdviceState_ADVICE_STATE_RESTARTED),
			})
			finalized := true
			advice.Generation = 2
			advice.Advice.Finalized = &finalized
			if fenced {
				advice.ReconciliationStatus = &pb.AdviceReconciliationStatus{
					ObservedGeneration: 2,
					Disposition:        pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_PENDING,
					Reason:             pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_ADVICE_REJECTED,
				}
			} else {
				mutator.EXPECT().JobRequeueHold(gomock.Any(), "123").Return(nil)
			}

			source := cluster.JobExecutionRecord{JobID: "123", AttemptIndex: 2, State: cluster.JobStateFailed}
			result, err := reconcileAdviceFixture(&controller, context.Background(), advice, source, cluster.JobModeAct, nil)
			if err != nil {
				t.Fatal(err)
			}
			if fenced {
				if len(result.TerminalOutcomes) != 1 ||
					result.TerminalOutcomes[0].Reason != pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_ADVICE_REJECTED {
					t.Fatalf("outcomes = %v, want abandonment with original reason", result.TerminalOutcomes)
				}
				return
			}
			if len(result.TerminalOutcomes) != 0 {
				t.Fatalf("outcomes = %v, want a wait for the exact successor", result.TerminalOutcomes)
			}

			successor := cluster.JobExecutionRecord{JobID: "123", AttemptIndex: 3, State: cluster.JobStatePending, Held: true}
			mutator.EXPECT().JobRelease(gomock.Any(), successor.JobID).Return(nil)
			if _, err := reconcileAdviceFixture(&controller, context.Background(), advice, successor, cluster.JobModeAct, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFinalizedRestartCanFinishObservedSuccessorAfterProvisionalExpiry(t *testing.T) {
	mutator := newMockJobMutator(t)
	controller := Controller{ActionExecutor: mutator}
	advice := newAdvice(t, adviceFixture{
		adviceID: "restart", jobID: "123", attemptIndex: 2,
		state: adviceState(pb.AdviceState_ADVICE_STATE_RESTARTED),
	})
	finalized := true
	advice.Generation = 2
	advice.Advice.Finalized = &finalized
	advice.ReconciliationStatus = &pb.AdviceReconciliationStatus{
		ObservedGeneration: 2,
		Disposition:        pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_PENDING,
		Reason:             pb.AdviceReconciliationReason_ADVICE_RECONCILIATION_REASON_ADVICE_EXPIRED,
	}
	successor := cluster.JobExecutionRecord{JobID: "123", AttemptIndex: 3, State: cluster.JobStatePending, Held: true}
	mutator.EXPECT().JobRelease(gomock.Any(), successor.JobID).Return(nil)
	result, err := reconcileAdviceFixture(&controller, context.Background(), advice, successor, cluster.JobModeAct, nil)
	if err != nil || len(result.TerminalOutcomes) != 0 {
		t.Fatalf("reconcile = (%v, %v), want release followed by scheduler observation", result.TerminalOutcomes, err)
	}
}

// A published failure must wait for policy-bearing Advice even after it leaves
// discovery. Restart Advice rediscovers it; termination leaves the failure final.
func TestControllerWaitsForDelayedRecoveryAdvice(t *testing.T) {
	for _, recommendation := range []pb.AdviceState{
		pb.AdviceState_ADVICE_STATE_RESTARTED,
		pb.AdviceState_ADVICE_STATE_TERMINATED,
	} {
		t.Run(recommendation.String(), func(t *testing.T) {
			ctx := context.Background()
			failed := managedJob(cluster.JobExecutionRecord{JobID: "job", AttemptIndex: 1, WorkflowID: "workflow", State: cluster.JobStateFailed})
			key := jobAttemptRef(failed)
			reader := newMockJobReader(t)
			mutator := newMockJobMutator(t)
			publicationErr := errors.New("publication unavailable")
			client := &fakeControllerClient{
				getJobsResponses: map[string]*pb.GetJobsResponse{"": {Jobs: []*pb.Job{{JobId: key.JobID, AttemptIndex: key.AttemptIndex}}}},
				upsertErrByJobID: map[string]error{key.JobID: publicationErr},
			}
			seen := state.NewMemorySeenJobStore()
			controller := Controller{JobReader: reader, HeimdallClient: client, SeenJobs: seen, ActionExecutor: mutator, ModePolicy: ModePolicy{DefaultMode: cluster.JobModeAct, AllowAct: true}}

			// A failed publication retains the attempt, without scheduler mutations.
			expectActiveJobs(reader, nil)
			expectFinalizedJobs(reader, []cluster.JobAttemptRef{key}, []cluster.JobExecutionRecord{failed})
			if _, err := controller.SyncOnce(ctx); !errors.Is(err, publicationErr) {
				t.Fatalf("first SyncOnce() = %v, want publication error", err)
			}
			assertSeenRecords(t, seen, []state.SeenJobRecord{key})
			delete(client.upsertErrByJobID, key.JobID)
			expectActiveJobs(reader, nil)
			expectFinalizedJobs(reader, []cluster.JobAttemptRef{key}, []cluster.JobExecutionRecord{failed})
			if _, err := controller.SyncOnce(ctx); err != nil {
				t.Fatal(err)
			}
			assertSeenRecords(t, seen, nil)
			if len(client.upsertRequests) != 2 || client.upsertRequests[1].GetState() != pb.JobStatus_JOB_STATUS_FAILED {
				t.Fatalf("upserts = %v, want retried final failure publication", client.upsertRequests)
			}

			// No repeated bootstrap or accounting is needed while waiting for Advice.
			expectActiveJobs(reader, nil)
			if _, err := controller.SyncOnce(ctx); err != nil {
				t.Fatal(err)
			}
			advice := newAdvice(t, adviceFixture{adviceID: "decision", jobID: key.JobID, attemptIndex: key.AttemptIndex, state: adviceState(recommendation), metadata: map[string]any{"scheduler": cluster.SchedulerSlurm}})
			client.listAdviceResponses = map[string]*pb.ListAdviceResponse{"": {Advice: []*pb.Advice{advice}}}
			expectActiveJobs(reader, nil)
			expectFinalizedJobs(reader, []cluster.JobAttemptRef{key}, []cluster.JobExecutionRecord{failed})
			if recommendation == pb.AdviceState_ADVICE_STATE_RESTARTED {
				gomock.InOrder(
					mutator.EXPECT().JobRequeueHold(gomock.Any(), key.JobID).Return(nil),
					mutator.EXPECT().JobRelease(gomock.Any(), key.JobID).Return(nil),
				)
			}
			if _, err := controller.SyncOnce(ctx); err != nil {
				t.Fatal(err)
			}
			if recommendation == pb.AdviceState_ADVICE_STATE_RESTARTED {
				if len(client.statusUpdates) != 0 {
					t.Fatal("command success was incorrectly reported as convergence")
				}
				successor := failed
				successor.AttemptIndex++
				successor.State = cluster.JobStateRunning
				expectActiveJobs(reader, []cluster.JobExecutionRecord{successor})
				expectFinalizedJobs(reader, []cluster.JobAttemptRef{key}, []cluster.JobExecutionRecord{failed})
				if _, err := controller.SyncOnce(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if len(client.statusUpdates) != 1 || client.statusUpdates[0].Status.GetDisposition() != pb.AdviceReconciliationDisposition_ADVICE_RECONCILIATION_DISPOSITION_CONVERGED {
				t.Fatalf("statuses = %v, want observed convergence", client.statusUpdates)
			}
			if len(client.getJobsCalls) != 1 {
				t.Fatalf("bootstrap reads = %d, want 1", len(client.getJobsCalls))
			}
		})
	}
}

func TestControllerPublishesCompletingFailureWithoutEagerRecovery(t *testing.T) {
	ctx := context.Background()
	job := managedJob(cluster.JobExecutionRecord{JobID: "job", WorkflowID: "workflow", State: cluster.JobStateRunning, RawState: "COMPLETING", Reason: "NonZeroExitCode", SchedulerMetadata: map[string]any{"slurm_reason": "NonZeroExitCode"}})
	key := jobAttemptRef(job)
	reader := newMockJobReader(t)
	client := &fakeControllerClient{}
	seen := state.NewMemorySeenJobStore()
	controller := Controller{JobReader: reader, HeimdallClient: client, SeenJobs: seen, ActionExecutor: newMockJobMutator(t), ModePolicy: ModePolicy{DefaultMode: cluster.JobModeAct, AllowAct: true}}
	expectActiveJobs(reader, []cluster.JobExecutionRecord{job})
	if _, err := controller.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	assertSeenRecords(t, seen, []state.SeenJobRecord{key})
	if len(client.upsertRequests) != 1 || client.upsertRequests[0].GetSchedulerMetadata().AsMap()["slurm_reason"] != "NonZeroExitCode" {
		t.Fatalf("upserts = %v, want early failure evidence", client.upsertRequests)
	}
	ended := time.Now()
	job.State, job.RawState, job.EndTime = cluster.JobStateFailed, "FAILED", &ended
	expectActiveJobs(reader, nil)
	expectFinalizedJobs(reader, []cluster.JobAttemptRef{key}, []cluster.JobExecutionRecord{job})
	if _, err := controller.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	assertSeenRecords(t, seen, nil)
	if len(client.upsertRequests) != 2 || client.upsertRequests[1].GetState() != pb.JobStatus_JOB_STATUS_FAILED {
		t.Fatalf("upserts = %v, want final accounting publication", client.upsertRequests)
	}
}
