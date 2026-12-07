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
)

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
