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
	"github.com/dsx-ai-factory/nvidia-recovery/slurm-advisor-controller/internal/heimdall"
	"github.com/dsx-ai-factory/nvidia-recovery/slurm-advisor-controller/internal/state"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestControllerClosesPreviouslyAdmittedAttemptAfterCommentLoss(t *testing.T) {
	ctx := context.Background()
	key := cluster.JobAttemptRef{JobID: "12345"}
	active := managedJob(cluster.JobExecutionRecord{JobID: key.JobID, WorkflowID: "original", State: cluster.JobStateRunning})
	unenrolled := cluster.JobExecutionRecord{JobID: key.JobID, WorkflowID: "fallback", State: cluster.JobStateRunning}
	end := time.Date(2026, 1, 15, 10, 20, 30, 0, time.UTC)
	completed := unenrolled
	completed.State = cluster.JobStateCompleted
	completed.RawState = "COMPLETED"
	completed.EndTime = &end
	reader := newMockJobReader(t)
	gomock.InOrder(
		reader.EXPECT().ActiveJobs(gomock.Any()).Return([]cluster.JobExecutionRecord{active}, nil),
		reader.EXPECT().ActiveJobs(gomock.Any()).Return([]cluster.JobExecutionRecord{unenrolled}, nil),
		reader.EXPECT().ActiveJobs(gomock.Any()).Return(nil, nil),
		reader.EXPECT().FinalizedJobs(gomock.Any(), []cluster.JobAttemptRef{key}).Return([]cluster.JobExecutionRecord{
			{JobID: key.JobID, WorkflowID: "fallback", State: cluster.JobStatePending},
		}, nil),
		reader.EXPECT().ActiveJobs(gomock.Any()).Return(nil, nil),
		reader.EXPECT().FinalizedJobs(gomock.Any(), []cluster.JobAttemptRef{key}).Return([]cluster.JobExecutionRecord{completed}, nil),
		reader.EXPECT().ActiveJobs(gomock.Any()).Return(nil, nil),
		reader.EXPECT().FinalizedJobs(gomock.Any(), []cluster.JobAttemptRef{key}).Return([]cluster.JobExecutionRecord{completed}, nil),
	)
	seen := state.NewMemorySeenJobStore()
	client := &fakeControllerClient{}
	controller := Controller{
		JobReader: reader, SeenJobs: seen, HeimdallClient: client, Environment: "prod",
		ActionExecutor: newMockJobMutator(t), ModePolicy: ModePolicy{DefaultMode: cluster.JobModeAct, AllowAct: true},
	}
	for range 3 {
		if _, err := controller.SyncOnce(ctx); err != nil {
			t.Fatal(err)
		}
		assertSeenRecords(t, seen, []state.SeenJobRecord{key})
	}

	advice := newAdvice(t, adviceFixture{
		adviceID: "restart", jobID: key.JobID, state: adviceState(pb.AdviceState_ADVICE_STATE_RESTARTED),
		metadata: map[string]any{"scheduler": cluster.SchedulerSlurm, "environment": "prod"},
	})
	client.listAdviceResponses = map[string]*pb.ListAdviceResponse{"": {Advice: []*pb.Advice{advice}}}
	writeErr := errors.New("backend unavailable")
	client.upsertErrByJobID = map[string]error{key.JobID: writeErr}
	if _, err := controller.SyncOnce(ctx); !errors.Is(err, writeErr) {
		t.Fatalf("failed terminal publication returned %v", err)
	}
	assertSeenRecords(t, seen, []state.SeenJobRecord{key})
	client.upsertErrByJobID = nil

	if _, err := controller.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	assertSeenRecords(t, seen, nil)
	if len(client.statusUpdates) != 0 || len(client.upsertRequests) != 3 {
		t.Fatalf("Advice writes = %d, job writes = %d", len(client.statusUpdates), len(client.upsertRequests))
	}
	req := client.upsertRequests[2]
	fields := req.GetSchedulerMetadata().GetFields()
	if req.GetHeimdallJobId() != heimdall.GenerateHeimdallJobID(key.JobID, key.AttemptIndex) ||
		req.GetState() != pb.JobStatus_JOB_STATUS_COMPLETED || req.GetWorkflowId() != "" || req.GetRecoveryConfig() != nil ||
		!fields["slurm_terminal_observation_only"].GetBoolValue() || fields["slurm_end_time"].GetStringValue() != "2026-01-15T10:20:30Z" {
		t.Fatalf("terminal fallback request = %v", req)
	}
}

func TestControllerDoesNotUseAdviceAsPriorAdmission(t *testing.T) {
	key := cluster.JobAttemptRef{JobID: "12345"}
	reader := newMockJobReader(t)
	expectActiveJobs(reader, nil)
	expectFinalizedJobs(reader, []cluster.JobAttemptRef{key}, []cluster.JobExecutionRecord{
		{JobID: key.JobID, WorkflowID: "fallback", State: cluster.JobStateCompleted},
	})
	advice := newAdvice(t, adviceFixture{
		adviceID: "restart", jobID: key.JobID, state: adviceState(pb.AdviceState_ADVICE_STATE_RESTARTED),
		metadata: map[string]any{"scheduler": cluster.SchedulerSlurm},
	})
	client := &fakeControllerClient{listAdviceResponses: map[string]*pb.ListAdviceResponse{"": {Advice: []*pb.Advice{advice}}}}
	controller := Controller{JobReader: reader, SeenJobs: state.NewMemorySeenJobStore(), HeimdallClient: client}
	if _, err := controller.SyncOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertRequestsEqual(t, client.upsertRequests, nil)
}

func TestControllerBoundsUnresolvedAccountingPerAttempt(t *testing.T) {
	ctx := context.Background()
	key := cluster.JobAttemptRef{JobID: "12345", AttemptIndex: 1}
	other := cluster.JobAttemptRef{JobID: "12345", AttemptIndex: 2}
	pending := managedJob(cluster.JobExecutionRecord{JobID: key.JobID, AttemptIndex: key.AttemptIndex, WorkflowID: "workflow", State: cluster.JobStatePending})
	reader := newMockJobReader(t)
	reader.EXPECT().ActiveJobs(gomock.Any()).Return(nil, nil).Times(maxConsecutiveAccountingMisses + 1)
	first := reader.EXPECT().FinalizedJobs(gomock.Any(), []cluster.JobAttemptRef{key, other}).Return([]cluster.JobExecutionRecord{
		pending, managedJob(cluster.JobExecutionRecord{
			JobID: other.JobID, AttemptIndex: other.AttemptIndex, WorkflowID: "workflow", State: cluster.JobStateCompleted,
		}),
	}, nil)
	reader.EXPECT().FinalizedJobs(gomock.Any(), []cluster.JobAttemptRef{key}).Return([]cluster.JobExecutionRecord{pending}, nil).
		After(first).Times(maxConsecutiveAccountingMisses - 1)
	client := &fakeControllerClient{}
	seen := state.NewMemorySeenJobStore(key, other)
	controller := Controller{JobReader: reader, SeenJobs: seen, HeimdallClient: client}

	for poll := 1; poll <= maxConsecutiveAccountingMisses; poll++ {
		if _, err := controller.SyncOnce(ctx); err != nil {
			t.Fatal(err)
		}
		if poll < maxConsecutiveAccountingMisses {
			assertSeenRecords(t, seen, []state.SeenJobRecord{key})
		}
	}
	assertSeenRecords(t, seen, nil)
	if _, err := controller.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(client.upsertRequests) != maxConsecutiveAccountingMisses+1 {
		t.Fatalf("unexpected number of writes: %d", len(client.upsertRequests))
	}
}

func TestControllerKeepsExhaustedSuccessorAsFenceForOlderAdvice(t *testing.T) {
	ctx := context.Background()
	old := cluster.JobAttemptRef{JobID: "12345"}
	newer := cluster.JobAttemptRef{JobID: old.JobID, AttemptIndex: 1}
	now := time.Date(2026, 1, 15, 10, 20, 30, 0, time.UTC)
	failed := managedJob(cluster.JobExecutionRecord{JobID: old.JobID, WorkflowID: "workflow", State: cluster.JobStateFailed})
	pending := managedJob(cluster.JobExecutionRecord{
		JobID: newer.JobID, AttemptIndex: newer.AttemptIndex, WorkflowID: "workflow", State: cluster.JobStatePending,
	})
	advice := newAdvice(t, adviceFixture{
		adviceID: "restart", jobID: old.JobID, state: adviceState(pb.AdviceState_ADVICE_STATE_RESTARTED),
		metadata: map[string]any{"scheduler": cluster.SchedulerSlurm}, createdAt: &now,
	})
	reader := newMockJobReader(t)
	reader.EXPECT().ActiveJobs(gomock.Any()).Return(nil, nil).Times(maxConsecutiveAccountingMisses + 3)
	beforeExhaustion := reader.EXPECT().FinalizedJobs(gomock.Any(), []cluster.JobAttemptRef{old, newer}).
		Return([]cluster.JobExecutionRecord{failed, pending}, nil).Times(maxConsecutiveAccountingMisses)
	reader.EXPECT().FinalizedJobs(gomock.Any(), []cluster.JobAttemptRef{old}).
		Return([]cluster.JobExecutionRecord{failed}, nil).After(beforeExhaustion).Times(2)
	client := &fakeControllerClient{listAdviceResponses: map[string]*pb.ListAdviceResponse{"": {Advice: []*pb.Advice{advice}}}}
	controller := Controller{
		JobReader: reader, SeenJobs: state.NewMemorySeenJobStore(newer), HeimdallClient: client,
		ActionExecutor: newMockJobMutator(t), ModePolicy: ModePolicy{DefaultMode: cluster.JobModeAct, AllowAct: true},
		Now: func() time.Time { return now },
	}
	for poll := range maxConsecutiveAccountingMisses + 1 {
		if _, err := controller.SyncOnce(ctx); err != nil {
			t.Fatalf("poll %d: %v", poll+1, err)
		}
	}
	// Advice can go away for one or more polls, then return for the older attempt.
	adviceResponses := client.listAdviceResponses
	client.listAdviceResponses = nil
	if _, err := controller.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	client.listAdviceResponses = adviceResponses
	if _, err := controller.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestControllerPublishesEachOwnedTerminalAttemptWithMissingEnrollment(t *testing.T) {
	old := cluster.JobAttemptRef{JobID: "12345"}
	newer := cluster.JobAttemptRef{JobID: old.JobID, AttemptIndex: 1}
	reader := newMockJobReader(t)
	expectActiveJobs(reader, nil)
	expectFinalizedJobs(reader, []cluster.JobAttemptRef{old, newer}, []cluster.JobExecutionRecord{
		{JobID: old.JobID, State: cluster.JobStateFailed},
		{JobID: newer.JobID, AttemptIndex: newer.AttemptIndex, State: cluster.JobStateCompleted},
	})
	seen := state.NewMemorySeenJobStore()
	client := &fakeControllerClient{getJobsResponses: map[string]*pb.GetJobsResponse{
		"": {Jobs: []*pb.Job{
			{JobId: old.JobID, AttemptIndex: old.AttemptIndex, RecoveryConfig: &pb.JobRecoveryConfig{}},
			{JobId: newer.JobID, AttemptIndex: newer.AttemptIndex, RecoveryConfig: &pb.JobRecoveryConfig{}},
		}},
	}}
	controller := Controller{JobReader: reader, SeenJobs: seen, HeimdallClient: client, Environment: "prod"}
	if _, err := controller.SyncOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(client.upsertRequests) != 2 || client.upsertRequests[0].GetState() != pb.JobStatus_JOB_STATUS_FAILED ||
		client.upsertRequests[1].GetState() != pb.JobStatus_JOB_STATUS_COMPLETED {
		t.Fatalf("terminal publications = %v", client.upsertRequests)
	}
	assertSeenRecords(t, seen, nil)
}

func TestControllerHonorsDefinitiveBackendOwnershipRejection(t *testing.T) {
	key := cluster.JobAttemptRef{JobID: "12345"}
	reader := newMockJobReader(t)
	reader.EXPECT().ActiveJobs(gomock.Any()).Return(nil, nil).Times(2)
	expectFinalizedJobs(reader, []cluster.JobAttemptRef{key}, []cluster.JobExecutionRecord{
		{JobID: key.JobID, State: cluster.JobStateCompleted},
	})
	client := &fakeControllerClient{
		upsertErrByJobID: map[string]error{key.JobID: status.Error(codes.FailedPrecondition, "attempt ownership changed")},
	}
	seen := state.NewMemorySeenJobStore(key)
	controller := Controller{JobReader: reader, SeenJobs: seen, HeimdallClient: client}
	for range 2 {
		if _, err := controller.SyncOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	assertSeenRecords(t, seen, nil)
}
