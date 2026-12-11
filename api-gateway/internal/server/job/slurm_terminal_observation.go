// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package job

import (
	"context"

	pb "github.com/dsx-ai-factory/nvidia-recovery/api-gateway/gen/go/heimdall/v1"
	jobmanagerBindings "github.com/dsx-ai-factory/nvidia-recovery/api-gateway/gen/jobmanager"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SlurmTerminalObservationMarker selects the existing-attempt lifecycle update.
// Its request has no workflow ID so older gateways reject it before any upsert.
const SlurmTerminalObservationMarker = "slurm_terminal_observation_only"

// SlurmTerminalObservationSource publishes final state for an existing attempt.
type SlurmTerminalObservationSource interface {
	PublishSlurmTerminalObservation(context.Context, *pb.CreateOrUpdateJobRequest) (*pb.CreateOrUpdateJobResponse, error)
}

var _ SlurmTerminalObservationSource = (*JobClientSource)(nil)

// PublishSlurmTerminalObservation forwards a status-only update to Job Manager.
// Job Manager checks stored ownership and attempt identity under the write lock.
func (j *JobClientSource) PublishSlurmTerminalObservation(ctx context.Context, req *pb.CreateOrUpdateJobRequest) (*pb.CreateOrUpdateJobResponse, error) {
	switch req.GetState() {
	case pb.JobStatus_JOB_STATUS_STOPPED, pb.JobStatus_JOB_STATUS_COMPLETED, pb.JobStatus_JOB_STATUS_FAILED,
		pb.JobStatus_JOB_STATUS_CANCELLED:
	default:
		return nil, status.Error(codes.InvalidArgument, "terminal observation requires a terminal job state")
	}
	if req.GetHeimdallJobId() == "" || req.GetAttemptIndex() < 0 {
		return nil, status.Error(codes.InvalidArgument, "terminal observation requires a job attempt identity")
	}
	if req.JobName != nil || len(req.GetAllocatedNodes()) != 0 || req.GetGpuCountPerNode() != 0 ||
		req.GetNodeConstraints() != nil || req.GetRecoveryConfig() != nil {
		return nil, status.Error(codes.InvalidArgument, "terminal observation cannot update job configuration")
	}

	// The dedicated endpoint still uses the Job Manager job-status model,
	// which requires a workflow field. Storage ignores this placeholder.
	input := jobmanagerBindings.NewSlurmJobExecutionStatusInput(req.GetJobId(), req.GetAttemptIndex(), "terminal-observation")
	input.SetHeimdallJobId(req.GetHeimdallJobId())
	input.SetState(convertJobStatusToString(req.GetState()))
	input.SchedulerMetadata = req.GetSchedulerMetadata().AsMap()
	delete(input.SchedulerMetadata, SlurmTerminalObservationMarker)

	stored, err := j.jobManager.PublishSlurmTerminalObservation(ctx, input)
	if err != nil {
		return nil, err
	}
	job := convertJobManagerOutputToJob(stored, req.GetHeimdallJobId())
	return &pb.CreateOrUpdateJobResponse{Job: job}, nil
}
