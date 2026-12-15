// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jobmanager

import (
	"context"
	"net/http"

	"github.com/cockroachdb/errors"
	jobmanagerBindings "github.com/dsx-ai-factory/nvidia-recovery/api-gateway/gen/jobmanager"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PublishSlurmTerminalObservation updates the final state of an existing
// Slurm attempt using the dedicated Job Manager endpoint.
func (c *JobManagerClient) PublishSlurmTerminalObservation(ctx context.Context, input *jobmanagerBindings.SlurmJobExecutionStatusInput) (*SlurmJobExecutionStatus, error) {
	ctx, span := tracer.Start(ctx, "jobmanager.PublishSlurmTerminalObservation")
	defer span.End()

	stored, resp, err := c.terminalObservation.DefaultAPI.ObserveSlurmTerminalJob(ctx).
		SlurmJobExecutionStatusInput(*input).
		Execute()
	if err == nil && resp.StatusCode == http.StatusOK {
		return stored, nil
	}
	if resp == nil || resp.StatusCode == http.StatusOK {
		return nil, errors.Wrap(err, "publish terminal job observation")
	}

	switch resp.StatusCode {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return nil, status.Error(codes.InvalidArgument, "Job Manager rejected terminal job observation")
	case http.StatusConflict:
		return nil, status.Error(codes.FailedPrecondition, "owned Slurm attempt not found")
	case http.StatusNotFound:
		return nil, status.Error(codes.NotFound, "Job Manager terminal observation endpoint not found")
	default:
		return nil, status.Errorf(codes.Unavailable, "Job Manager terminal observation returned HTTP %d", resp.StatusCode)
	}
}
