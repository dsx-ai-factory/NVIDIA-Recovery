// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"slices"
	"strconv"
	"time"

	"github.com/cockroachdb/errors"
	pb "github.com/dsx-ai-factory/nvidia-recovery/api-gateway/gen/go/heimdall/v1"
	"github.com/dsx-ai-factory/workload-map/karta/sdk/pkg/api/runai/v1alpha1"
	"github.com/dsx-ai-factory/workload-map/karta/sdk/pkg/catalog"
	"github.com/dsx-ai-factory/workload-map/karta/sdk/pkg/resource"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/structpb"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// observation describes the workload's current attempt. It also returns the
// Pod placement snapshot whose nodes it reports.
func observation(ctx context.Context, w *unstructured.Unstructured, podPlacement *podPlacementIndex) (*pb.CreateOrUpdateJobRequest, executionPlacement, error) {
	id := w.GetLabels()[jobIDLabel]
	parsed, err := uuid.Parse(id)
	if err != nil || parsed == uuid.Nil || parsed.String() != id || w.GetUID() == "" {
		return nil, executionPlacement{}, errors.New("workload requires a stamped canonical job UUID and an object UID")
	}
	attempt, err := workloadAttempt(w)
	if err != nil {
		return nil, executionPlacement{}, err
	}
	placed := podPlacement.execution(w, id, attempt)

	definition, err := catalog.Get(w.GroupVersionKind())
	if err != nil {
		return nil, executionPlacement{}, errors.Wrap(err, "resolve Workload-Map definition")
	}
	root, err := resource.NewComponentFactoryFromObject(definition, w.DeepCopy()).GetRootComponent()
	if err != nil {
		return nil, executionPlacement{}, errors.Wrap(err, "resolve Workload-Map root")
	}
	status, err := root.GetStatus(ctx)
	if err != nil {
		return nil, executionPlacement{}, errors.Wrap(err, "read workload status")
	}
	var matches []v1alpha1.ResourceStatus
	if status != nil {
		matches = status.MatchedStatuses
	}
	state, reason, end, err := classifyState(w, matches)
	if err != nil {
		return nil, executionPlacement{}, err
	}

	// During a global restart the normalized Running status can still
	// describe the previous generation. Require current-generation evidence.
	if attempt > 0 && state == pb.JobStatus_JOB_STATUS_RUNNING && !placed.running {
		state = pb.JobStatus_JOB_STATUS_PENDING
	}

	fields := map[string]any{
		"scheduler": "kubernetes", "namespace": w.GetNamespace(), "job_name": w.GetName(),
		"job_api_version": w.GetAPIVersion(), "job_kind": w.GetKind(), "workload_uid": string(w.GetUID()),
	}
	if reason != "" {
		fields["termination_reason"] = reason
	}
	if created := w.GetCreationTimestamp(); !created.IsZero() {
		fields["kubernetes_submit_time"] = created.UTC().Format(time.RFC3339Nano)
	}
	if !placed.start.IsZero() && (end.IsZero() || !placed.start.After(end)) {
		fields[kubernetesStartTime] = placed.start.Format(time.RFC3339Nano)
	}
	if !end.IsZero() {
		fields[kubernetesEndTime] = end.Format(time.RFC3339Nano)
	}
	metadata, err := structpb.NewStruct(fields)
	if err != nil {
		return nil, executionPlacement{}, errors.Wrap(err, "encode scheduler metadata")
	}
	heimdallID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(id+"-"+strconv.FormatInt(int64(attempt), 10))).String()
	return &pb.CreateOrUpdateJobRequest{
		JobId: id, HeimdallJobId: &heimdallID, WorkflowId: id, AttemptIndex: attempt,
		JobName: new(w.GetName()), State: state, AllocatedNodes: placed.nodes, SchedulerMetadata: metadata,
	}, placed, nil
}

// Native terminal conditions take precedence over overlapping normalized
// statuses. A suspended workload is pending publication of its next execution.
// A JobSet's spec.suspend takes effect before its status reports suspension,
// and its workers are removed in that window. Publishing it as pending rather
// than running keeps the attempt's nodes through that teardown.
func classifyState(w *unstructured.Unstructured, matches []v1alpha1.ResourceStatus) (pb.JobStatus, string, time.Time, error) {
	conditions, _, err := unstructured.NestedSlice(w.Object, "status", "conditions")
	if err != nil {
		return pb.JobStatus_JOB_STATUS_UNSPECIFIED, "", time.Time{}, errors.Wrap(err, "read native conditions")
	}
	var completed bool
	var end time.Time
	var reason string
	for _, item := range conditions {
		condition, ok := item.(map[string]any)
		if !ok || condition["status"] != "True" {
			continue
		}
		transition := parseExecutionTime(condition["lastTransitionTime"])
		switch condition["type"] {
		case "Failed":
			failure, _ := condition["reason"].(string)
			return pb.JobStatus_JOB_STATUS_FAILED, failure, terminalTime(w, transition), nil
		case "Completed", "Succeeded":
			completed = true
			end = transition
			reason, _ = condition["reason"].(string)
		}
	}
	if completed {
		return pb.JobStatus_JOB_STATUS_COMPLETED, reason, terminalTime(w, end), nil
	}
	var suspended bool
	if w.GroupVersionKind() == jobSetKind {
		if suspended, _, err = unstructured.NestedBool(w.Object, "spec", "suspend"); err != nil {
			return pb.JobStatus_JOB_STATUS_UNSPECIFIED, "", time.Time{}, errors.Wrap(err, "read JobSet suspension")
		}
	}
	switch {
	case suspended,
		slices.Contains(matches, v1alpha1.SuspendedStatus),
		slices.Contains(matches, v1alpha1.SuspendingStatus),
		slices.Contains(matches, v1alpha1.ResumingStatus):
		return pb.JobStatus_JOB_STATUS_PENDING, "", time.Time{}, nil
	case slices.Contains(matches, v1alpha1.RunningStatus):
		return pb.JobStatus_JOB_STATUS_RUNNING, "", time.Time{}, nil
	default:
		return pb.JobStatus_JOB_STATUS_PENDING, "", time.Time{}, nil
	}
}

// PyTorchJob records a workload completion time. JobSet reports the terminal
// transition in its conditions. Pending workloads have neither boundary.
func terminalTime(w *unstructured.Unstructured, transition time.Time) time.Time {
	if w.GroupVersionKind() == pyTorchJobKind {
		value, _, _ := unstructured.NestedString(w.Object, "status", "completionTime")
		if completion := parseExecutionTime(value); !completion.IsZero() {
			return completion
		}
	}
	return transition
}
