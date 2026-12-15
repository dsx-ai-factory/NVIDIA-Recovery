// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	pb "github.com/dsx-ai-factory/nvidia-recovery/api-gateway/gen/go/heimdall/v1"
	"github.com/dsx-ai-factory/nvidia-recovery/api-gateway/internal/server/job"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc/codes"
)

func TestSlurmTerminalObservationUsesDedicatedJobManagerRoute(t *testing.T) {
	const heimdallID = "efe62b7e-ee8b-58d5-85eb-e3ae5c48b430"
	const requestBody = `{
		"heimdallJobId":"efe62b7e-ee8b-58d5-85eb-e3ae5c48b430",
		"jobId":"42", "attemptIndex":2, "state":"JOB_STATUS_COMPLETED",
		"schedulerMetadata":{
			"slurm_terminal_observation_only":true, "scheduler":"slurm", "managed_by":"slurm-advisor-controller",
			"environment":"prod", "slurm_state":"COMPLETED", "slurm_end_time":"2026-01-15T10:20:30Z"
		}
	}`
	for _, tc := range []struct {
		name     string
		request  string
		backend  int
		wantCode codes.Code
	}{
		{name: "existing attempt", request: requestBody, backend: http.StatusOK, wantCode: codes.OK},
		{name: "older backend", request: requestBody, backend: http.StatusNotFound, wantCode: codes.NotFound},
		{name: "unowned attempt", request: requestBody, backend: http.StatusConflict, wantCode: codes.FailedPrecondition},
		{name: "redirect to ordinary upsert", request: requestBody, backend: http.StatusTemporaryRedirect, wantCode: codes.Unavailable},
		{name: "nonterminal", request: strings.Replace(requestBody, "JOB_STATUS_COMPLETED", "JOB_STATUS_PENDING", 1), wantCode: codes.InvalidArgument},
		{name: "ordinary workflow", request: strings.Replace(requestBody, `"jobId":"42"`, `"jobId":"42","workflowId":"train"`, 1), wantCode: codes.InvalidArgument},
		{name: "malformed marker", request: strings.Replace(requestBody, `"slurm_terminal_observation_only":true`, `"slurm_terminal_observation_only":"true"`, 1), wantCode: codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.backend == 0 || r.Method != http.MethodPost || r.URL.Path != "/jobs/slurm-terminal-observation" {
					t.Errorf("unexpected Job Manager request %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				var input struct {
					HeimdallID   string         `json:"heimdall_job_id"`
					JobID        string         `json:"job_id"`
					AttemptIndex int            `json:"job_attempt_index"`
					State        string         `json:"state"`
					Metadata     map[string]any `json:"scheduler_metadata"`
				}
				if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
					t.Errorf("decode Job Manager input: %v", err)
				}
				if input.HeimdallID != heimdallID || input.JobID != "42" || input.AttemptIndex != 2 || input.State != "COMPLETED" ||
					input.Metadata["slurm_state"] != "COMPLETED" || input.Metadata["slurm_end_time"] != "2026-01-15T10:20:30Z" ||
					input.Metadata["scheduler"] != "slurm" || input.Metadata["managed_by"] != "slurm-advisor-controller" || input.Metadata["environment"] != "prod" {
					t.Errorf("unexpected Job Manager input %+v", input)
				}
				if _, exists := input.Metadata["slurm_terminal_observation_only"]; exists {
					t.Error("routing marker reached Job Manager")
				}
				w.Header().Set("Location", "/jobs")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.backend)
				if tc.backend == http.StatusOK {
					_, _ = w.Write([]byte(`{"job_id":"42","job_attempt_index":2,"workflow_id":"train","state":"COMPLETED"}`))
				}
			}))
			defer backend.Close()
			mux := runtime.NewServeMux()
			if err := pb.RegisterHeimdallServiceHandlerServer(context.Background(), mux, NewHeimdallServer(job.NewJobClientSource(backend.URL))); err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(tc.request))
			request.Header.Set("Content-Type", "application/json")
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, request)
			if wantStatus := runtime.HTTPStatusFromCode(tc.wantCode); response.Code != wantStatus {
				t.Fatalf("HTTP %d, want %d: %s", response.Code, wantStatus, response.Body.String())
			}
			if tc.wantCode == codes.OK {
				if !strings.Contains(response.Body.String(), `"workflowId":"train"`) {
					t.Errorf("response did not preserve the stored workflow: %s", response.Body.String())
				}
				return
			}
			var problem struct {
				Code codes.Code `json:"code"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &problem); err != nil || problem.Code != tc.wantCode {
				t.Errorf("gRPC code %s, want %s: %s", problem.Code, tc.wantCode, response.Body.String())
			}
		})
	}
}
