// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestGetJobsStreamingMatchesBuffered(t *testing.T) {
	tests := []struct {
		name     string
		stdout   string
		fixture  string
		exitCode int
		wantErr  bool
		wantText string
	}{
		{name: "realistic jobs", fixture: "testdata/redacted/squeue/realistic_jobs.json"},
		{name: "log paths", fixture: "testdata/redacted/squeue/slurm_25_05_log_paths.json"},
		{name: "no jobs", stdout: `{"jobs":[]}`},
		{name: "jobs before other keys", stdout: `{"jobs":[],"meta":{},"errors":[]}`},
		{name: "null jobs", stdout: `{"jobs":null}`},
		{name: "errors not a list", stdout: `{"errors":{"message":"failed"},"jobs":[]}`, wantErr: true},
		{name: "warnings not a list", stdout: `{"warnings":"slow","jobs":[]}`, wantErr: true},
		{name: "meta not an object", stdout: `{"meta":[],"jobs":[]}`, wantErr: true},
		{name: "repeated jobs key", stdout: `{"jobs":[],"jobs":[]}`},
		{name: "jobs key in another case", stdout: `{"jobs":[],"Jobs":null}`},
		{name: "unknown key", stdout: `{"extra":{"a":[1]},"jobs":[]}`},
		{name: "trailing data", stdout: `{"jobs":[]} garbage`, wantErr: true},
		{name: "second document", stdout: `{"jobs":[]}{"jobs":[]}`, wantErr: true},
		{name: "command failure keeps stdout", stdout: "squeue: invalid partition", exitCode: 1, wantErr: true, wantText: "invalid partition"},
		{name: "truncated", stdout: `{"jobs":[`, wantErr: true},
		{name: "not an object", stdout: `[]`, wantErr: true},
		{name: "not json", stdout: `squeue: error`, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stdout := []byte(tt.stdout)
			if tt.fixture != "" {
				var err error
				if stdout, err = os.ReadFile(tt.fixture); err != nil {
					t.Fatal(err)
				}
			}
			dir := t.TempDir()
			payload := filepath.Join(dir, "payload")
			if err := os.WriteFile(payload, stdout, 0o600); err != nil {
				t.Fatal(err)
			}
			script := fmt.Sprintf("#!/bin/sh\ncat %s\nexit %d\n", payload, tt.exitCode)
			if err := os.WriteFile(filepath.Join(dir, "squeue"), []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", dir+":"+os.Getenv("PATH"))

			buffered, bufferedErr := newSlurmCluster(Options{}).GetJobs(context.Background())
			streamed, streamedErr := newSlurmCluster(Options{StreamSqueueJSON: true}).GetJobs(context.Background())

			if tt.wantErr {
				if bufferedErr == nil || streamedErr == nil {
					t.Fatalf("errors = buffered %v, streamed %v, want both", bufferedErr, streamedErr)
				}
				if !strings.Contains(streamedErr.Error(), tt.wantText) {
					t.Fatalf("streamed error %q does not contain %q", streamedErr, tt.wantText)
				}
				return
			}
			if bufferedErr != nil || streamedErr != nil {
				t.Fatalf("errors = buffered %v, streamed %v, want none", bufferedErr, streamedErr)
			}
			for i := range buffered {
				buffered[i].LastUpdatedAt = streamed[i].LastUpdatedAt
			}
			if diff := cmp.Diff(buffered, streamed); diff != "" {
				t.Fatalf("streamed jobs differ from buffered (-buffered +streamed):\n%s", diff)
			}
		})
	}
}

func TestStreamSqueueJobsIgnoresRepeatedJobsKey(t *testing.T) {
	tests := []struct {
		name         string
		input        string
		wantJobs     []int
		wantWarnings int
	}{
		{name: "single key", input: `{"jobs":[{"job_id":1},{"job_id":2}]}`, wantJobs: []int{1, 2}},
		{name: "repeated key", input: `{"jobs":[{"job_id":1}],"jobs":[{"job_id":2}]}`, wantJobs: []int{1}, wantWarnings: 1},
		{name: "another case is another key", input: `{"jobs":[{"job_id":1}],"Jobs":[{"job_id":2}]}`, wantJobs: []int{1}},
		{name: "three keys", input: `{"jobs":[],"jobs":[{"job_id":2}],"jobs":[{"job_id":3}]}`, wantWarnings: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotJobs []int
			warnings := 0
			err := streamSqueueJobs(strings.NewReader(tt.input), func(job SlurmJob) error {
				gotJobs = append(gotJobs, job.JobID)
				return nil
			}, func() { warnings++ })

			if err != nil {
				t.Fatalf("streamSqueueJobs() failed: %v", err)
			}
			if diff := cmp.Diff(tt.wantJobs, gotJobs); diff != "" {
				t.Fatalf("jobs differ (-want +got):\n%s", diff)
			}
			if warnings != tt.wantWarnings {
				t.Fatalf("warnings = %d, want %d", warnings, tt.wantWarnings)
			}
		})
	}
}
