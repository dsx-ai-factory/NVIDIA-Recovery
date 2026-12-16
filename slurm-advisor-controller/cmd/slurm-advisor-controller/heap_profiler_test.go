// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"compress/gzip"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.uber.org/zap"
)

func TestProfilerTogglesWithoutRestart(t *testing.T) {
	enabledFile := filepath.Join(t.TempDir(), "enabled")
	server, err := startHeapProfiler(0, enabledFile, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })

	client := &http.Client{Timeout: 5 * time.Second}
	checkProfile := func(t *testing.T, name string, wantStatus int) {
		t.Helper()
		resp, err := client.Get("http://" + server.Addr + "/debug/pprof/" + name)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != wantStatus {
			t.Fatalf("%s status = %s, want %d", name, resp.Status, wantStatus)
		}
		if wantStatus != http.StatusOK {
			return
		}
		profile, err := gzip.NewReader(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = profile.Close() }()
		if n, err := io.Copy(io.Discard, profile); err != nil || n == 0 {
			t.Fatalf("%s profile decompressed to %d bytes, error = %v", name, n, err)
		}
	}
	setEnabled := func(t *testing.T, value string) {
		t.Helper()
		// Replace the file so a handler that held it open would see stale data.
		replacement := enabledFile + ".next"
		if err := os.WriteFile(replacement, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(replacement, enabledFile); err != nil {
			t.Fatal(err)
		}
	}

	checkProfile(t, "heap", http.StatusForbidden)
	checkProfile(t, "goroutine", http.StatusForbidden)

	setEnabled(t, "true\n")
	checkProfile(t, "heap", http.StatusOK)
	checkProfile(t, "goroutine", http.StatusOK)
	checkProfile(t, "profile", http.StatusNotFound)

	setEnabled(t, "false\n")
	checkProfile(t, "heap", http.StatusForbidden)
	checkProfile(t, "goroutine", http.StatusForbidden)
}
