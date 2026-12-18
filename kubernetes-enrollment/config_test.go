// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"testing"

	"github.com/kelseyhightower/envconfig"
)

func TestConfigRequiresAnExplicitRestartBudgetDefaultAndAcceptsZero(t *testing.T) {
	t.Setenv("KUBERNETES_ENROLLMENT_NAMESPACE", "team")
	for _, name := range []string{
		"KUBERNETES_ENROLLMENT_DEFAULT_MAX_RESTARTS",
		"KUBERNETES_ENROLLMENT_WEBHOOK_PORT",
		"KUBERNETES_ENROLLMENT_CERT_DIR",
	} {
		// Register restoration with the test before removing the variable.
		t.Setenv(name, "")
		if err := os.Unsetenv(name); err != nil {
			t.Fatal(err)
		}
	}
	var missing config
	if err := envconfig.Process("", &missing); err == nil {
		t.Error("accepted configuration without KUBERNETES_ENROLLMENT_DEFAULT_MAX_RESTARTS")
	}

	t.Setenv("KUBERNETES_ENROLLMENT_DEFAULT_MAX_RESTARTS", "0")
	var cfg config
	if err := envconfig.Process("", &cfg); err != nil {
		t.Fatal(err)
	}
	opts, err := cfg.options()
	if err != nil {
		t.Fatalf("options: %v", err)
	}
	if opts.defaultMaxRestarts != 0 || opts.namespace != "team" || opts.webhook.Port != 9443 {
		t.Errorf("options = %+v", opts)
	}
}

func TestConfigRejectsInvalidValues(t *testing.T) {
	valid := config{Namespace: "team", DefaultMaxRestarts: 1, WebhookPort: 9443, CertDir: "/certs"}
	tests := map[string]func(*config){
		"blank namespace":          func(c *config) { c.Namespace = " " },
		"negative restart default": func(c *config) { c.DefaultMaxRestarts = -1 },
		"port out of range":        func(c *config) { c.WebhookPort = 70000 },
		"blank certificate dir":    func(c *config) { c.CertDir = "" },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			c := valid
			change(&c)
			if _, err := c.options(); err == nil {
				t.Errorf("options accepted %+v", c)
			}
		})
	}
}
