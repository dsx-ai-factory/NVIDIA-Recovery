// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Command kubernetes-enrollment serves Recovery admission for direct
// Kubernetes workloads and reports their enrollment outcome as Events.
package main

import (
	"context"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/cockroachdb/errors"
	"github.com/kelseyhightower/envconfig"
	"go.uber.org/zap"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
)

// config is decoded from the environment. Defaults live only in the tags.
type config struct {
	// Namespace is the single workload namespace this process enrolls and
	// reports Events for. config/webhooks.yaml must be rendered with the same
	// value.
	Namespace string `envconfig:"KUBERNETES_ENROLLMENT_NAMESPACE" required:"true"`
	// DefaultMaxRestarts resolves an omitted restart budget. It must match
	// the default of the component that acts on the budget, so it has no
	// default here. Zero is valid.
	DefaultMaxRestarts int32 `envconfig:"KUBERNETES_ENROLLMENT_DEFAULT_MAX_RESTARTS" required:"true"`
	// WebhookPort is the admission HTTPS port.
	WebhookPort int `envconfig:"KUBERNETES_ENROLLMENT_WEBHOOK_PORT" default:"9443"`
	// CertDir holds tls.crt and tls.key for the admission server.
	CertDir string `envconfig:"KUBERNETES_ENROLLMENT_CERT_DIR" default:"/tmp/k8s-webhook-server/serving-certs"`
	// ProbeAddress serves /readyz; "0" disables it.
	ProbeAddress string `envconfig:"KUBERNETES_ENROLLMENT_PROBE_ADDRESS" default:":8081"`
	// Kubeconfig selects a kubeconfig file instead of in-cluster credentials.
	Kubeconfig string `envconfig:"KUBECONFIG"`
}

func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		os.Exit(1)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.Error("enrollment stopped", zap.Error(err))
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *zap.Logger) error {
	var cfg config
	if err := envconfig.Process("", &cfg); err != nil {
		return errors.Wrap(err, "read enrollment configuration")
	}
	opts, err := cfg.options()
	if err != nil {
		return err
	}
	var kube *rest.Config
	if cfg.Kubeconfig == "" {
		kube, err = rest.InClusterConfig()
	} else {
		kube, err = clientcmd.BuildConfigFromFlags("", cfg.Kubeconfig)
	}
	if err != nil {
		return errors.Wrap(err, "load Kubernetes configuration")
	}
	mgr, err := newManager(kube, opts, logger)
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// options validates decoded settings and resolves manager options.
func (c config) options() (managerOptions, error) {
	if strings.TrimSpace(c.Namespace) == "" {
		return managerOptions{}, errors.New("KUBERNETES_ENROLLMENT_NAMESPACE must not be empty")
	}
	if c.DefaultMaxRestarts < 0 {
		return managerOptions{}, errors.New("KUBERNETES_ENROLLMENT_DEFAULT_MAX_RESTARTS must not be negative")
	}
	if c.WebhookPort <= 0 || c.WebhookPort > 65535 {
		return managerOptions{}, errors.New("KUBERNETES_ENROLLMENT_WEBHOOK_PORT must be a TCP port")
	}
	if strings.TrimSpace(c.CertDir) == "" {
		return managerOptions{}, errors.New("KUBERNETES_ENROLLMENT_CERT_DIR must not be empty")
	}
	return managerOptions{
		namespace:          c.Namespace,
		defaultMaxRestarts: c.DefaultMaxRestarts,
		webhook:            webhook.Options{Port: c.WebhookPort, CertDir: c.CertDir},
		probeAddress:       c.ProbeAddress,
	}, nil
}
