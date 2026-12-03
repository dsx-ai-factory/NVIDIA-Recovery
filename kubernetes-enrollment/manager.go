// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/dsx-ai-factory/nvidia-recovery/kubernetes-enrollment/enrollment"
	"github.com/go-logr/zapr"
	"go.uber.org/zap"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
)

// managerOptions are the resolved settings for one enrollment process.
type managerOptions struct {
	// namespace is the single workload namespace this process enrolls. The
	// webhook registrations select it by name, the handlers ignore requests
	// from any other namespace, and the cache that drives Events watches only
	// it, so instrumentation and Events share one scope and one set of
	// namespaced permissions.
	namespace string
	// defaultMaxRestarts resolves omitted restart budgets for Events.
	defaultMaxRestarts int32
	// webhook configures the admission HTTPS server.
	webhook webhook.Options
	// probeAddress serves readiness once the webhook server is listening.
	// "0" disables it.
	probeAddress string
	// skipControllerNameValidation permits more than one manager per process,
	// as the envtest suite needs; a deployed process builds one.
	skipControllerNameValidation bool
}

// workloadKinds are the supported workload kinds served when the process
// starts. Admission and the enrollment reconcilers share one set.
type workloadKinds []schema.GroupVersionKind

func (k workloadKinds) has(kind schema.GroupVersionKind) bool {
	return slices.Contains(k, kind)
}

// newManager registers the admission webhooks and one enrollment reconciler
// for each supported workload kind served at startup.
func newManager(cfg *rest.Config, opts managerOptions, logger *zap.Logger) (manager.Manager, error) {
	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, errors.Wrap(err, "initialize Kubernetes transport")
	}
	mapper, err := apiutil.NewDynamicRESTMapper(cfg, httpClient)
	if err != nil {
		return nil, errors.Wrap(err, "initialize Kubernetes resource mapper")
	}
	enabled := labels.SelectorFromSet(labels.Set{enrollment.EnabledLabel: "true"})
	selectors := map[client.Object]cache.ByObject{}
	var kinds workloadKinds
	for _, kind := range enrollment.SupportedKinds {
		if _, err := mapper.RESTMapping(kind.GroupKind(), kind.Version); err != nil {
			if meta.IsNoMatchError(err) {
				logger.Info("workload kind unavailable", zap.String("kind", kind.String()))
				continue
			}
			return nil, errors.Wrapf(err, "discover workload kind %s", kind.String())
		}
		kinds = append(kinds, kind)
		selectors[workloadObject(kind)] = cache.ByObject{Label: enabled}
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Logger:                 zapr.NewLogger(logger),
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: opts.probeAddress,
		WebhookServer:          webhook.NewServer(opts.webhook),
		MapperProvider: func(*rest.Config, *http.Client) (meta.RESTMapper, error) {
			return mapper, nil
		},
		Cache: cache.Options{
			DefaultNamespaces:           map[string]cache.Config{opts.namespace: {}},
			ByObject:                    selectors,
			ReaderFailOnMissingInformer: true,
		},
		Controller: ctrlconfig.Controller{SkipNameValidation: &opts.skipControllerNameValidation},
	})
	if err != nil {
		return nil, errors.Wrap(err, "initialize enrollment manager")
	}

	server := mgr.GetWebhookServer()
	server.Register(mutatePath, &webhook.Admission{Handler: &enrollmentMutator{namespace: opts.namespace, kinds: kinds, logger: logger}})
	server.Register(validatePath, &webhook.Admission{Handler: &enrollmentValidator{namespace: opts.namespace, kinds: kinds, logger: logger}})
	if opts.probeAddress != "0" {
		if err := mgr.AddReadyzCheck("webhook", server.StartedChecker()); err != nil {
			return nil, errors.Wrap(err, "register webhook readiness check")
		}
	}

	for _, kind := range kinds {
		r := &enrollmentReconciler{
			reader: mgr.GetCache(), writer: mgr.GetClient(), kind: kind,
			defaultMaxRestarts: opts.defaultMaxRestarts, logger: logger, now: time.Now,
		}
		// Enrollment depends only on labels, annotations, and spec. Status
		// updates change none of them and are filtered out.
		err := ctrl.NewControllerManagedBy(mgr).
			Named(strings.ToLower(kind.Kind) + "-enrollment").
			For(workloadObject(kind)).
			WithEventFilter(predicate.Or(predicate.GenerationChangedPredicate{},
				predicate.LabelChangedPredicate{}, predicate.AnnotationChangedPredicate{})).
			WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
			Complete(r)
		if err != nil {
			return nil, errors.Wrapf(err, "register %s enrollment controller", kind.Kind)
		}
	}
	return mgr, nil
}

func workloadObject(kind schema.GroupVersionKind) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(kind)
	return obj
}
