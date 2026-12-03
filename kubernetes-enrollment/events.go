// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/dsx-ai-factory/nvidia-recovery/kubernetes-enrollment/enrollment"
	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	// reasonUnmanaged reports an opted-in workload without admission
	// instrumentation, for which Recovery is inactive.
	reasonUnmanaged = "RecoveryUnmanaged"
	// reasonZeroRestartBudget reports an enrolled workload whose effective
	// restart budget is zero: Recovery observes and reports failures but
	// issues no restart.
	reasonZeroRestartBudget = "RecoveryRestartBudgetZero"
	// eventSource identifies this component in Event source fields.
	eventSource = "nvidia-recovery-enrollment"
)

// enrollmentReconciler reports the enrollment outcome of persisted opted-in
// workloads of one kind as Kubernetes Events. It reads only the label-filtered
// cache and writes only Events, so it never changes a workload or its
// enrollment. Admission stays independent of it.
type enrollmentReconciler struct {
	reader client.Reader
	writer client.Writer
	kind   schema.GroupVersionKind
	// defaultMaxRestarts resolves an omitted restart budget. It must equal the
	// default used by the component that acts on the budget.
	defaultMaxRestarts int32
	logger             *zap.Logger
	now                func() time.Time
}

// Reconcile emits at most one Event per workload UID and reason. Events run
// only for objects already persisted by the API server, so rejected and
// dry-run requests produce none.
func (r *enrollmentReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	workload := &unstructured.Unstructured{}
	workload.SetGroupVersionKind(r.kind)
	if err := r.reader.Get(ctx, req.NamespacedName, workload); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	if workload.GetDeletionTimestamp() != nil || workload.GetLabels()[enrollment.EnabledLabel] != "true" {
		return reconcile.Result{}, nil
	}

	enrolled, err := enrollment.Verify(workload)
	if err != nil {
		message := fmt.Sprintf("Recovery is inactive for this workload: %s. Enrollment happens only when a "+
			"workload is created; submit a new workload to enroll it.", err.Error())
		return reconcile.Result{}, r.emit(ctx, workload, corev1.EventTypeWarning, reasonUnmanaged, message)
	}
	if enrolled.Policy.EffectiveMaxRestarts(r.defaultMaxRestarts) == 0 {
		message := "Recovery restart budget is zero: Recovery observes this workload and reports failures " +
			"but will not restart it."
		return reconcile.Result{}, r.emit(ctx, workload, corev1.EventTypeNormal, reasonZeroRestartBudget, message)
	}
	return reconcile.Result{}, nil
}

// emit creates the Event for one workload UID and reason. The Event name is
// derived from both, so the API server deduplicates while the Event exists,
// across restarts and replicas. After the Event expires, a later reconcile of
// the same UID may create it again.
func (r *enrollmentReconciler) emit(ctx context.Context, workload *unstructured.Unstructured, eventType, reason, message string) error {
	now := metav1.NewTime(r.now())
	event := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			Name:      eventName(workload, reason),
			Namespace: workload.GetNamespace(),
		},
		InvolvedObject: corev1.ObjectReference{
			APIVersion: workload.GetAPIVersion(), Kind: workload.GetKind(),
			Namespace: workload.GetNamespace(), Name: workload.GetName(),
			UID: workload.GetUID(), ResourceVersion: workload.GetResourceVersion(),
		},
		Reason:         reason,
		Message:        message,
		Type:           eventType,
		Source:         corev1.EventSource{Component: eventSource},
		FirstTimestamp: now,
		LastTimestamp:  now,
		Count:          1,
	}
	err := r.writer.Create(ctx, event)
	switch {
	case apierrors.IsAlreadyExists(err):
		return nil
	case err != nil:
		return errors.Wrapf(err, "create %s Event", reason)
	}
	r.logger.Info("reported workload enrollment", zap.String("namespace", workload.GetNamespace()),
		zap.String("name", workload.GetName()), zap.String("uid", string(workload.GetUID())), zap.String("reason", reason))
	return nil
}

// eventName is unique per workload UID and reason and is a valid DNS
// subdomain.
func eventName(workload *unstructured.Unstructured, reason string) string {
	return fmt.Sprintf("%s.%s", strings.ToLower(reason), workload.GetUID())
}
