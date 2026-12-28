// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/cockroachdb/errors"
	"github.com/dsx-ai-factory/nvidia-recovery/kubernetes-enrollment/enrollment"
	"github.com/google/uuid"
	"go.uber.org/zap"
	admissionv1 "k8s.io/api/admission/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

const (
	// mutatePath and validatePath must match config/webhooks.yaml.
	mutatePath   = "/mutate-workload"
	validatePath = "/validate-workload"
)

// enrollmentMutator instruments opted-in workloads on CREATE and restores
// Recovery-owned fields that an UPDATE of an enrolled workload dropped. It has
// no side effects and no dependency on the reconciler or backend, so dry-run
// requests receive the same response as real ones.
type enrollmentMutator struct {
	// namespace is the single workload namespace this process enrolls; see
	// managerOptions.namespace.
	namespace string
	// kinds are the workload kinds this process handles; requests for other
	// kinds pass unchanged.
	kinds  workloadKinds
	logger *zap.Logger
}

// Handle returns a JSON patch limited to Recovery-owned additions. On CREATE
// it denies a workload whose policy is invalid or that cannot be
// instrumented. On UPDATE it never denies: enrollmentValidator decides every
// UPDATE, after this restoration.
func (m *enrollmentMutator) Handle(_ context.Context, req admission.Request) admission.Response {
	if req.Namespace != m.namespace || !m.kinds.has(requestKind(req)) {
		return admission.Allowed("")
	}
	switch req.Operation {
	case admissionv1.Create:
		return m.create(req)
	case admissionv1.Update:
		return m.update(req)
	default:
		return admission.Allowed("")
	}
}

func (m *enrollmentMutator) create(req admission.Request) admission.Response {
	workload, err := decode(req.Object.Raw)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	if workload.GetLabels()[enrollment.EnabledLabel] != "true" {
		return admission.Allowed("")
	}
	if err := enrollment.Instrument(workload, uuid.New); err != nil {
		m.logger.Info("denied Recovery enrollment", zap.String("namespace", req.Namespace),
			zap.String("kind", req.Kind.Kind), zap.Error(err))
		return admission.Denied(err.Error())
	}
	return patchResponse(req.Object.Raw, workload)
}

// update restores dropped Recovery-owned fields with enrollment.Reinstrument.
// When restoration is impossible the request is passed on unchanged, and the
// validator rejects it with the reason. The validator's failurePolicy Fail
// also covers an outage of this webhook.
func (m *enrollmentMutator) update(req admission.Request) admission.Response {
	previous, err := decode(req.OldObject.Raw)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	next, err := decode(req.Object.Raw)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	if err := enrollment.Reinstrument(previous, next); err != nil {
		return admission.Allowed("")
	}
	return patchResponse(req.Object.Raw, next)
}

func patchResponse(raw []byte, workload *unstructured.Unstructured) admission.Response {
	mutated, err := json.Marshal(workload.Object)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, errors.Wrap(err, "encode instrumented workload"))
	}
	return admission.PatchResponseFromRaw(raw, mutated)
}

// enrollmentValidator protects enrollment on UPDATE.
type enrollmentValidator struct {
	// namespace is the single workload namespace this process enrolls.
	// Workloads elsewhere are not enrolled by it, so there is nothing to
	// protect.
	namespace string
	// kinds are the workload kinds this process handles; requests for other
	// kinds pass unchanged.
	kinds  workloadKinds
	logger *zap.Logger
}

// Handle allows updates that keep Recovery enrollment intact.
func (v *enrollmentValidator) Handle(_ context.Context, req admission.Request) admission.Response {
	if req.Namespace != v.namespace || req.Operation != admissionv1.Update || !v.kinds.has(requestKind(req)) {
		return admission.Allowed("")
	}
	previous, err := decode(req.OldObject.Raw)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	next, err := decode(req.Object.Raw)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	if err := enrollment.ValidateUpdate(previous, next); err != nil {
		v.logger.Info("denied Recovery enrollment update", zap.String("namespace", req.Namespace),
			zap.String("name", req.Name), zap.String("kind", req.Kind.Kind), zap.Error(err))
		return admission.Denied(err.Error())
	}
	return admission.Allowed("")
}

// requestKind is the registered kind the API server matched and converted the
// object to.
func requestKind(req admission.Request) schema.GroupVersionKind {
	return schema.GroupVersionKind{Group: req.Kind.Group, Version: req.Kind.Version, Kind: req.Kind.Kind}
}

func decode(raw []byte) (*unstructured.Unstructured, error) {
	workload := &unstructured.Unstructured{}
	if err := workload.UnmarshalJSON(raw); err != nil {
		return nil, errors.Wrap(err, "decode workload")
	}
	return workload, nil
}
