// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enrollment_test

import (
	"testing"

	"github.com/dsx-ai-factory/nvidia-recovery/kubernetes-enrollment/enrollment"
	"github.com/google/uuid"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestValidateUpdateAllowsNativeWritesThatKeepEnrollment(t *testing.T) {
	tests := map[string]func(*testing.T, *unstructured.Unstructured){
		"suspend": func(t *testing.T, w *unstructured.Unstructured) {
			if err := unstructured.SetNestedField(w.Object, true, "spec", "suspend"); err != nil {
				t.Fatal(err)
			}
		},
		"unrelated label and annotation": func(t *testing.T, w *unstructured.Unstructured) {
			setLabel(w, "team", "vision")
			annotations := w.GetAnnotations()
			annotations["example.com/note"] = "x"
			w.SetAnnotations(annotations)
		},
		"node selector injected into a template": func(t *testing.T, w *unstructured.Unstructured) {
			if err := unstructured.SetNestedField(templateAt(t, w, 0), "flavor-a", "spec", "nodeSelector", "queue"); err != nil {
				t.Fatal(err)
			}
		},
		"new scheduling alternative that keeps the exclusion": func(t *testing.T, w *unstructured.Unstructured) {
			setTerms(t, w, 1, append(termsOf(t, w, 1), map[string]any{"matchExpressions": []any{
				map[string]any{"key": "zone", "operator": "In", "values": []any{"b"}},
				map[string]any{"key": key, "operator": "DoesNotExist"},
			}}))
		},
		"disable failed-node exclusion": func(t *testing.T, w *unstructured.Unstructured) {
			annotations := w.GetAnnotations()
			annotations[enrollment.FailedNodeExclusionAnnotation] = "false"
			delete(annotations, enrollment.MaxExcludedNodesAnnotation)
			w.SetAnnotations(annotations)
		},
		"opt out": func(t *testing.T, w *unstructured.Unstructured) {
			labels := w.GetLabels()
			delete(labels, enrollment.EnabledLabel)
			w.SetLabels(labels)
		},
	}
	for name, update := range tests {
		t.Run(name, func(t *testing.T) {
			previous := admitted(t)
			next := previous.DeepCopy()
			update(t, next)
			if err := enrollment.ValidateUpdate(previous, next); err != nil {
				t.Errorf("ValidateUpdate: %v", err)
			}
		})
	}
}

func TestValidateUpdateRejectsChangesToEnrollment(t *testing.T) {
	tests := map[string]func(*testing.T, *unstructured.Unstructured){
		"enable exclusion after creation": func(t *testing.T, w *unstructured.Unstructured) {
			// Starts from a workload admitted with exclusion disabled.
			annotations := w.GetAnnotations()
			annotations[enrollment.FailedNodeExclusionAnnotation] = "true"
			w.SetAnnotations(annotations)
		},
		"change the restart budget": func(t *testing.T, w *unstructured.Unstructured) {
			annotations := w.GetAnnotations()
			annotations[enrollment.MaxRestartsAnnotation] = "5"
			w.SetAnnotations(annotations)
		},
		"malformed policy": func(t *testing.T, w *unstructured.Unstructured) {
			annotations := w.GetAnnotations()
			annotations[enrollment.StopOnApplicationErrorAnnotation] = "no"
			w.SetAnnotations(annotations)
		},
		"change the job ID": func(t *testing.T, w *unstructured.Unstructured) {
			setLabel(w, enrollment.JobIDLabel, uuid.NewString())
		},
		"remove the job ID": func(t *testing.T, w *unstructured.Unstructured) {
			labels := w.GetLabels()
			delete(labels, enrollment.JobIDLabel)
			w.SetLabels(labels)
		},
		"remove a template's exclusion expression": func(t *testing.T, w *unstructured.Unstructured) {
			unstructured.RemoveNestedField(templateAt(t, w, 0), "spec", "affinity")
		},
		"add a scheduling alternative without the exclusion": func(t *testing.T, w *unstructured.Unstructured) {
			setTerms(t, w, 1, append(termsOf(t, w, 1), map[string]any{"matchExpressions": []any{
				map[string]any{"key": "zone", "operator": "In", "values": []any{"b"}},
			}}))
		},
	}
	for name, update := range tests {
		t.Run(name, func(t *testing.T) {
			previous := admitted(t)
			if name == "enable exclusion after creation" {
				previous = admittedWith(t, map[string]string{enrollment.FailedNodeExclusionAnnotation: "false"})
			}
			next := previous.DeepCopy()
			update(t, next)
			if err := enrollment.ValidateUpdate(previous, next); err == nil {
				t.Error("ValidateUpdate accepted the update")
			}
		})
	}
}

// TestValidateUpdateKeepsExclusionDisabledDespiteMalformedPolicy proves that a
// stored policy that no longer parses, by default because of an invalid
// restart budget, cannot be used to enable failed-node exclusion on a workload
// whose stored policy disables it explicitly. The same workload stays editable
// for native writes and for repairing the budget. Each update goes through Reinstrument and then
// ValidateUpdate, as admission applies them.
func TestValidateUpdateKeepsExclusionDisabledDespiteMalformedPolicy(t *testing.T) {
	withAnnotations := func(changes map[string]*string) func(*testing.T, *unstructured.Unstructured) {
		return func(_ *testing.T, w *unstructured.Unstructured) {
			annotations := w.GetAnnotations()
			for key, value := range changes {
				if value == nil {
					delete(annotations, key)
				} else {
					annotations[key] = *value
				}
			}
			w.SetAnnotations(annotations)
		}
	}
	value := func(s string) *string { return &s }
	tests := map[string]struct {
		// stored makes the admitted policy unparseable; nil means an
		// invalid restart budget.
		stored map[string]*string
		update func(*testing.T, *unstructured.Unstructured)
		allow  bool
	}{
		"repair the budget and enable exclusion explicitly": {update: withAnnotations(map[string]*string{
			enrollment.MaxRestartsAnnotation:         value("1"),
			enrollment.FailedNodeExclusionAnnotation: value("true"),
			enrollment.MaxExcludedNodesAnnotation:    value("2"),
		})},
		"repair the budget and omit exclusion, which defaults to enabled": {update: withAnnotations(map[string]*string{
			enrollment.MaxRestartsAnnotation:         value("1"),
			enrollment.FailedNodeExclusionAnnotation: nil,
		})},
		"repair the budget and replace exclusion with a malformed value": {update: withAnnotations(map[string]*string{
			enrollment.MaxRestartsAnnotation:         value("1"),
			enrollment.FailedNodeExclusionAnnotation: value("yes"),
		})},
		// A cap is invalid while exclusion is disabled, so it makes the
		// stored policy unparseable. Dropping the exclusion annotation then
		// leaves a valid policy with exclusion enabled under that cap.
		"stored cap and omit exclusion, which defaults to enabled": {
			stored: map[string]*string{enrollment.MaxExcludedNodesAnnotation: value("2")},
			update: withAnnotations(map[string]*string{enrollment.FailedNodeExclusionAnnotation: nil}),
		},
		"native suspend": {allow: true, update: func(t *testing.T, w *unstructured.Unstructured) {
			if err := unstructured.SetNestedField(w.Object, true, "spec", "suspend"); err != nil {
				t.Fatal(err)
			}
		}},
		"repair the budget and keep exclusion disabled": {allow: true, update: withAnnotations(map[string]*string{
			enrollment.MaxRestartsAnnotation: value("1"),
		})},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			previous := admittedWith(t, map[string]string{enrollment.FailedNodeExclusionAnnotation: "false"})
			stored := tc.stored
			if stored == nil {
				stored = map[string]*string{enrollment.MaxRestartsAnnotation: value("oops")}
			}
			withAnnotations(stored)(t, previous)
			if _, err := enrollment.ParsePolicy(previous.GetAnnotations()); err == nil {
				t.Fatal("stored policy parses; the case needs a malformed stored policy")
			}
			next := previous.DeepCopy()
			tc.update(t, next)
			if err := enrollment.Reinstrument(previous, next); err != nil {
				t.Fatalf("Reinstrument: %v", err)
			}
			err := enrollment.ValidateUpdate(previous, next)
			switch {
			case tc.allow && err != nil:
				t.Errorf("ValidateUpdate rejected the update: %v", err)
			case !tc.allow && err == nil:
				t.Errorf("ValidateUpdate accepted the update with exclusion annotation %q",
					next.GetAnnotations()[enrollment.FailedNodeExclusionAnnotation])
			}
		})
	}
}

func TestValidateUpdateKeepsMissedAdmissionUnmanaged(t *testing.T) {
	unlabeled := parse(t, jobSetJSON)
	labels := unlabeled.GetLabels()
	delete(labels, enrollment.EnabledLabel)
	unlabeled.SetLabels(labels)

	lateOptIn := unlabeled.DeepCopy()
	setLabel(lateOptIn, enrollment.EnabledLabel, "true")
	if err := enrollment.ValidateUpdate(unlabeled, lateOptIn); err == nil {
		t.Error("accepted a late opt-in")
	}

	// An opted-in workload created while the mutator was unavailable.
	missed := parse(t, jobSetJSON)
	instrumented := admitted(t)
	if err := enrollment.ValidateUpdate(missed, instrumented); err == nil {
		t.Error("accepted adding admission instrumentation to a workload that missed admission")
	}
	suspended := missed.DeepCopy()
	if err := unstructured.SetNestedField(suspended.Object, true, "spec", "suspend"); err != nil {
		t.Fatal(err)
	}
	if err := enrollment.ValidateUpdate(missed, suspended); err != nil {
		t.Errorf("rejected a native update of an unmanaged workload: %v", err)
	}
}

func admitted(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	return admittedWith(t, nil)
}

func admittedWith(t *testing.T, annotations map[string]string) *unstructured.Unstructured {
	t.Helper()
	w := parse(t, jobSetJSON)
	w.SetAnnotations(annotations)
	if err := enrollment.Instrument(w, allocate); err != nil {
		t.Fatal(err)
	}
	return w
}
