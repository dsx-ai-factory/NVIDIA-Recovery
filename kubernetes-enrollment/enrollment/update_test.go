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
		"disable failed-node exclusion": func(t *testing.T, w *unstructured.Unstructured) {
			annotations := w.GetAnnotations()
			annotations[enrollment.FailedNodeExclusionAnnotation] = "false"
			delete(annotations, enrollment.MaxExcludedNodesAnnotation)
			w.SetAnnotations(annotations)
		},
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

// TestValidateUpdateKeepsMalformedStoredPolicyFixed checks that policy is
// compared as written, so a stored policy that fails verification can only be
// fixed by submitting a new workload.
func TestValidateUpdateKeepsMalformedStoredPolicyFixed(t *testing.T) {
	tests := []struct {
		name        string
		exclusion   string
		update      func(map[string]string)
		suspend     bool
		wantAllowed bool
	}{
		{name: "repair the budget", exclusion: "false", update: func(annotations map[string]string) {
			annotations[enrollment.MaxRestartsAnnotation] = "1"
		}},
		{name: "native suspend", exclusion: "false", suspend: true, wantAllowed: true},
		{name: "change noncanonical exclusion", exclusion: "False", update: func(annotations map[string]string) {
			annotations[enrollment.FailedNodeExclusionAnnotation] = "true"
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			previous := admittedWith(t, map[string]string{enrollment.FailedNodeExclusionAnnotation: "false"})
			annotations := previous.GetAnnotations()
			annotations[enrollment.FailedNodeExclusionAnnotation] = tc.exclusion
			annotations[enrollment.MaxRestartsAnnotation] = "oops"
			previous.SetAnnotations(annotations)

			next := previous.DeepCopy()
			if tc.suspend {
				if err := unstructured.SetNestedField(next.Object, true, "spec", "suspend"); err != nil {
					t.Fatal(err)
				}
			} else {
				annotations := next.GetAnnotations()
				tc.update(annotations)
				next.SetAnnotations(annotations)
			}
			if err := enrollment.Reinstrument(previous, next); err != nil {
				t.Fatalf("Reinstrument: %v", err)
			}
			err := enrollment.ValidateUpdate(previous, next)
			if allowed := err == nil; allowed != tc.wantAllowed {
				t.Errorf("ValidateUpdate allowed = %v (%v), want %v", allowed, err, tc.wantAllowed)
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
	editedPolicy := missed.DeepCopy()
	editedPolicy.SetAnnotations(map[string]string{enrollment.MaxRestartsAnnotation: "5"})
	if err := enrollment.ValidateUpdate(missed, editedPolicy); err != nil {
		t.Errorf("rejected a policy edit on a workload that missed admission: %v", err)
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
