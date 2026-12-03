// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enrollment_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/nvidia-recovery/kubernetes-enrollment/enrollment"
	"github.com/google/uuid"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// fixedID is the job ID the tests' allocator returns.
var fixedID = uuid.MustParse("4f1c2b8e-7d0a-4e57-9b8a-0c2d6e1f3a5b")

// key is the exclusion key derived from fixedID, written out independently.
const key = "recovery.nvidia.com/exclude-4f1c2b8e7d0a4e579b8a0c2d6e1f3a5b"

// jobSetJSON has one template without affinity and one whose required
// affinity has a populated term and an empty term, plus other placement.
const jobSetJSON = `{
  "apiVersion": "jobset.x-k8s.io/v1alpha2", "kind": "JobSet",
  "metadata": {"name": "train", "namespace": "team", "labels": {"recovery.nvidia.com/enabled": "true"}},
  "spec": {"replicatedJobs": [
    {"name": "workers", "replicas": 2, "template": {"spec": {"parallelism": 3, "template": {
      "metadata": {"labels": {"app": "trainer"}},
      "spec": {"containers": [{"name": "c", "image": "example.invalid/trainer"}],
               "nodeSelector": {"pool": "gpu"},
               "tolerations": [{"key": "gpu", "operator": "Exists"}],
               "futureField": {"kept": true}}}}}},
    {"name": "coordinator", "replicas": 1, "template": {"spec": {"template": {
      "spec": {"containers": [{"name": "c", "image": "example.invalid/trainer"}],
               "affinity": {"nodeAffinity": {
                 "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
                   {"matchExpressions": [{"key": "zone", "operator": "In", "values": ["a"]}], "matchFields": [{"key": "metadata.name", "operator": "NotIn", "values": ["bad"]}]},
                   {}
                 ]},
                 "preferredDuringSchedulingIgnoredDuringExecution": [{"weight": 1, "preference": {"matchExpressions": [{"key": "fast", "operator": "Exists"}]}}]
               }}}}}}}
  ]}
}`

// jobSetInstrumentedJSON is jobSetJSON after admission with default policy.
const jobSetInstrumentedJSON = `{
  "apiVersion": "jobset.x-k8s.io/v1alpha2", "kind": "JobSet",
  "metadata": {"name": "train", "namespace": "team",
    "labels": {"recovery.nvidia.com/enabled": "true", "recovery.nvidia.com/job-id": "4f1c2b8e-7d0a-4e57-9b8a-0c2d6e1f3a5b"},
    "annotations": {"recovery.nvidia.com/stop-on-application-error": "true", "recovery.nvidia.com/failed-node-exclusion": "true", "recovery.nvidia.com/max-excluded-nodes": "2"}},
  "spec": {"replicatedJobs": [
    {"name": "workers", "replicas": 2, "template": {"spec": {"parallelism": 3, "template": {
      "metadata": {"labels": {"app": "trainer", "recovery.nvidia.com/job-id": "4f1c2b8e-7d0a-4e57-9b8a-0c2d6e1f3a5b"}},
      "spec": {"containers": [{"name": "c", "image": "example.invalid/trainer"}],
               "nodeSelector": {"pool": "gpu"},
               "tolerations": [{"key": "gpu", "operator": "Exists"}],
               "futureField": {"kept": true},
               "affinity": {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
                 {"matchExpressions": [{"key": "recovery.nvidia.com/exclude-4f1c2b8e7d0a4e579b8a0c2d6e1f3a5b", "operator": "DoesNotExist"}]}
               ]}}}}}}}},
    {"name": "coordinator", "replicas": 1, "template": {"spec": {"template": {
      "metadata": {"labels": {"recovery.nvidia.com/job-id": "4f1c2b8e-7d0a-4e57-9b8a-0c2d6e1f3a5b"}},
      "spec": {"containers": [{"name": "c", "image": "example.invalid/trainer"}],
               "affinity": {"nodeAffinity": {
                 "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
                   {"matchExpressions": [{"key": "zone", "operator": "In", "values": ["a"]}, {"key": "recovery.nvidia.com/exclude-4f1c2b8e7d0a4e579b8a0c2d6e1f3a5b", "operator": "DoesNotExist"}], "matchFields": [{"key": "metadata.name", "operator": "NotIn", "values": ["bad"]}]},
                   {}
                 ]},
                 "preferredDuringSchedulingIgnoredDuringExecution": [{"weight": 1, "preference": {"matchExpressions": [{"key": "fast", "operator": "Exists"}]}}]
               }}}}}}}
  ]}
}`

// pyTorchJobJSON has Master and Worker templates.
const pyTorchJobJSON = `{
  "apiVersion": "kubeflow.org/v1", "kind": "PyTorchJob",
  "metadata": {"generateName": "train-", "namespace": "team", "labels": {"recovery.nvidia.com/enabled": "true"},
    "annotations": {"recovery.nvidia.com/failed-node-exclusion": "false", "recovery.nvidia.com/max-restarts": "0"}},
  "spec": {"pytorchReplicaSpecs": {
    "Master": {"replicas": 1, "template": {"spec": {"containers": [{"name": "pytorch", "image": "example.invalid/trainer"}]}}},
    "Worker": {"replicas": 4, "template": {"metadata": {"annotations": {"note": "keep"}}, "spec": {"containers": [{"name": "pytorch", "image": "example.invalid/trainer"}]}}}
  }}
}`

func TestInstrumentAddsOnlyRecoveryFieldsToEveryJobSetTemplate(t *testing.T) {
	w := parse(t, jobSetJSON)
	if err := enrollment.Instrument(w, allocate); err != nil {
		t.Fatalf("Instrument: %v", err)
	}
	if want := parse(t, jobSetInstrumentedJSON); !equality.Semantic.DeepEqual(w.Object, want.Object) {
		t.Errorf("instrumented JobSet:\n%s\nwant:\n%s", encode(t, w), encode(t, want))
	}
}

func TestInstrumentInstallsAffinityWhenExclusionIsDisabled(t *testing.T) {
	w := parse(t, pyTorchJobJSON)
	if err := enrollment.Instrument(w, allocate); err != nil {
		t.Fatalf("Instrument: %v", err)
	}
	for _, replica := range []string{"Master", "Worker"} {
		template := field(t, w, "spec", "pytorchReplicaSpecs", replica, "template")
		terms := field(t, &unstructured.Unstructured{Object: template}, "spec", "affinity", "nodeAffinity",
			"requiredDuringSchedulingIgnoredDuringExecution")["nodeSelectorTerms"]
		want := []any{map[string]any{"matchExpressions": []any{map[string]any{"key": key, "operator": "DoesNotExist"}}}}
		if !equality.Semantic.DeepEqual(terms, want) {
			t.Errorf("%s nodeSelectorTerms = %v, want %v", replica, terms, want)
		}
	}
	if got := field(t, w, "spec", "pytorchReplicaSpecs", "Worker", "template", "metadata")["annotations"]; !equality.Semantic.DeepEqual(got, map[string]any{"note": "keep"}) {
		t.Errorf("Worker template annotations = %v, want the user's annotation kept", got)
	}
	annotations := w.GetAnnotations()
	if annotations[enrollment.FailedNodeExclusionAnnotation] != "false" || annotations[enrollment.MaxRestartsAnnotation] != "0" ||
		annotations[enrollment.StopOnApplicationErrorAnnotation] != "true" {
		t.Errorf("persisted policy = %v, want overrides kept and stop-on-application-error defaulted", annotations)
	}
	if _, ok := annotations[enrollment.MaxExcludedNodesAnnotation]; ok {
		t.Errorf("persisted a cap for a workload with exclusion disabled: %v", annotations)
	}
}

func TestInstrumentRejectsAResubmittedInstrumentedManifest(t *testing.T) {
	for name, fixture := range map[string]string{"JobSet": jobSetJSON, "PyTorchJob": pyTorchJobJSON} {
		t.Run(name, func(t *testing.T) {
			admitted := parse(t, fixture)
			if err := enrollment.Instrument(admitted, allocate); err != nil {
				t.Fatal(err)
			}
			// The manifest a user exports and submits again, possibly
			// under a new name, carries the first creation's identity.
			copied := admitted.DeepCopy()
			copied.SetName("copy")
			if err := enrollment.Instrument(copied, func() uuid.UUID { return uuid.New() }); err == nil {
				t.Errorf("accepted a copy that would reuse job ID %s and its exclusion key", fixedID)
			}
		})
	}
}

func TestInstrumentRejectsWorkloadsItCannotEnroll(t *testing.T) {
	tests := map[string]func(*unstructured.Unstructured){
		"unknown Recovery annotation": func(w *unstructured.Unstructured) {
			w.SetAnnotations(map[string]string{"recovery.nvidia.com/max-restart": "1"})
		},
		"malformed policy": func(w *unstructured.Unstructured) {
			w.SetAnnotations(map[string]string{enrollment.MaxRestartsAnnotation: "many"})
		},
		"non-canonical workload job ID": func(w *unstructured.Unstructured) {
			setLabel(w, enrollment.JobIDLabel, "4F1C2B8E-7D0A-4E57-9B8A-0C2D6E1F3A5B")
		},
		"user-chosen workload job ID": func(w *unstructured.Unstructured) {
			setLabel(w, enrollment.JobIDLabel, uuid.NewString())
		},
		"copied template job ID": func(w *unstructured.Unstructured) {
			setTemplateLabel(t, w, enrollment.JobIDLabel, fixedID.String())
		},
		"copied exclusion expression": func(w *unstructured.Unstructured) {
			addExpression(t, w, map[string]any{"key": enrollment.ExclusionKey(uuid.NewString()), "operator": "DoesNotExist"})
		},
		"Recovery exclusion key with another operator": func(w *unstructured.Unstructured) {
			addExpression(t, w, map[string]any{"key": key, "operator": "Exists"})
		},
		"no Pod templates": func(w *unstructured.Unstructured) {
			if err := unstructured.SetNestedSlice(w.Object, []any{}, "spec", "replicatedJobs"); err != nil {
				t.Fatal(err)
			}
		},
		"unsupported API version": func(w *unstructured.Unstructured) {
			w.SetAPIVersion("jobset.x-k8s.io/v1alpha1")
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			w := parse(t, jobSetJSON)
			mutate(w)
			if err := enrollment.Instrument(w, allocate); err == nil {
				t.Errorf("Instrument accepted the workload:\n%s", encode(t, w))
			}
		})
	}
}

func TestExclusionKeyIsAValidLabelKeyPerJob(t *testing.T) {
	if got := enrollment.ExclusionKey(fixedID.String()); got != key {
		t.Errorf("ExclusionKey = %q, want %q", got, key)
	}
	name := strings.TrimPrefix(key, "recovery.nvidia.com/")
	if len(name) > 63 {
		t.Errorf("label name %q exceeds 63 characters", name)
	}
}

func TestVerifyAcceptsOnlyCompleteAdmissionInstrumentation(t *testing.T) {
	admitted := parse(t, jobSetJSON)
	if err := enrollment.Instrument(admitted, allocate); err != nil {
		t.Fatal(err)
	}
	got, err := enrollment.Verify(admitted)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if got.JobID != fixedID.String() || got.ExclusionKey != key || !got.Policy.FailedNodeExclusion {
		t.Errorf("Verify = %+v", got)
	}

	tests := map[string]func(*unstructured.Unstructured){
		"missed admission": func(w *unstructured.Unstructured) {
			*w = *parse(t, jobSetJSON)
		},
		"opt-in label removed": func(w *unstructured.Unstructured) {
			setLabel(w, enrollment.EnabledLabel, "false")
		},
		"persisted default removed": func(w *unstructured.Unstructured) {
			annotations := w.GetAnnotations()
			delete(annotations, enrollment.MaxExcludedNodesAnnotation)
			w.SetAnnotations(annotations)
		},
		"template label removed": func(w *unstructured.Unstructured) {
			labels := field(t, &unstructured.Unstructured{Object: templateAt(t, w, 0)}, "metadata", "labels")
			delete(labels, enrollment.JobIDLabel)
		},
		"exclusion expression removed from a populated term": func(w *unstructured.Unstructured) {
			terms := termsOf(t, w, 1)
			terms[0].(map[string]any)["matchExpressions"] = []any{map[string]any{"key": "zone", "operator": "In", "values": []any{"a"}}}
		},
		"scheduling alternative added without the exclusion": func(w *unstructured.Unstructured) {
			setTerms(t, w, 1, append(termsOf(t, w, 1), map[string]any{"matchExpressions": []any{
				map[string]any{"key": "zone", "operator": "In", "values": []any{"b"}},
			}}))
		},
		"required affinity removed": func(w *unstructured.Unstructured) {
			unstructured.RemoveNestedField(templateAt(t, w, 0), "spec", "affinity")
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			w := admitted.DeepCopy()
			mutate(w)
			if got, err := enrollment.Verify(w); err == nil {
				t.Errorf("Verify = %+v, want unmanaged", got)
			}
		})
	}
}

func TestAuthorizeRecoveryRequiresMatchingJobAndWorkloadUID(t *testing.T) {
	live := parse(t, jobSetJSON)
	if err := enrollment.Instrument(live, allocate); err != nil {
		t.Fatal(err)
	}
	live.SetUID("0b8f0f69-3c79-4f0c-9a43-7d2b51a0a4d1")

	if _, err := enrollment.AuthorizeRecovery(live, fixedID.String(), map[string]any{"workload_uid": string(live.GetUID())}); err != nil {
		t.Errorf("AuthorizeRecovery for the recorded workload: %v", err)
	}
	if _, err := enrollment.AuthorizeRecovery(live, fixedID.String(), map[string]any{"workload_uid": "f3d1e7a2-0000-4000-8000-000000000000"}); err == nil {
		t.Error("authorized a same-name replacement whose UID differs from workload_uid")
	}
	if _, err := enrollment.AuthorizeRecovery(live, fixedID.String(), map[string]any{}); err == nil {
		t.Error("authorized a job record without workload_uid")
	}
	if _, err := enrollment.AuthorizeRecovery(live, uuid.NewString(), map[string]any{"workload_uid": string(live.GetUID())}); err == nil {
		t.Error("authorized a workload for another job's record")
	}
	missed := parse(t, jobSetJSON)
	missed.SetUID(live.GetUID())
	if _, err := enrollment.AuthorizeRecovery(missed, fixedID.String(), map[string]any{"workload_uid": string(live.GetUID())}); err == nil {
		t.Error("authorized a workload that missed admission")
	}
}

func allocate() uuid.UUID { return fixedID }

func parse(t *testing.T, document string) *unstructured.Unstructured {
	t.Helper()
	w := &unstructured.Unstructured{}
	if err := w.UnmarshalJSON([]byte(document)); err != nil {
		t.Fatalf("parse fixture: %v", err)
	}
	return w
}

func encode(t *testing.T, w *unstructured.Unstructured) string {
	t.Helper()
	out, err := json.MarshalIndent(w.Object, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func field(t *testing.T, w *unstructured.Unstructured, path ...string) map[string]any {
	t.Helper()
	value, found, err := unstructured.NestedFieldNoCopy(w.Object, path...)
	if err != nil || !found {
		t.Fatalf("field %v: found=%v err=%v", path, found, err)
	}
	m, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("field %v is %T", path, value)
	}
	return m
}

// templateAt returns the Pod template of the index-th replicated job.
func templateAt(t *testing.T, w *unstructured.Unstructured, index int) map[string]any {
	t.Helper()
	jobs := w.Object["spec"].(map[string]any)["replicatedJobs"].([]any)
	if index >= len(jobs) {
		t.Fatalf("replicatedJobs[%d] does not exist", index)
	}
	job := &unstructured.Unstructured{Object: jobs[index].(map[string]any)}
	return field(t, job, "template", "spec", "template")
}

func termsOf(t *testing.T, w *unstructured.Unstructured, index int) []any {
	t.Helper()
	terms, _, err := unstructured.NestedFieldNoCopy(templateAt(t, w, index), "spec", "affinity", "nodeAffinity",
		"requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms")
	if err != nil {
		t.Fatal(err)
	}
	list, _ := terms.([]any)
	return list
}

func setTerms(t *testing.T, w *unstructured.Unstructured, index int, terms []any) {
	t.Helper()
	if err := unstructured.SetNestedField(templateAt(t, w, index), terms, "spec", "affinity", "nodeAffinity",
		"requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms"); err != nil {
		t.Fatal(err)
	}
}

func setLabel(w *unstructured.Unstructured, k, v string) {
	labels := w.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels[k] = v
	w.SetLabels(labels)
}

func setTemplateLabel(t *testing.T, w *unstructured.Unstructured, k, v string) {
	t.Helper()
	if err := unstructured.SetNestedField(templateAt(t, w, 0), v, "metadata", "labels", k); err != nil {
		t.Fatal(err)
	}
}

func addExpression(t *testing.T, w *unstructured.Unstructured, expression map[string]any) {
	t.Helper()
	terms := termsOf(t, w, 1)
	first := terms[0].(map[string]any)
	first["matchExpressions"] = append(first["matchExpressions"].([]any), expression)
}
