// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/nvidia-recovery/kubernetes-enrollment/enrollment"
	jsonpatchv5 "github.com/evanphx/json-patch/v5"
	"go.uber.org/zap/zaptest"
	jsonpatch "gomodules.xyz/jsonpatch/v2"
	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// pyTorchJobManifest carries fields this build's Kubernetes API does not define, and
// omits fields a typed round trip would add, so a patch outside
// Recovery-owned paths would show up in the operations.
const pyTorchJobManifest = `{
  "apiVersion": "kubeflow.org/v1", "kind": "PyTorchJob",
  "metadata": {"generateName": "train-", "namespace": "team", "labels": {"recovery.nvidia.com/enabled": "true"}},
  "spec": {"runPolicy": {"suspend": false}, "pytorchReplicaSpecs": {
    "Master": {"replicas": 1, "template": {"spec": {"containers": [{"name": "pytorch", "image": "example.invalid/t"}], "futurePodField": 7}}},
    "Worker": {"replicas": 9007199254740993, "template": {"metadata": {}, "spec": {"containers": [{"name": "pytorch", "image": "example.invalid/t"}],
      "affinity": {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
        {"matchExpressions": [{"key": "zone", "operator": "In", "values": ["a"]}]}]}}}}}}
  }}
}`

func TestMutatorPatchesOnlyRecoveryOwnedFields(t *testing.T) {
	response := mutate(t, pyTorchJobManifest)
	if !response.Allowed {
		t.Fatalf("mutation denied: %v", response.Result)
	}
	// Only the Recovery job ID label, the persisted policy annotations, the
	// template job ID labels, and template node affinity may change.
	allowed := []string{
		"/metadata/labels/recovery.nvidia.com~1job-id",
		"/metadata/annotations",
		"/spec/pytorchReplicaSpecs/Master/template/metadata",
		"/spec/pytorchReplicaSpecs/Master/template/spec/affinity",
		"/spec/pytorchReplicaSpecs/Worker/template/metadata/labels",
		"/spec/pytorchReplicaSpecs/Worker/template/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/0/matchExpressions/1",
	}
	for _, op := range response.Patches {
		if op.Operation != "add" || !hasAllowedPrefix(op.Path, allowed) {
			t.Errorf("patch operation outside Recovery-owned additions: %s %s", op.Operation, op.Path)
		}
	}

	patched := applyPatch(t, pyTorchJobManifest, response.Patches)
	if _, err := enrollment.Verify(patched); err != nil {
		t.Errorf("patched workload fails enrollment verification: %v", err)
	}
	if replicas, _, _ := unstructured.NestedInt64(patched.Object, "spec", "pytorchReplicaSpecs", "Worker", "replicas"); replicas != 9007199254740993 {
		t.Errorf("Worker replicas = %d, want the submitted integer preserved", replicas)
	}
	if v, _, _ := unstructured.NestedInt64(patched.Object, "spec", "pytorchReplicaSpecs", "Master", "template", "spec", "futurePodField"); v != 7 {
		t.Errorf("unknown Pod field = %d, want it preserved", v)
	}
}

func TestMutatorAllocatesAJobIDPerCreation(t *testing.T) {
	first := applyPatch(t, pyTorchJobManifest, mutate(t, pyTorchJobManifest).Patches)
	second := applyPatch(t, pyTorchJobManifest, mutate(t, pyTorchJobManifest).Patches)
	a, b := first.GetLabels()[enrollment.JobIDLabel], second.GetLabels()[enrollment.JobIDLabel]
	if a == "" || a == b {
		t.Errorf("job IDs for two creations of one generated-name manifest = %q and %q, want distinct", a, b)
	}
}

func TestMutatorDeniesAResubmittedAdmittedManifest(t *testing.T) {
	admitted := applyPatch(t, pyTorchJobManifest, mutate(t, pyTorchJobManifest).Patches)
	admitted.SetGenerateName("")
	admitted.SetName("resubmitted")
	exported, err := admitted.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if response := mutate(t, string(exported)); response.Allowed {
		t.Errorf("allowed a CREATE reusing job ID %s; patches %v", admitted.GetLabels()[enrollment.JobIDLabel], response.Patches)
	}
}

func TestMutatorDeniesInvalidPolicyAndIgnoresUnlabeledWorkloads(t *testing.T) {
	invalid := strings.Replace(pyTorchJobManifest, `"labels": {"recovery.nvidia.com/enabled": "true"}`,
		`"labels": {"recovery.nvidia.com/enabled": "true"}, "annotations": {"recovery.nvidia.com/max-restarts": "-1"}`, 1)
	if response := mutate(t, invalid); response.Allowed || response.Result == nil || !apierrors.IsForbidden(&apierrors.StatusError{ErrStatus: *response.Result}) {
		t.Error("allowed a workload with a negative restart budget")
	}

	unlabeled := strings.Replace(pyTorchJobManifest, `"recovery.nvidia.com/enabled": "true"`, `"app": "x"`, 1)
	response := mutate(t, unlabeled)
	if !response.Allowed || len(response.Patches) != 0 {
		t.Errorf("unlabeled workload: allowed=%v patches=%v, want allowed unchanged", response.Allowed, response.Patches)
	}
}

func TestValidatorAllowsSuspendAndDeniesLateExclusion(t *testing.T) {
	disabled := strings.Replace(pyTorchJobManifest, `"labels": {"recovery.nvidia.com/enabled": "true"}`,
		`"labels": {"recovery.nvidia.com/enabled": "true"}, "annotations": {"recovery.nvidia.com/failed-node-exclusion": "false"}`, 1)
	previous := applyPatch(t, disabled, mutate(t, disabled).Patches)

	suspended := previous.DeepCopy()
	if err := unstructured.SetNestedField(suspended.Object, true, "spec", "runPolicy", "suspend"); err != nil {
		t.Fatal(err)
	}
	if response := validate(t, previous, suspended); !response.Allowed {
		t.Errorf("suspend denied: %v", response.Result)
	}

	enabled := previous.DeepCopy()
	annotations := enabled.GetAnnotations()
	annotations[enrollment.FailedNodeExclusionAnnotation] = "true"
	enabled.SetAnnotations(annotations)
	response := validate(t, previous, enabled)
	if response.Allowed || response.Result == nil || !apierrors.IsForbidden(&apierrors.StatusError{ErrStatus: *response.Result}) {
		t.Errorf("enabling failed-node exclusion = %v, want forbidden", response.Result)
	}
}

// TestUpdateRestoresInstrumentationDroppedByAResubmittedManifest covers a
// client that resubmits its original manifest with suspend set, by full
// replacement or by reapplying it. Without restoration the validator would
// reject the update for removing instrumentation the client never wrote.
func TestUpdateRestoresInstrumentationDroppedByAResubmittedManifest(t *testing.T) {
	previous := admit(t, pyTorchJobManifest)
	before, err := enrollment.Verify(previous)
	if err != nil {
		t.Fatal(err)
	}
	resubmitted := fromJSON(t, pyTorchJobManifest)
	if err := unstructured.SetNestedField(resubmitted.Object, true, "spec", "runPolicy", "suspend"); err != nil {
		t.Fatal(err)
	}

	stored := update(t, previous, resubmitted)
	if stored == nil {
		t.Fatal("update denied")
	}
	after, err := enrollment.Verify(stored)
	if err != nil {
		t.Fatalf("Verify after update: %v", err)
	}
	if !reflect.DeepEqual(after, before) {
		t.Errorf("enrollment after update = %+v, want %+v", after, before)
	}
	if suspended, _, _ := unstructured.NestedBool(stored.Object, "spec", "runPolicy", "suspend"); !suspended {
		t.Error("the requested suspend was not kept")
	}
	terms, _, _ := unstructured.NestedSlice(stored.Object, "spec", "pytorchReplicaSpecs", "Worker", "template", "spec", "affinity",
		"nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms")
	if len(terms) != 1 {
		t.Fatalf("Worker node selector terms = %v, want the user's single term", terms)
	}
	expressions, _, _ := unstructured.NestedSlice(terms[0].(map[string]any), "matchExpressions")
	if len(expressions) != 2 || expressions[0].(map[string]any)["key"] != "zone" {
		t.Errorf("Worker term expressions = %v, want the user's zone expression and the exclusion", expressions)
	}
}

func TestUpdateRestorationKeepsPolicyRequestsVisibleToValidation(t *testing.T) {
	withAnnotations := func(annotations string) string {
		return strings.Replace(pyTorchJobManifest, `"labels": {"recovery.nvidia.com/enabled": "true"}`,
			`"labels": {"recovery.nvidia.com/enabled": "true"}, "annotations": {`+annotations+`}`, 1)
	}
	defaults := enrollment.Policy{StopOnApplicationError: true, FailedNodeExclusion: true, MaxExcludedNodes: 2}
	disabledManifest := withAnnotations(`"recovery.nvidia.com/failed-node-exclusion": "false"`)
	disabledPolicy := enrollment.Policy{StopOnApplicationError: true}
	tests := map[string]struct {
		created, resubmitted string
		// want is the stored policy, or nil when the update is denied.
		want *enrollment.Policy
	}{
		"omitting admission defaults keeps the policy": {
			created: pyTorchJobManifest, resubmitted: pyTorchJobManifest, want: &defaults,
		},
		"reapplying with exclusion disabled keeps the policy": {
			created: disabledManifest, resubmitted: disabledManifest, want: &disabledPolicy,
		},
		"explicitly disabling exclusion is denied": {
			created: pyTorchJobManifest, resubmitted: withAnnotations(`"recovery.nvidia.com/failed-node-exclusion": "false"`),
		},
		"omitting a disabled exclusion would enable it": {
			created: disabledManifest, resubmitted: pyTorchJobManifest,
		},
		"omitting a nondefault exclusion cap changes it": {
			created: withAnnotations(`"recovery.nvidia.com/max-excluded-nodes": "4"`), resubmitted: pyTorchJobManifest,
		},
		"omitting an explicit restart budget changes it": {
			created: withAnnotations(`"recovery.nvidia.com/max-restarts": "0"`), resubmitted: pyTorchJobManifest,
		},
		"adding a restart budget changes it": {
			created: pyTorchJobManifest, resubmitted: withAnnotations(`"recovery.nvidia.com/max-restarts": "5"`),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			stored := update(t, admit(t, tc.created), fromJSON(t, tc.resubmitted))
			if (stored != nil) != (tc.want != nil) {
				t.Fatalf("update allowed = %v, want %v", stored != nil, tc.want != nil)
			}
			if stored == nil {
				return
			}
			got, err := enrollment.Verify(stored)
			if err != nil || !reflect.DeepEqual(got.Policy, *tc.want) {
				t.Errorf("stored policy = %+v (%v), want %+v", got.Policy, err, *tc.want)
			}
		})
	}
}

func TestUpdateRestorationNeverCreatesEnrollment(t *testing.T) {
	missed := fromJSON(t, pyTorchJobManifest)
	unlabeled := fromJSON(t, strings.Replace(pyTorchJobManifest, `"recovery.nvidia.com/enabled": "true"`, `"app": "x"`, 1))
	tests := map[string]struct {
		previous, next *unstructured.Unstructured
		allowed        bool
	}{
		"workload that missed admission": {previous: missed, next: missed.DeepCopy(), allowed: true},
		"late opt-in":                    {previous: unlabeled, next: missed.DeepCopy()},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			if response := handle(t, &enrollmentMutator{namespace: testNamespace, kinds: allKinds, logger: zaptest.NewLogger(t)},
				admissionv1.Update, testNamespace, tc.previous, tc.next); !response.Allowed || len(response.Patches) != 0 {
				t.Errorf("mutation allowed=%v patches=%v, want allowed unchanged", response.Allowed, response.Patches)
			}
			if response := validate(t, tc.previous, tc.next); response.Allowed != tc.allowed {
				t.Errorf("validation allowed = %v, want %v", response.Allowed, tc.allowed)
			}
		})
	}
}

func TestWebhooksIgnoreWorkloadsOutsideTheConfiguredNamespace(t *testing.T) {
	const elsewhere = "other-team"
	workload := fromJSON(t, pyTorchJobManifest)
	workload.SetNamespace(elsewhere)
	mutator := &enrollmentMutator{namespace: testNamespace, kinds: allKinds, logger: zaptest.NewLogger(t)}
	if response := handle(t, mutator, admissionv1.Create, elsewhere, nil, workload); !response.Allowed || len(response.Patches) != 0 {
		t.Errorf("CREATE elsewhere: allowed=%v patches=%v, want allowed unchanged", response.Allowed, response.Patches)
	}
	unlabeled := workload.DeepCopy()
	unlabeled.SetLabels(nil)
	validator := &enrollmentValidator{namespace: testNamespace, kinds: allKinds, logger: zaptest.NewLogger(t)}
	if response := handle(t, validator, admissionv1.Update, elsewhere, unlabeled, workload); !response.Allowed {
		t.Errorf("opt-in elsewhere denied: %v", response.Result)
	}
}

func TestWebhooksPassKindsNotServedAtStartup(t *testing.T) {
	jobSetOnly := workloadKinds{enrollment.JobSetKind}
	mutator := &enrollmentMutator{namespace: testNamespace, kinds: jobSetOnly, logger: zaptest.NewLogger(t)}
	validator := &enrollmentValidator{namespace: testNamespace, kinds: jobSetOnly, logger: zaptest.NewLogger(t)}
	optedIn := fromJSON(t, pyTorchJobManifest)
	if response := handle(t, mutator, admissionv1.Create, testNamespace, nil, optedIn); !response.Allowed || len(response.Patches) != 0 {
		t.Errorf("CREATE: allowed=%v patches=%v, want allowed unchanged", response.Allowed, response.Patches)
	}
	// A handled kind would reject this late opt-in.
	unlabeled := optedIn.DeepCopy()
	unlabeled.SetLabels(nil)
	for name, h := range map[string]admission.Handler{"mutator": mutator, "validator": validator} {
		if response := handle(t, h, admissionv1.Update, testNamespace, unlabeled, optedIn); !response.Allowed || len(response.Patches) != 0 {
			t.Errorf("UPDATE %s: allowed=%v patches=%v, want allowed unchanged", name, response.Allowed, response.Patches)
		}
	}
}

// testNamespace is the namespace the handlers under test are configured for
// and the namespace of pyTorchJobManifest.
const testNamespace = "team"

// allKinds configures handlers as a process that found every supported kind
// served at startup.
var allKinds = workloadKinds(enrollment.SupportedKinds)

func mutate(t *testing.T, document string) admission.Response {
	t.Helper()
	m := &enrollmentMutator{namespace: testNamespace, kinds: allKinds, logger: zaptest.NewLogger(t)}
	return handle(t, m, admissionv1.Create, testNamespace, nil, fromJSON(t, document))
}

func validate(t *testing.T, previous, next *unstructured.Unstructured) admission.Response {
	t.Helper()
	v := &enrollmentValidator{namespace: testNamespace, kinds: allKinds, logger: zaptest.NewLogger(t)}
	return handle(t, v, admissionv1.Update, testNamespace, previous, next)
}

// admit returns the workload the API server stores after CREATE admission.
func admit(t *testing.T, document string) *unstructured.Unstructured {
	t.Helper()
	response := mutate(t, document)
	if !response.Allowed {
		t.Fatalf("CREATE denied: %v", response.Result)
	}
	return applyPatch(t, document, response.Patches)
}

// update runs UPDATE admission in the API server's order, mutation then
// validation, and returns the object that would be stored, or nil when the
// update is denied.
func update(t *testing.T, previous, next *unstructured.Unstructured) *unstructured.Unstructured {
	t.Helper()
	m := &enrollmentMutator{namespace: testNamespace, kinds: allKinds, logger: zaptest.NewLogger(t)}
	response := handle(t, m, admissionv1.Update, testNamespace, previous, next)
	if !response.Allowed {
		t.Fatalf("UPDATE mutation denied: %v", response.Result)
	}
	raw, err := next.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	stored := applyPatch(t, string(raw), response.Patches)
	if response := validate(t, previous, stored); !response.Allowed {
		if response.Result == nil || !apierrors.IsForbidden(&apierrors.StatusError{ErrStatus: *response.Result}) {
			t.Fatalf("UPDATE validation = %v, want forbidden", response.Result)
		}
		return nil
	}
	return stored
}

// handle sends one admission request for next's kind, as the API server
// does when the object is already at the registered version; previous is nil
// for CREATE.
func handle(t *testing.T, h admission.Handler, op admissionv1.Operation, namespace string, previous, next *unstructured.Unstructured) admission.Response {
	t.Helper()
	gvk := next.GroupVersionKind()
	request := admissionv1.AdmissionRequest{
		Operation: op, Namespace: namespace,
		Kind: metav1.GroupVersionKind{Group: gvk.Group, Version: gvk.Version, Kind: gvk.Kind},
	}
	var err error
	if request.Object.Raw, err = next.MarshalJSON(); err != nil {
		t.Fatal(err)
	}
	if previous != nil {
		if request.OldObject.Raw, err = previous.MarshalJSON(); err != nil {
			t.Fatal(err)
		}
	}
	return h.Handle(t.Context(), admission.Request{AdmissionRequest: request})
}

func fromJSON(t *testing.T, document string) *unstructured.Unstructured {
	t.Helper()
	w := &unstructured.Unstructured{}
	if err := w.UnmarshalJSON([]byte(document)); err != nil {
		t.Fatal(err)
	}
	return w
}

// applyPatch applies the response patch to the submitted JSON the way the
// API server does.
func applyPatch(t *testing.T, document string, ops []jsonpatch.JsonPatchOperation) *unstructured.Unstructured {
	t.Helper()
	encoded, err := json.Marshal(ops)
	if err != nil {
		t.Fatal(err)
	}
	patch, err := jsonpatchv5.DecodePatch(encoded)
	if err != nil {
		t.Fatalf("decode patch: %v", err)
	}
	out, err := patch.Apply([]byte(document))
	if err != nil {
		t.Fatalf("apply patch: %v", err)
	}
	w := &unstructured.Unstructured{}
	if err := w.UnmarshalJSON(out); err != nil {
		t.Fatal(err)
	}
	return w
}

func hasAllowedPrefix(path string, allowed []string) bool {
	for _, prefix := range allowed {
		if path == prefix || strings.HasPrefix(path, prefix+"/") {
			return true
		}
	}
	return false
}
