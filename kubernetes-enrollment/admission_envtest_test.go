// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvidia-recovery/kubernetes-enrollment/enrollment"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
)

const (
	// enabledNamespace carries the namespace opt-in label and is the
	// namespace the enrollment reconciler reports on.
	enabledNamespace = "training"
	// plainNamespace has no opt-in label, so admission does not apply.
	plainNamespace = "elsewhere"
	// otherEnabledNamespace carries the namespace opt-in label but is not the
	// namespace the process is configured with, so neither admission nor
	// Events apply.
	otherEnabledNamespace = "other-team"
	// testDefaultMaxRestarts resolves omitted budgets to a nonzero value so
	// that only explicit zero produces the zero-budget Event.
	testDefaultMaxRestarts = 3
	awaitTimeout           = 20 * time.Second
)

var (
	jobSetCRD     = filepath.Join("testdata", "crds", "jobsets.yaml")
	pyTorchJobCRD = filepath.Join("testdata", "crds", "pytorchjobs.yaml")
)

// TestAdmissionAgainstAPIServer runs the production webhook registration
// from config/webhooks.yaml, rendered for enabledNamespace as a deployment
// renders it, and the production manager from newManager
// against a real API server and etcd started by envtest. Workloads are
// written and read only through the Kubernetes API, so every assertion
// reflects what the API server persisted after admission.
//
// envtest runs no workload controllers, scheduler, or kubelet, so Pod
// propagation and actual node avoidance are out of scope here; they belong
// to the Workload-Map lifecycle qualification on a live cluster.
//
// The first subtests run before the manager starts, while the registered
// webhook endpoint refuses connections, to exercise outage behavior.
// Subtests then share one manager and run in order.
func TestAdmissionAgainstAPIServer(t *testing.T) {
	c := startCluster(t, jobSetCRD, pyTorchJobCRD)

	var missed *unstructured.Unstructured
	t.Run("webhook outage lets an opted-in CREATE proceed without instrumentation", func(t *testing.T) {
		missed = c.create(t, jobSet(enabledNamespace, "missed-admission", nil))
		if _, ok := missed.GetLabels()[enrollment.JobIDLabel]; ok {
			t.Fatalf("workload created during the outage carries instrumentation: %v", missed.GetLabels())
		}
	})
	t.Run("webhook outage blocks updates of opted-in workloads", func(t *testing.T) {
		if err := c.patchLabels(t, missed, map[string]any{"team": "vision"}); err == nil {
			t.Error("update succeeded while the UPDATE validator was unavailable")
		}
	})
	t.Run("registrations do not match another opted-in namespace", func(t *testing.T) {
		// The fail-closed validator would block this update if its
		// registration matched every namespace carrying the opt-in label.
		other := c.create(t, jobSet(otherEnabledNamespace, "outage-elsewhere", nil))
		if err := c.patchLabels(t, other, map[string]any{"team": "vision"}); err != nil {
			t.Errorf("update in %s during the outage: %v", otherEnabledNamespace, err)
		}
	})

	// An admitted manifest with exclusion disabled whose restart budget was
	// then edited to an invalid value. Native admission stores it unchanged
	// while the mutator is unavailable, giving a stored policy that no longer
	// parses.
	malformedBudget := jobSet(enabledNamespace, "malformed-budget", map[string]string{
		enrollment.FailedNodeExclusionAnnotation: "false",
	})
	if err := enrollment.Instrument(malformedBudget, uuid.New); err != nil {
		t.Fatal(err)
	}
	malformedAnnotations := malformedBudget.GetAnnotations()
	malformedAnnotations[enrollment.MaxRestartsAnnotation] = "oops"
	malformedBudget.SetAnnotations(malformedAnnotations)
	malformedBudget = c.create(t, malformedBudget)

	c.startManager(t)

	t.Run("workload that missed admission stays unmanaged and gets an Event", func(t *testing.T) {
		event := c.awaitEvent(t, missed.GetUID(), reasonUnmanaged)
		if event.Type != corev1.EventTypeWarning || event.InvolvedObject.Name != missed.GetName() {
			t.Errorf("Event = type %q object %q, want Warning for %q", event.Type, event.InvolvedObject.Name, missed.GetName())
		}
		if err := c.patchLabels(t, missed, map[string]any{enrollment.JobIDLabel: "4f1c2b8e-7d0a-4e57-9b8a-0c2d6e1f3a5b"}); err == nil {
			t.Error("a workload that missed admission gained a Recovery job ID")
		}
		if err := c.mergePatch(t, missed, map[string]any{"spec": map[string]any{"suspend": true}}); err != nil {
			t.Errorf("native suspend of an unmanaged workload: %v", err)
		}
		if _, err := enrollment.Verify(c.get(t, missed)); err == nil {
			t.Error("workload that missed admission verifies as enrolled")
		}
	})

	t.Run("JobSet CREATE installs instrumentation and keeps placement", func(t *testing.T) {
		w := c.create(t, jobSet(enabledNamespace, "instrumented", nil))
		got, err := enrollment.Verify(w)
		if err != nil {
			t.Fatalf("Verify persisted JobSet: %v", err)
		}
		if !got.Policy.StopOnApplicationError || !got.Policy.FailedNodeExclusion || got.Policy.MaxRestarts != nil {
			t.Errorf("persisted policy = %+v, want defaults and no restart budget", got.Policy)
		}
		workers := replicatedJobTemplate(t, w, 0)
		if v, _, _ := unstructured.NestedString(workers, "spec", "nodeSelector", "pool"); v != "gpu" {
			t.Errorf("workers nodeSelector pool = %q, want gpu", v)
		}
		coordinator := replicatedJobTemplate(t, w, 1)
		terms, _, _ := unstructured.NestedSlice(coordinator, "spec", "affinity", "nodeAffinity",
			"requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms")
		if len(terms) != 2 || len(terms[1].(map[string]any)) != 0 {
			t.Errorf("coordinator terms = %v, want the empty term preserved", terms)
		}
		preferred, _, _ := unstructured.NestedSlice(coordinator, "spec", "affinity", "nodeAffinity", "preferredDuringSchedulingIgnoredDuringExecution")
		if len(preferred) != 1 {
			t.Errorf("preferred affinity = %v, want it preserved", preferred)
		}
	})

	var disabled *unstructured.Unstructured
	t.Run("PyTorchJobs with generated names get their own identity and affinity even without exclusion", func(t *testing.T) {
		policy := map[string]string{enrollment.FailedNodeExclusionAnnotation: "false"}
		disabled = c.create(t, pyTorchJob(enabledNamespace, "", policy))
		other := c.create(t, pyTorchJob(enabledNamespace, "", policy))
		first, err := enrollment.Verify(disabled)
		if err != nil {
			t.Fatalf("Verify first PyTorchJob: %v", err)
		}
		second, err := enrollment.Verify(other)
		if err != nil {
			t.Fatalf("Verify second PyTorchJob: %v", err)
		}
		if first.JobID == second.JobID || first.ExclusionKey == second.ExclusionKey {
			t.Errorf("generated-name creations share identity %q / key %q", first.JobID, first.ExclusionKey)
		}
		if first.Policy.FailedNodeExclusion {
			t.Errorf("persisted policy %+v enables exclusion, want the explicit override kept", first.Policy)
		}
	})

	t.Run("resubmitting an exported admitted manifest is rejected", func(t *testing.T) {
		exported := c.get(t, disabled)
		exported.SetGenerateName("")
		exported.SetName("exported-copy")
		for _, field := range []string{"uid", "resourceVersion", "creationTimestamp", "generation", "managedFields"} {
			unstructured.RemoveNestedField(exported.Object, "metadata", field)
		}
		unstructured.RemoveNestedField(exported.Object, "status")
		if err := c.kube.Create(t.Context(), exported); err == nil {
			t.Errorf("API server accepted a copy reusing job ID %s", exported.GetLabels()[enrollment.JobIDLabel])
			c.cleanup(t, exported)
		}
	})

	t.Run("invalid policy and unsupported configuration are rejected", func(t *testing.T) {
		for name, policy := range map[string]map[string]string{
			"negative budget":    {enrollment.MaxRestartsAnnotation: "-1"},
			"cap with exclusion": {enrollment.FailedNodeExclusionAnnotation: "false", enrollment.MaxExcludedNodesAnnotation: "3"},
			"unknown key":        {"recovery.nvidia.com/max-restart": "1"},
		} {
			w := jobSet(enabledNamespace, "rejected", policy)
			if err := c.kube.Create(t.Context(), w); err == nil {
				t.Errorf("%s: API server accepted %v", name, policy)
				c.cleanup(t, w)
			}
		}
	})

	t.Run("workloads outside the opt-in are left to native admission", func(t *testing.T) {
		unlabeled := jobSet(enabledNamespace, "unlabeled", nil)
		unlabeled.SetLabels(nil)
		elsewhere := jobSet(plainNamespace, "plain-namespace", nil)
		for _, w := range []*unstructured.Unstructured{c.create(t, unlabeled), c.create(t, elsewhere)} {
			if _, ok := w.GetLabels()[enrollment.JobIDLabel]; ok || len(w.GetAnnotations()) != 0 {
				t.Errorf("%s/%s was instrumented: labels %v annotations %v", w.GetNamespace(), w.GetName(), w.GetLabels(), w.GetAnnotations())
			}
		}
	})

	t.Run("opted-in workloads in another opted-in namespace are neither instrumented nor reported", func(t *testing.T) {
		zero := map[string]string{enrollment.MaxRestartsAnnotation: "0"}
		outside := c.create(t, jobSet(otherEnabledNamespace, "out-of-scope", zero))
		if _, ok := outside.GetLabels()[enrollment.JobIDLabel]; ok {
			t.Errorf("workload in %s was instrumented: %v", otherEnabledNamespace, outside.GetLabels())
		}
		inside := c.create(t, jobSet(enabledNamespace, "in-scope", zero))
		if _, err := enrollment.Verify(inside); err != nil {
			t.Errorf("workload in %s: %v", enabledNamespace, err)
		}
		c.awaitEvent(t, inside.GetUID(), reasonZeroRestartBudget)
		watched := &unstructured.UnstructuredList{}
		watched.SetGroupVersionKind(enrollment.JobSetKind.GroupVersion().WithKind("JobSetList"))
		if err := c.workloadCache.List(t.Context(), watched); err != nil {
			t.Fatalf("list watched JobSets: %v", err)
		}
		for _, workload := range watched.Items {
			if workload.GetNamespace() == otherEnabledNamespace {
				t.Errorf("Event reconciler cache includes out-of-scope workload %s/%s", workload.GetNamespace(), workload.GetName())
			}
		}
	})

	t.Run("zero-budget Event follows the effective budget and dry runs persist nothing", func(t *testing.T) {
		zero := map[string]string{enrollment.MaxRestartsAnnotation: "0"}
		dryRun := jobSet(enabledNamespace, "dry-run", zero)
		if err := c.kube.Create(t.Context(), dryRun, client.DryRunAll); err != nil {
			t.Fatalf("dry-run create: %v", err)
		}
		if _, err := enrollment.Verify(dryRun); err != nil {
			t.Errorf("dry-run response lacks instrumentation: %v", err)
		}
		if err := c.kube.Get(t.Context(), client.ObjectKeyFromObject(dryRun), jobSet(enabledNamespace, "", nil)); !apierrors.IsNotFound(err) {
			t.Errorf("dry-run workload lookup = %v, want NotFound", err)
		}

		omitted := c.create(t, jobSet(enabledNamespace, "omitted-budget", nil))
		explicit := c.create(t, jobSet(enabledNamespace, "zero-budget", zero))
		event := c.awaitEvent(t, explicit.GetUID(), reasonZeroRestartBudget)
		if event.Type != corev1.EventTypeNormal {
			t.Errorf("zero-budget Event type = %q, want Normal", event.Type)
		}
		r := enrollmentReconciler{
			reader: c.kube, writer: c.kube, kind: enrollment.JobSetKind,
			defaultMaxRestarts: testDefaultMaxRestarts, logger: zaptest.NewLogger(t), now: time.Now,
		}
		if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(omitted)}); err != nil {
			t.Fatalf("reconcile workload with omitted budget: %v", err)
		}
		if events := c.events(t, omitted.GetUID()); len(events) != 0 {
			t.Errorf("omitted budget resolved to %d produced Events %v", testDefaultMaxRestarts, events)
		}

		if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(explicit)}); err != nil {
			t.Fatalf("reconcile workload with an existing Event: %v", err)
		}
		if events := c.events(t, explicit.GetUID()); len(events) != 1 || events[0].UID != event.UID || events[0].Count != 1 {
			t.Errorf("Events after a second reconcile = %v, want original Event with count 1", events)
		}
	})

	t.Run("UPDATE validation protects enrollment and allows native lifecycle writes", func(t *testing.T) {
		suspendable := c.create(t, jobSet(enabledNamespace, "suspend-resume", nil))
		for _, suspend := range []bool{true, false} {
			if err := c.mergePatch(t, suspendable, map[string]any{"spec": map[string]any{"suspend": suspend}}); err != nil {
				t.Errorf("set JobSet spec.suspend=%v: %v", suspend, err)
			}
		}
		for _, suspend := range []bool{true, false} {
			patch := map[string]any{"spec": map[string]any{"runPolicy": map[string]any{"suspend": suspend}}}
			if err := c.mergePatch(t, disabled, patch); err != nil {
				t.Errorf("set runPolicy.suspend=%v: %v", suspend, err)
			}
		}
		enable := map[string]any{"metadata": map[string]any{"annotations": map[string]any{enrollment.FailedNodeExclusionAnnotation: "true"}}}
		if err := c.mergePatch(t, disabled, enable); err == nil {
			t.Error("enabled failed-node exclusion after creation")
		}
		strip := map[string]any{"spec": map[string]any{"pytorchReplicaSpecs": map[string]any{"Worker": map[string]any{
			"template": map[string]any{"spec": map[string]any{"affinity": nil}}}}}}
		// Admission restores the dropped Recovery-owned affinity instead of
		// letting the update remove it.
		if err := c.mergePatch(t, disabled, strip); err != nil {
			t.Errorf("update dropping the Worker template's exclusion affinity: %v", err)
		}
		if err := c.patchLabels(t, disabled, map[string]any{enrollment.JobIDLabel: "4f1c2b8e-7d0a-4e57-9b8a-0c2d6e1f3a5b"}); err == nil {
			t.Error("changed the Recovery job ID")
		}
		if _, err := enrollment.Verify(c.get(t, disabled)); err != nil {
			t.Errorf("enrollment after allowed updates: %v", err)
		}

		late := jobSet(enabledNamespace, "late-opt-in", nil)
		late.SetLabels(nil)
		late = c.create(t, late)
		if err := c.patchLabels(t, late, map[string]any{enrollment.EnabledLabel: "true"}); err == nil {
			t.Error("accepted a late opt-in")
		}
		if err := c.patchLabels(t, disabled, map[string]any{enrollment.EnabledLabel: nil}); err != nil {
			t.Errorf("opt-out: %v", err)
		}
	})

	t.Run("malformed stored policy cannot be used to enable exclusion", func(t *testing.T) {
		persistedExclusion := func() string {
			return c.get(t, malformedBudget).GetAnnotations()[enrollment.FailedNodeExclusionAnnotation]
		}
		// Each update repairs the budget and supplies a valid cap, so only
		// the exclusion value can make it unacceptable. A nil value removes
		// the annotation, which parses as enabled.
		for name, exclusion := range map[string]any{"explicit true": "true", "omitted": nil, "malformed": "yes"} {
			patch := map[string]any{"metadata": map[string]any{"annotations": map[string]any{
				enrollment.MaxRestartsAnnotation:         "1",
				enrollment.FailedNodeExclusionAnnotation: exclusion,
				enrollment.MaxExcludedNodesAnnotation:    "2",
			}}}
			// The validator's denial reaches the client as Forbidden; any
			// other error, such as a transport failure, proves nothing.
			if err := c.mergePatch(t, malformedBudget, patch); !apierrors.IsForbidden(err) {
				t.Errorf("%s: update error = %v, want the validator's Forbidden denial", name, err)
			}
			if got := persistedExclusion(); got != "false" {
				t.Fatalf("%s: persisted %s = %q, want \"false\"", name, enrollment.FailedNodeExclusionAnnotation, got)
			}
		}

		if err := c.mergePatch(t, malformedBudget, map[string]any{"spec": map[string]any{"suspend": true}}); err != nil {
			t.Errorf("native suspend: %v", err)
		}
		if got := persistedExclusion(); got != "false" {
			t.Errorf("after suspend, persisted %s = %q, want \"false\"", enrollment.FailedNodeExclusionAnnotation, got)
		}

		repair := map[string]any{"metadata": map[string]any{"annotations": map[string]any{enrollment.MaxRestartsAnnotation: "1"}}}
		if err := c.mergePatch(t, malformedBudget, repair); err != nil {
			t.Fatalf("repairing the budget with exclusion still disabled: %v", err)
		}
		policy, err := enrollment.ParsePolicy(c.get(t, malformedBudget).GetAnnotations())
		if err != nil || policy.FailedNodeExclusion {
			t.Errorf("policy after repair = %+v (%v), want a valid policy with exclusion disabled", policy, err)
		}
	})

	t.Run("server-side apply of the original manifest by its field manager keeps enrollment", func(t *testing.T) {
		const owner = "trainer-cli"
		manifest := func(annotations map[string]string) *unstructured.Unstructured {
			w := jobSet(enabledNamespace, "applied", annotations)
			if err := unstructured.SetNestedField(w.Object, true, "spec", "suspend"); err != nil {
				t.Fatal(err)
			}
			return w
		}
		original := jobSet(enabledNamespace, "applied", nil)
		created := c.apply(t, original, owner)
		before, err := enrollment.Verify(created)
		if err != nil {
			t.Fatalf("Verify applied JobSet: %v", err)
		}

		// Reapplying replaces the atomic replicatedJobs list the applier
		// owns, which drops the template labels and exclusion expressions
		// that admission added.
		if err := c.tryApply(t, manifest(nil), owner); err != nil {
			t.Fatalf("reapply with spec.suspend=true: %v", err)
		}
		suspended := c.get(t, original)
		after, err := enrollment.Verify(suspended)
		if err != nil {
			t.Fatalf("Verify after reapply: %v", err)
		}
		if !reflect.DeepEqual(after, before) {
			t.Errorf("enrollment after reapply = %+v, want %+v", after, before)
		}
		if suspend, _, _ := unstructured.NestedBool(suspended.Object, "spec", "suspend"); !suspend {
			t.Error("spec.suspend was not applied")
		}
		if v, _, _ := unstructured.NestedString(replicatedJobTemplate(t, suspended, 0), "spec", "nodeSelector", "pool"); v != "gpu" {
			t.Errorf("workers nodeSelector pool = %q, want gpu", v)
		}
		coordinator := replicatedJobTemplate(t, suspended, 1)
		terms, _, _ := unstructured.NestedSlice(coordinator, "spec", "affinity", "nodeAffinity",
			"requiredDuringSchedulingIgnoredDuringExecution", "nodeSelectorTerms")
		if len(terms) != 2 || len(terms[1].(map[string]any)) != 0 {
			t.Fatalf("coordinator terms = %v, want the user's populated and empty terms", terms)
		}
		expressions, _, _ := unstructured.NestedSlice(terms[0].(map[string]any), "matchExpressions")
		if len(expressions) != 2 || expressions[0].(map[string]any)["key"] != "zone" {
			t.Errorf("coordinator expressions = %v, want the user's zone expression and the exclusion", expressions)
		}

		// Restoration must not hide a policy change from validation, and
		// a valid explicit request still applies.
		budget := map[string]string{enrollment.MaxRestartsAnnotation: "5"}
		if err := c.tryApply(t, manifest(budget), owner); err == nil {
			t.Error("reapply changed the restart budget after creation")
		}
		disable := map[string]string{enrollment.FailedNodeExclusionAnnotation: "false"}
		if err := c.tryApply(t, manifest(disable), owner); err != nil {
			t.Fatalf("reapply disabling failed-node exclusion: %v", err)
		}
		disabled, err := enrollment.Verify(c.get(t, original))
		if err != nil || disabled.JobID != before.JobID || disabled.Policy.FailedNodeExclusion {
			t.Errorf("enrollment after disabling exclusion = %+v (%v), want job ID %s without exclusion", disabled, err, before.JobID)
		}
	})
}

// TestKindInstalledAfterStartupWaitsForRestart proves that admission and
// Events use the workload kinds served when the process starts. The webhook
// registrations already match PyTorchJobs, so only the handlers keep a
// PyTorchJob installed later from being instrumented or protected without an
// enrollment reconciler. A restart enrolls new PyTorchJobs, and those created
// before it stay unmanaged like any workload that missed admission.
func TestKindInstalledAfterStartupWaitsForRestart(t *testing.T) {
	c := startCluster(t, jobSetCRD)
	stop := c.startManager(t)

	if _, err := envtest.InstallCRDs(c.env.Config, envtest.CRDInstallOptions{
		Paths: []string{pyTorchJobCRD}, ErrorIfPathMissing: true,
	}); err != nil {
		t.Fatalf("install PyTorchJob CRD: %v", err)
	}
	early := c.create(t, pyTorchJob(enabledNamespace, "before-restart", nil))
	if _, ok := early.GetLabels()[enrollment.JobIDLabel]; ok {
		t.Fatalf("PyTorchJob created before the restart was instrumented: %v", early.GetLabels())
	}
	// The validator rejects this for a handled kind; see
	// TestAdmissionAgainstAPIServer.
	if err := c.patchLabels(t, early, map[string]any{enrollment.JobIDLabel: "4f1c2b8e-7d0a-4e57-9b8a-0c2d6e1f3a5b"}); err != nil {
		t.Errorf("UPDATE of a PyTorchJob before the restart: %v", err)
	}
	if _, err := enrollment.Verify(c.create(t, jobSet(enabledNamespace, "served-at-startup", nil))); err != nil {
		t.Errorf("JobSet served at startup was not enrolled: %v", err)
	}

	stop()
	c.startManager(t)

	zero := map[string]string{enrollment.MaxRestartsAnnotation: "0"}
	fresh := c.create(t, pyTorchJob(enabledNamespace, "after-restart", zero))
	if _, err := enrollment.Verify(fresh); err != nil {
		t.Errorf("PyTorchJob created after the restart: %v", err)
	}
	c.awaitEvent(t, fresh.GetUID(), reasonZeroRestartBudget)
	if _, err := enrollment.Verify(c.get(t, early)); err == nil {
		t.Error("PyTorchJob created before the restart verifies as enrolled")
	}
	c.awaitEvent(t, early.GetUID(), reasonUnmanaged)
}

type envtestCluster struct {
	env           *envtest.Environment
	kube          client.Client
	workloadCache client.Reader
}

// startCluster starts a disposable API server and etcd with the given CRD
// files installed.
func startCluster(t *testing.T, crds ...string) *envtestCluster {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is unset; run make test-go-envtest")
	}
	env := &envtest.Environment{
		// The suite installs CRDs, webhook registrations, and namespaces, so
		// it must never attach to an existing cluster, whatever
		// USE_EXISTING_CLUSTER says.
		UseExistingCluster:    new(false),
		CRDDirectoryPaths:     crds,
		ErrorIfCRDPathMissing: true,
		WebhookInstallOptions: envtest.WebhookInstallOptions{Paths: []string{renderWebhooks(t, enabledNamespace)}},
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Errorf("stop envtest: %v", err)
		}
	})
	kube, err := client.New(cfg, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	c := &envtestCluster{env: env, kube: kube}
	optedIn := map[string]string{enrollment.EnabledLabel: "true"}
	enabled := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: enabledNamespace, Labels: optedIn}}
	otherEnabled := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: otherEnabledNamespace, Labels: optedIn}}
	plain := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: plainNamespace}}
	for _, ns := range []*corev1.Namespace{enabled, otherEnabled, plain} {
		if err := kube.Create(t.Context(), ns); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

// renderWebhooks writes config/webhooks.yaml with the workload namespace
// placeholder replaced, as a deployment renders it, and returns the path.
func renderWebhooks(t *testing.T, namespace string) string {
	t.Helper()
	const placeholder = "${KUBERNETES_ENROLLMENT_NAMESPACE}"
	manifest, err := os.ReadFile(filepath.Join("config", "webhooks.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(manifest), placeholder) {
		t.Fatalf("config/webhooks.yaml has no %s placeholder", placeholder)
	}
	rendered := filepath.Join(t.TempDir(), "webhooks.yaml")
	if err := os.WriteFile(rendered, []byte(strings.ReplaceAll(string(manifest), placeholder, namespace)), 0o600); err != nil {
		t.Fatal(err)
	}
	return rendered
}

// startManager builds the manager as run does and waits until the webhook
// server accepts connections. It returns a function that stops the manager
// and waits for it to exit, as a process restart would; cleanup does the same
// before envtest stops.
func (c *envtestCluster) startManager(t *testing.T) (stop func()) {
	t.Helper()
	install := c.env.WebhookInstallOptions
	mgr, err := newManager(c.env.Config, managerOptions{
		namespace:          enabledNamespace,
		defaultMaxRestarts: testDefaultMaxRestarts,
		webhook:            webhook.Options{Host: install.LocalServingHost, Port: install.LocalServingPort, CertDir: install.LocalServingCertDir},
		probeAddress:       "0",
		// Tests build several managers in one process.
		skipControllerNameValidation: true,
	}, zaptest.NewLogger(t))
	if err != nil {
		t.Fatalf("build manager: %v", err)
	}
	c.workloadCache = mgr.GetCache()
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		if err := mgr.Start(ctx); err != nil {
			t.Errorf("manager stopped: %v", err)
		}
	}()
	stop = sync.OnceFunc(func() {
		cancel()
		<-stopped
	})
	t.Cleanup(stop)
	started := mgr.GetWebhookServer().StartedChecker()
	await(t, "webhook server", func() bool { return started(nil) == nil })
	return stop
}

// create writes w and returns the object the API server persisted.
func (c *envtestCluster) create(t *testing.T, w *unstructured.Unstructured) *unstructured.Unstructured {
	t.Helper()
	if err := c.kube.Create(t.Context(), w); err != nil {
		t.Fatalf("create %s %s: %v", w.GetKind(), w.GetName(), err)
	}
	return c.get(t, w)
}

func (c *envtestCluster) get(t *testing.T, w *unstructured.Unstructured) *unstructured.Unstructured {
	t.Helper()
	out := &unstructured.Unstructured{}
	out.SetGroupVersionKind(w.GroupVersionKind())
	if err := c.kube.Get(t.Context(), client.ObjectKeyFromObject(w), out); err != nil {
		t.Fatalf("get %s %s: %v", w.GetKind(), w.GetName(), err)
	}
	return out
}

// apply creates or updates w with server-side apply as owner and returns the
// object the API server persisted.
func (c *envtestCluster) apply(t *testing.T, w *unstructured.Unstructured, owner string) *unstructured.Unstructured {
	t.Helper()
	if err := c.tryApply(t, w, owner); err != nil {
		t.Fatalf("apply %s %s: %v", w.GetKind(), w.GetName(), err)
	}
	return c.get(t, w)
}

func (c *envtestCluster) tryApply(t *testing.T, w *unstructured.Unstructured, owner string) error {
	t.Helper()
	return c.kube.Apply(t.Context(), client.ApplyConfigurationFromUnstructured(w.DeepCopy()), client.FieldOwner(owner))
}

func (c *envtestCluster) cleanup(t *testing.T, w *unstructured.Unstructured) {
	t.Helper()
	if err := c.kube.Delete(t.Context(), w); err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("delete %s: %v", w.GetName(), err)
	}
}

func (c *envtestCluster) patchLabels(t *testing.T, w *unstructured.Unstructured, labels map[string]any) error {
	t.Helper()
	return c.mergePatch(t, w, map[string]any{"metadata": map[string]any{"labels": labels}})
}

// mergePatch sends a JSON merge patch, the write a user or controller makes.
func (c *envtestCluster) mergePatch(t *testing.T, w *unstructured.Unstructured, patch map[string]any) error {
	t.Helper()
	data, err := (&unstructured.Unstructured{Object: patch}).MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	target := w.DeepCopy()
	return c.kube.Patch(t.Context(), target, client.RawPatch(types.MergePatchType, data))
}

func (c *envtestCluster) awaitEvent(t *testing.T, uid types.UID, reason string) corev1.Event {
	t.Helper()
	var found corev1.Event
	await(t, reason+" Event", func() bool {
		for _, event := range c.events(t, uid) {
			if event.Reason == reason {
				found = event
				return true
			}
		}
		return false
	})
	return found
}

func (c *envtestCluster) events(t *testing.T, uid types.UID) []corev1.Event {
	t.Helper()
	list := &corev1.EventList{}
	selector := client.MatchingFields{"involvedObject.uid": string(uid)}
	if err := c.kube.List(t.Context(), list, client.InNamespace(enabledNamespace), selector); err != nil {
		t.Fatalf("list Events: %v", err)
	}
	return list.Items
}

func await(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(awaitTimeout)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// jobSet returns an opted-in JobSet whose second template has a populated
// and an empty node selector term and preferred affinity.
func jobSet(namespace, name string, annotations map[string]string) *unstructured.Unstructured {
	container := []any{map[string]any{"name": "c", "image": "example.invalid/trainer"}}
	w := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"replicatedJobs": []any{
			map[string]any{"name": "workers", "replicas": int64(2), "template": map[string]any{"spec": map[string]any{
				"parallelism": int64(2), "template": map[string]any{"spec": map[string]any{
					"containers": container, "nodeSelector": map[string]any{"pool": "gpu"},
				}},
			}}},
			map[string]any{"name": "coordinator", "replicas": int64(1), "template": map[string]any{"spec": map[string]any{
				"template": map[string]any{"spec": map[string]any{"containers": container, "affinity": map[string]any{"nodeAffinity": map[string]any{
					"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{"nodeSelectorTerms": []any{
						map[string]any{"matchExpressions": []any{map[string]any{"key": "zone", "operator": "In", "values": []any{"a"}}}},
						map[string]any{},
					}},
					"preferredDuringSchedulingIgnoredDuringExecution": []any{map[string]any{"weight": int64(1),
						"preference": map[string]any{"matchExpressions": []any{map[string]any{"key": "fast", "operator": "Exists"}}}}},
				}}}},
			}}},
		}},
	}}
	w.SetGroupVersionKind(enrollment.JobSetKind)
	w.SetNamespace(namespace)
	w.SetName(name)
	w.SetLabels(map[string]string{enrollment.EnabledLabel: "true"})
	if annotations != nil {
		w.SetAnnotations(annotations)
	}
	return w
}

// pyTorchJob returns an opted-in PyTorchJob; an empty name uses generateName.
func pyTorchJob(namespace, name string, annotations map[string]string) *unstructured.Unstructured {
	replica := func(count int64) map[string]any {
		return map[string]any{"replicas": count, "template": map[string]any{"spec": map[string]any{
			"containers": []any{map[string]any{"name": "pytorch", "image": "example.invalid/trainer"}},
		}}}
	}
	w := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"pytorchReplicaSpecs": map[string]any{"Master": replica(1), "Worker": replica(2)}},
	}}
	w.SetGroupVersionKind(enrollment.PyTorchJobKind)
	w.SetNamespace(namespace)
	if name == "" {
		w.SetGenerateName("generated-")
	} else {
		w.SetName(name)
	}
	w.SetLabels(map[string]string{enrollment.EnabledLabel: "true"})
	w.SetAnnotations(annotations)
	return w
}

func replicatedJobTemplate(t *testing.T, w *unstructured.Unstructured, index int) map[string]any {
	t.Helper()
	jobs, _, err := unstructured.NestedSlice(w.Object, "spec", "replicatedJobs")
	if err != nil || index >= len(jobs) {
		t.Fatalf("replicatedJobs[%d]: %v", index, err)
	}
	template, _, err := unstructured.NestedMap(jobs[index].(map[string]any), "template", "spec", "template")
	if err != nil {
		t.Fatal(err)
	}
	return template
}
