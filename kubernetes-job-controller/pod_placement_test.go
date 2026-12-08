// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

func TestJobSetPodPlacementHandlesEitherInformerOrder(t *testing.T) {
	workload := object(jobSetKind.GroupVersion().String(), jobSetKind.Kind, "training", "root", firstJobID)
	parent := object("batch/v1", "Job", "worker", "batch", "")
	addOwner(parent, workload)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: parent.GetNamespace(), UID: "worker", Labels: map[string]string{jobIDLabel: firstJobID},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", UID: parent.GetUID(), Controller: new(true)},
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-z"},
	}
	earlier := pod.DeepCopy()
	earlier.UID, earlier.Spec.NodeName = "other-worker", "node-a"

	index := newPodPlacementIndex(jobSetKind)
	index.updatePod(nil, pod)
	if got := index.execution(workload, firstJobID, 0).nodes; len(got) != 0 {
		t.Fatalf("placed Pod without a verified parent: %v", got)
	}
	index.updateJob(nil, parent)
	index.updatePod(nil, earlier)
	if got := index.execution(workload, firstJobID, 0).nodes; !slices.Equal(got, []string{"node-a", "node-z"}) {
		t.Fatalf("nodes after both informer streams are ready: %v", got)
	}
	index.updateJob(parent, nil)
	replacement := parent.DeepCopy()
	replacement.SetUID("replacement-batch-uid")
	index.updateJob(nil, replacement)
	if got := index.execution(workload, firstJobID, 0).nodes; len(got) != 0 {
		t.Fatalf("a replacement parent must not inherit stale Pod placements: %v", got)
	}
}

// A Pod whose child Job has no usable execution label is reported in the same
// snapshot as the execution's nodes. Its later classification cannot make an
// earlier node set, which lacked it, look complete.
func TestExecutionSnapshotReportsUnclassifiedPods(t *testing.T) {
	workload := object(jobSetKind.GroupVersion().String(), jobSetKind.Kind, "training", "root", firstJobID)
	parent := object("batch/v1", "Job", "worker", "batch", "")
	addOwner(parent, workload)
	unlabeled := parent.DeepCopy()
	unlabeled.SetLabels(nil)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: parent.GetNamespace(), UID: "worker", Labels: map[string]string{jobIDLabel: firstJobID},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", UID: parent.GetUID(), Controller: new(true)},
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-z"},
	}

	index := newPodPlacementIndex(jobSetKind)
	index.updateJob(nil, unlabeled)
	index.updatePod(nil, pod)
	if got := index.execution(workload, firstJobID, 0); !got.unclassified || len(got.nodes) != 0 {
		t.Fatalf("an unclassified Pod must be reported with the nodes it is missing from: %+v", got)
	}
	index.updateJob(unlabeled, parent)
	if got := index.execution(workload, firstJobID, 0); got.unclassified || !slices.Equal(got.nodes, []string{"node-z"}) {
		t.Fatalf("a classified Pod contributes its node: %+v", got)
	}
}

// A JobSet execution starts at the earliest sandbox readiness of any Pod
// attributed to it, whichever informer reports first and whether or not the Pod
// still exists. A Pod is attributed only once its child Job's generation is
// known, and the evidence is released with the workload's last Pod and Job.
func TestJobSetExecutionStartFollowsChildClassification(t *testing.T) {
	workload := object(jobSetKind.GroupVersion().String(), jobSetKind.Kind, "training", "root", firstJobID)
	current := object("batch/v1", "Job", "current", "current-batch", "")
	addOwner(current, workload)
	unknown := object("batch/v1", "Job", "unknown", "unknown-batch", "")
	addOwner(unknown, workload)
	unknown.SetLabels(nil)
	classified := unknown.DeepCopy()
	classified.SetLabels(map[string]string{jobSetRestartLabel: "1"})
	pod := func(name string, parent *unstructured.Unstructured, at time.Time) *corev1.Pod {
		return sandboxReady(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: parent.GetNamespace(), Name: name, UID: types.UID(name), Labels: map[string]string{jobIDLabel: firstJobID},
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "batch/v1", Kind: "Job", UID: parent.GetUID(), Controller: new(true)},
				},
			},
			Spec: corev1.PodSpec{NodeName: "node-" + name},
		}, at)
	}
	start := func(index *podPlacementIndex, attempt int32) time.Time {
		return index.execution(workload, firstJobID, attempt).start
	}

	index := newPodPlacementIndex(jobSetKind)
	index.updateWorkload(nil, workload)
	early := pod("early", current, minute(10))
	index.updatePod(nil, early)
	index.updateJob(nil, current)
	index.updatePod(early, nil)
	later := pod("later", current, minute(20))
	index.updatePod(nil, later)
	if got := start(index, 0); !got.Equal(minute(10)) {
		t.Fatalf("a Pod seen before its child Job must keep its start after removal: %v", got)
	}

	index.updateJob(nil, unknown)
	gone := pod("gone", unknown, minute(1))
	index.updatePod(nil, gone)
	index.updatePod(gone, nil)
	retried := pod("retried", unknown, minute(5))
	index.updatePod(nil, retried)
	if got0, got1 := start(index, 0), start(index, 1); !got0.Equal(minute(10)) || !got1.IsZero() {
		t.Fatalf("a Pod of an unknown generation must not contribute a start: %v %v", got0, got1)
	}
	index.updateJob(unknown, classified)
	if got0, got1 := start(index, 0), start(index, 1); !got0.Equal(minute(10)) || !got1.Equal(minute(5)) {
		t.Fatalf("classification attributes only Pods it can still see: %v %v", got0, got1)
	}

	clock := &manualClock{now: minute(60)}
	index.now = clock.Now
	index.updateWorkload(workload, nil)
	index.updatePod(later, nil)
	index.updatePod(retried, nil)
	index.updateJob(current, nil)
	clock.advance(2 * releaseGrace)
	index.updatePod(nil, nil)
	if len(index.starts) == 0 {
		t.Fatal("a remaining child Job keeps the workload's evidence")
	}
	index.updateJob(classified, nil)
	if len(index.starts) == 0 {
		t.Fatal("released evidence is kept for the grace period")
	}
	clock.advance(releaseGrace)
	index.updatePod(nil, nil)
	if len(index.starts) != 0 || len(index.refs) != 0 || len(index.expiring) != 0 {
		t.Fatalf("evidence must expire after the workload's last Pod and Job: %v %v", index.starts, index.refs)
	}
}

// The Pod and workload informers are independent, so a Pod can report
// readiness and be removed before its workload is delivered. The start is kept
// for the grace period and then belongs to the workload; a start nobody claims
// expires.
func TestPodStartBeforeWorkloadEventIsKeptForTheGracePeriod(t *testing.T) {
	workload := object("kubeflow.org/v1", "PyTorchJob", "training", "root", firstJobID)
	other := object("kubeflow.org/v1", "PyTorchJob", "other", "other-root", firstJobID)
	pod := func(name string, owner *unstructured.Unstructured, at time.Time) *corev1.Pod {
		return sandboxReady(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: owner.GetNamespace(), Name: name, UID: types.UID(name), Labels: map[string]string{jobIDLabel: firstJobID},
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "kubeflow.org/v1", Kind: "PyTorchJob", UID: owner.GetUID(), Controller: new(true)},
				},
			},
			Spec: corev1.PodSpec{NodeName: "node-" + name},
		}, at)
	}
	clock := &manualClock{now: minute(0)}
	index := newPodPlacementIndex(pyTorchJobKind)
	index.now = clock.Now

	early, stray := pod("early", workload, minute(10)), pod("stray", other, minute(1))
	for _, p := range []*corev1.Pod{early, stray} {
		index.updatePod(nil, p)
		index.updatePod(p, nil)
	}
	clock.advance(releaseGrace / 2)
	index.updateWorkload(nil, workload)
	index.updatePod(nil, pod("later", workload, minute(20)))
	if got := index.execution(workload, firstJobID, 0).start; !got.Equal(minute(10)) {
		t.Fatalf("a start reported before the workload event must be kept: %v", got)
	}
	clock.advance(releaseGrace)
	index.updatePod(nil, nil)
	if got := index.execution(other, firstJobID, 0).start; !got.IsZero() {
		t.Fatalf("an unclaimed start must expire: %v", got)
	}
	if got := index.execution(workload, firstJobID, 0).start; !got.Equal(minute(10)) {
		t.Fatalf("a present workload keeps its start: %v", got)
	}
}
