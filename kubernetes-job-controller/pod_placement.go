// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type ownerKey struct {
	namespace string
	uid       types.UID
}

type podPlacementKey struct {
	ownerKey
	id      string
	attempt int32
}

type podPlacement struct {
	podPlacementKey
	node     string
	start    time.Time
	running  bool
	childJob bool
}

type jobSetChild struct {
	uid     types.UID
	attempt int32
}

type membershipChanges map[podPlacementKey]struct{}

// podPlacementIndex consumes ordered events within each informer. The mutex
// serializes the independent Pod and Job streams and lets reconcile take a
// consistent snapshot. Pending child placements survive either arrival order.
type podPlacementIndex struct {
	mu       sync.Mutex
	kind     schema.GroupVersionKind
	nodes    map[podPlacementKey]map[string]int
	jobs     map[ownerKey]jobSetChild
	members  map[podPlacementKey]map[types.UID]podPlacement
	pods     map[types.UID]podPlacement
	children map[ownerKey]map[types.UID]struct{}
}

func newPodPlacementIndex(kind schema.GroupVersionKind) *podPlacementIndex {
	return &podPlacementIndex{
		kind: kind, nodes: make(map[podPlacementKey]map[string]int),
		jobs: make(map[ownerKey]jobSetChild), members: make(map[podPlacementKey]map[types.UID]podPlacement), pods: make(map[types.UID]podPlacement),
		children: make(map[ownerKey]map[types.UID]struct{}),
	}
}

func (p *podPlacementIndex) placementForPod(obj client.Object) podPlacement {
	if obj == nil {
		return podPlacement{}
	}
	pod := obj.(*corev1.Pod)
	owner := metav1.GetControllerOfNoCopy(pod)
	if owner == nil || owner.UID == "" || pod.Spec.NodeName == "" || pod.Labels[jobIDLabel] == "" {
		return podPlacement{}
	}
	childJob := p.kind == jobSetKind && owner.Kind == batchJobKind.Kind && owner.APIVersion == batchJobKind.GroupVersion().String()
	if !childJob && !ownerOfKind(owner, p.kind) {
		return podPlacement{}
	}
	return podPlacement{
		podPlacementKey: podPlacementKey{ownerKey{pod.Namespace, owner.UID}, pod.Labels[jobIDLabel], 0},
		node:            pod.Spec.NodeName, start: podSandboxReadyTime(pod),
		running: pod.Status.Phase == corev1.PodRunning && pod.DeletionTimestamp == nil, childJob: childJob,
	}
}

func (p *podPlacementIndex) updatePod(old, current client.Object) membershipChanges {
	after := p.placementForPod(current)
	uid := objectUID(current)
	p.mu.Lock()
	defer p.mu.Unlock()
	var changes membershipChanges
	if previousUID := objectUID(old); previousUID != uid {
		p.setPod(previousUID, podPlacement{}, &changes)
	}
	p.setPod(uid, after, &changes)
	return changes
}

func objectUID(obj client.Object) types.UID {
	if obj == nil {
		return ""
	}
	return obj.GetUID()
}

func (p *podPlacementIndex) setPod(uid types.UID, after podPlacement, changes *membershipChanges) {
	before := p.pods[uid]
	if before.podPlacementKey == after.podPlacementKey {
		after.start = earlierTime(after.start, before.start)
	}
	if before == after {
		return
	}
	if before.node != "" {
		p.changePod(before, uid, -1, changes)
		delete(p.pods, uid)
	}
	if after.node != "" {
		p.pods[uid] = after
		p.changePod(after, uid, 1, changes)
	}
}

func (p *podPlacementIndex) changePod(pod podPlacement, uid types.UID, delta int, changes *membershipChanges) {
	key := pod.podPlacementKey
	if pod.childJob {
		children := p.children[key.ownerKey]
		if delta > 0 {
			if children == nil {
				children = make(map[types.UID]struct{})
				p.children[key.ownerKey] = children
			}
			children[uid] = struct{}{}
		} else {
			delete(children, uid)
			if len(children) == 0 {
				delete(p.children, key.ownerKey)
			}
		}
		job := p.jobs[key.ownerKey]
		key.uid, key.attempt = job.uid, job.attempt
	}
	p.adjust(key, uid, pod, delta, changes)
}

// Job owner changes revisit only that Job's tracked children. Ordinary Job
// resource-version and status updates return without touching the index.
func (p *podPlacementIndex) updateJob(old, current client.Object) membershipChanges {
	before, _ := jobSetOwner(old)
	after, root := jobSetOwner(current)
	p.mu.Lock()
	defer p.mu.Unlock()
	var changes membershipChanges
	if before != after {
		p.setJob(before, jobSetChild{}, &changes)
	}
	p.setJob(after, root, &changes)
	return changes
}

func jobSetOwner(obj client.Object) (ownerKey, jobSetChild) {
	if obj == nil {
		return ownerKey{}, jobSetChild{}
	}
	key := ownerKey{obj.GetNamespace(), obj.GetUID()}
	owner := metav1.GetControllerOfNoCopy(obj)
	if !ownerOfKind(owner, jobSetKind) {
		return key, jobSetChild{}
	}
	return key, jobSetChild{uid: owner.UID, attempt: jobSetChildAttempt(obj.GetLabels()[jobSetRestartLabel])}
}

func (p *podPlacementIndex) setJob(job ownerKey, root jobSetChild, changes *membershipChanges) {
	previous := p.jobs[job]
	if previous == root {
		return
	}
	if root.uid == "" {
		delete(p.jobs, job)
	} else {
		p.jobs[job] = root
	}
	for uid := range p.children[job] {
		pod := p.pods[uid]
		key := pod.podPlacementKey
		key.uid, key.attempt = previous.uid, previous.attempt
		p.adjust(key, uid, pod, -1, changes)
		key.uid, key.attempt = root.uid, root.attempt
		p.adjust(key, uid, pod, 1, changes)
	}
}

func (p *podPlacementIndex) adjust(key podPlacementKey, uid types.UID, pod podPlacement, delta int, changes *membershipChanges) {
	if key.uid == "" {
		return
	}
	members := p.members[key]
	if delta > 0 {
		if members == nil {
			members = make(map[types.UID]podPlacement)
			p.members[key] = members
		}
		members[uid] = pod
	} else {
		delete(members, uid)
		if len(members) == 0 {
			delete(p.members, key)
		}
	}

	node := pod.node
	counts := p.nodes[key]
	previous := counts[node]
	current := previous + delta
	switch {
	case previous == 0 && current > 0:
		if counts == nil {
			counts = make(map[string]int)
			p.nodes[key] = counts
		}
		counts[node] = current
	case previous > 0 && current == 0:
		delete(counts, node)
		if len(counts) == 0 {
			delete(p.nodes, key)
		}
	case current > 0:
		counts[node] = current
	default:
		return
	}
	if previous == 0 || current == 0 || !pod.start.IsZero() || pod.running {
		if *changes == nil {
			*changes = make(membershipChanges)
		}
		(*changes)[key] = struct{}{}
	}
}

type executionPlacement struct {
	nodes   []string
	start   time.Time
	running bool
	// unclassified reports, in the same snapshot as nodes, a currently owned
	// Pod without a usable child Job execution. Such a Pod may belong to this
	// execution, so dropping a node based on nodes alone would be unsafe.
	unclassified bool
}

// execution collects only evidence tied to the exact workload UID and native
// execution. Unclassified children do not contribute nodes or timestamps.
func (p *podPlacementIndex) execution(workload client.Object, id string, attempt int32) executionPlacement {
	key := podPlacementKey{ownerKey{workload.GetNamespace(), workload.GetUID()}, id, attempt}
	unknown := podPlacementKey{key.ownerKey, id, unknownAttempt}
	p.mu.Lock()
	defer p.mu.Unlock()

	result := executionPlacement{unclassified: len(p.members[unknown]) != 0}
	for node := range p.nodes[key] {
		result.nodes = append(result.nodes, node)
	}
	slices.Sort(result.nodes)
	for _, pod := range p.members[key] {
		result.start = earlierTime(result.start, pod.start)
		result.running = result.running || pod.running
	}
	return result
}

// hasUnclassified reports that removing a known node would be unsafe because
// a currently owned Pod has no usable child Job generation.
func (p *podPlacementIndex) hasUnclassified(workload client.Object, id string) bool {
	key := podPlacementKey{ownerKey{workload.GetNamespace(), workload.GetUID()}, id, unknownAttempt}
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.members[key]) != 0
}
