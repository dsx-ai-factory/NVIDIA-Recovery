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
	// deletedJob holds this Pod's last verified attribution after the child
	// Job is deleted. It applies only to timing, while the owner is unchanged.
	deletedJob jobSetChild
}

type jobSetChild struct {
	uid     types.UID
	attempt int32
}

type membershipChanges map[podPlacementKey]struct{}

// podPlacementIndex consumes ordered events within each informer. The mutex
// serializes the independent Pod, Job, and workload streams and lets reconcile
// take a consistent snapshot. Pending child placements survive either arrival
// order.
//
// Node membership follows live Pods, but the earliest sandbox-ready time of an
// execution does not: a Pod can report it and disappear before any reconcile
// publishes it. starts therefore keeps one minimum per exact execution. It is
// recorded only once a Pod is classified to that execution, so a Pod of an
// unknown generation contributes nothing, and a Pod that disappears before
// its child Job is ever observed leaves no attributable evidence. An owner's
// starts live while its workload is in the informer, the index still holds a
// classified Pod or child Job for it, or the reconciler pins it because it
// tracks one of the workload's attempts. Pins let a closure that runs after
// every event of a deleted workload still read the starts. Once none of these
// holds, the starts expire after releaseGrace, which covers a workload
// informer that has not yet delivered a workload whose Pods it already saw.
// Expiry is checked on later index events, so released evidence is bounded
// by recent activity rather than accumulating.
type podPlacementIndex struct {
	mu       sync.Mutex
	kind     schema.GroupVersionKind
	nodes    map[podPlacementKey]map[string]int
	jobs     map[ownerKey]jobSetChild
	members  map[podPlacementKey]map[types.UID]podPlacement
	pods     map[types.UID]podPlacement
	children map[ownerKey]map[types.UID]struct{}
	// starts holds the earliest sandbox-ready time of each exact execution,
	// grouped by workload so an owner's evidence is released together.
	starts map[ownerKey]map[podPlacementKey]time.Time
	// refs counts the classified member Pods and child Jobs naming a workload.
	refs map[ownerKey]int
	// workloads holds the workload UIDs present in the enrolled informer.
	workloads map[ownerKey]struct{}
	// pinned holds owners with an attempt tracked by the reconciler.
	pinned map[ownerKey]struct{}
	// released lists owners that lost their last evidence during the current
	// event. They are checked when the event ends, because one event can
	// release and re-add the same owner, as when a Pod moves between nodes.
	released []ownerKey
	// expiring holds when the starts of each unretained owner are dropped.
	expiring map[ownerKey]time.Time
	// now is the expiry clock; nil uses time.Now.
	now func() time.Time
}

// releaseGrace is how long an owner's starts outlive its last retention.
const releaseGrace = time.Minute

func newPodPlacementIndex(kind schema.GroupVersionKind) *podPlacementIndex {
	return &podPlacementIndex{
		kind: kind, nodes: make(map[podPlacementKey]map[string]int),
		jobs: make(map[ownerKey]jobSetChild), members: make(map[podPlacementKey]map[types.UID]podPlacement), pods: make(map[types.UID]podPlacement),
		children: make(map[ownerKey]map[types.UID]struct{}), starts: make(map[ownerKey]map[podPlacementKey]time.Time),
		refs: make(map[ownerKey]int), workloads: make(map[ownerKey]struct{}),
		pinned: make(map[ownerKey]struct{}), expiring: make(map[ownerKey]time.Time),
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
	childJob := p.kind == jobSetKind
	// Only the child Job identifies a Pod's JobSet restart generation.
	switch {
	case childJob && (owner.Kind != batchJobKind.Kind || owner.APIVersion != batchJobKind.GroupVersion().String()):
		return podPlacement{}
	case !childJob && !ownerOfKind(owner, p.kind):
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
	p.prune()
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
		after.deletedJob = before.deletedJob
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
		if job.uid == "" && pod.deletedJob.uid != "" {
			// The Job deletion already removed this Pod's live membership.
			// A later Pod update can still supply timing to its old execution.
			key.uid, key.attempt = pod.deletedJob.uid, pod.deletedJob.attempt
			if delta > 0 && p.retainStart(key, pod.start) {
				if *changes == nil {
					*changes = make(membershipChanges)
				}
				(*changes)[key] = struct{}{}
			}
			return
		}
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
		p.setJob(before, jobSetChild{}, current == nil, &changes)
	}
	p.setJob(after, root, false, &changes)
	p.prune()
	return changes
}

// updateWorkload records whether a workload UID is present in the enrolled
// informer. A present workload keeps its retained starts through gaps in its
// Pod and child Job evidence, such as a lone worker being replaced.
func (p *podPlacementIndex) updateWorkload(old, current client.Object) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if old != nil && (current == nil || old.GetUID() != current.GetUID()) {
		owner := ownerKey{old.GetNamespace(), old.GetUID()}
		delete(p.workloads, owner)
		p.released = append(p.released, owner)
	}
	if current != nil {
		p.workloads[ownerKey{current.GetNamespace(), current.GetUID()}] = struct{}{}
	}
	p.prune()
}

// reference adjusts the evidence count of a workload and notes when it
// reaches zero.
func (p *podPlacementIndex) reference(owner ownerKey, delta int) {
	if owner.uid == "" {
		return
	}
	count := p.refs[owner] + delta
	if count > 0 {
		p.refs[owner] = count
		return
	}
	delete(p.refs, owner)
	p.released = append(p.released, owner)
}

// retains reports whether an owner's starts are still held.
func (p *podPlacementIndex) retains(owner ownerKey) bool {
	_, present := p.workloads[owner]
	_, pinned := p.pinned[owner]
	return present || pinned || p.refs[owner] > 0
}

// prune schedules expiry for the starts of owners released during this event
// that are no longer retained, and drops starts whose expiry has passed.
func (p *podPlacementIndex) prune() {
	now := time.Now()
	if p.now != nil {
		now = p.now()
	}
	for _, owner := range p.released {
		if _, scheduled := p.expiring[owner]; !scheduled && p.starts[owner] != nil && !p.retains(owner) {
			p.expiring[owner] = now.Add(releaseGrace)
		}
	}
	p.released = p.released[:0]
	for owner, deadline := range p.expiring {
		switch {
		case p.retains(owner):
			delete(p.expiring, owner)
		case !now.Before(deadline):
			delete(p.starts, owner)
			delete(p.expiring, owner)
		}
	}
}

// pin retains a workload's starts while the reconciler tracks one of its
// attempts, so its closure can still read them after the workload's last
// event.
func (p *podPlacementIndex) pin(namespace string, uid types.UID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pinned[ownerKey{namespace, uid}] = struct{}{}
}

// unpin ends the reconciler's retention of a workload's starts.
func (p *podPlacementIndex) unpin(namespace string, uid types.UID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	owner := ownerKey{namespace, uid}
	delete(p.pinned, owner)
	p.released = append(p.released, owner)
	p.prune()
}

// retainedStart returns the earliest start retained for an exact execution,
// whether or not its workload or Pods still exist.
func (p *podPlacementIndex) retainedStart(namespace string, uid types.UID, id string, attempt int32) time.Time {
	owner := ownerKey{namespace, uid}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.starts[owner][podPlacementKey{owner, id, attempt}]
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

func (p *podPlacementIndex) setJob(job ownerKey, root jobSetChild, deleted bool, changes *membershipChanges) {
	previous := p.jobs[job]
	if previous == root {
		return
	}
	if root.uid == "" {
		delete(p.jobs, job)
	} else {
		p.jobs[job] = root
	}
	// The Job's own reference to its new owner is taken before its Pods move
	// and the one to its previous owner is dropped after, so a reclassified
	// child never leaves either owner briefly without evidence.
	p.reference(ownerKey{job.namespace, root.uid}, 1)
	for uid := range p.children[job] {
		pod := p.pods[uid]
		key := pod.podPlacementKey
		key.uid, key.attempt = previous.uid, previous.attempt
		p.adjust(key, uid, pod, -1, changes)
		pod.deletedJob = jobSetChild{}
		if deleted && previous.uid != "" && previous.attempt != unknownAttempt {
			pod.deletedJob = previous
		}
		p.pods[uid] = pod
		key.uid, key.attempt = root.uid, root.attempt
		p.adjust(key, uid, pod, 1, changes)
	}
	p.reference(ownerKey{job.namespace, previous.uid}, -1)
}

func (p *podPlacementIndex) adjust(key podPlacementKey, uid types.UID, pod podPlacement, delta int, changes *membershipChanges) {
	if key.uid == "" {
		return
	}
	members := p.members[key]
	_, member := members[uid]
	if delta > 0 {
		if members == nil {
			members = make(map[types.UID]podPlacement)
			p.members[key] = members
		}
		members[uid] = pod
		if !member {
			p.reference(key.ownerKey, 1)
		}
		p.retainStart(key, pod.start)
	} else {
		delete(members, uid)
		if len(members) == 0 {
			delete(p.members, key)
		}
		if member {
			p.reference(key.ownerKey, -1)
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

// retainStart records a classified Pod's sandbox-ready time as evidence of
// its exact execution and reports whether the minimum advanced. A Pod of an
// unknown generation is not attributed.
func (p *podPlacementIndex) retainStart(key podPlacementKey, start time.Time) bool {
	if start.IsZero() || key.attempt == unknownAttempt {
		return false
	}
	starts := p.starts[key.ownerKey]
	minimum := starts[key]
	if !minimum.IsZero() && !start.Before(minimum) {
		return false
	}
	if starts == nil {
		starts = make(map[podPlacementKey]time.Time)
		p.starts[key.ownerKey] = starts
	}
	starts[key] = start
	return true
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
// execution. Unclassified children do not contribute nodes or timestamps. The
// start is the earliest one retained for the execution, including from Pods
// that have since been removed.
func (p *podPlacementIndex) execution(workload client.Object, id string, attempt int32) executionPlacement {
	key := podPlacementKey{ownerKey{workload.GetNamespace(), workload.GetUID()}, id, attempt}
	unknown := podPlacementKey{key.ownerKey, id, unknownAttempt}
	p.mu.Lock()
	defer p.mu.Unlock()

	result := executionPlacement{unclassified: len(p.members[unknown]) != 0, start: p.starts[key.ownerKey][key]}
	for node := range p.nodes[key] {
		result.nodes = append(result.nodes, node)
	}
	slices.Sort(result.nodes)
	for _, pod := range p.members[key] {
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
