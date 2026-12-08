// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"slices"
	"testing"
	"time"

	pb "github.com/dsx-ai-factory/nvidia-recovery/api-gateway/gen/go/heimdall/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

// minute returns a fixed test timestamp offset by m minutes.
func minute(m int) time.Time {
	return time.Date(2026, 11, 20, 15, 0, 0, 0, time.UTC).Add(time.Duration(m) * time.Minute)
}

// sandboxReady returns a copy of pod whose sandbox became ready at at.
func sandboxReady(pod *corev1.Pod, at time.Time) *corev1.Pod {
	ready := pod.DeepCopy()
	ready.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodReadyToStartContainers, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at),
	}}
	return ready
}

// readyWorker places another worker on node whose sandbox became ready at at.
func (f *pyTorchFixture) readyWorker(t *testing.T, node string, at time.Time) *corev1.Pod {
	t.Helper()
	pod := f.pod.DeepCopy()
	pod.Name, pod.UID, pod.Spec.NodeName = "worker-"+node, types.UID("uid-"+node), node
	pod = sandboxReady(pod, at)
	f.pods.Create(t.Context(), event.CreateEvent{Object: pod}, f.queue)
	return pod
}

// readyFixtureWorker marks the fixture's own worker ready at at.
func (f *pyTorchFixture) readyFixtureWorker(t *testing.T, at time.Time) *corev1.Pod {
	t.Helper()
	ready := sandboxReady(f.pod, at)
	f.pods.Update(t.Context(), event.UpdateEvent{ObjectOld: f.pod, ObjectNew: ready}, f.queue)
	return ready
}

// complete records the PyTorchJob's native completion time.
func (f *pyTorchFixture) complete(t *testing.T, at time.Time) {
	t.Helper()
	f.update(t, func(w *unstructured.Unstructured) {
		if err := unstructured.SetNestedField(w.Object, at.Format(time.RFC3339), "status", "completionTime"); err != nil {
			t.Fatal(err)
		}
	})
}

func (f *pyTorchFixture) workload(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	workload := workloadObject(pyTorchJobKind)
	if err := f.kube.Get(t.Context(), f.request.NamespacedName, workload); err != nil {
		t.Fatal(err)
	}
	return workload
}

// window returns the execution timestamps carried by scheduler metadata.
func window(metadata *structpb.Struct) (start, end time.Time) {
	fields := metadata.GetFields()
	return parseExecutionTime(fields[kubernetesStartTime].GetStringValue()), parseExecutionTime(fields[kubernetesEndTime].GetStringValue())
}

// A worker can report sandbox readiness and be removed before any reconcile
// publishes it. The attempt still starts at that earliest observed time rather
// than at its replacement's, and the evidence is released with the deleted
// workload's last worker.
func TestEarliestStartSurvivesWorkerRemovalBeforePublication(t *testing.T) {
	f := newPyTorchFixture(t, "Created")
	first := f.readyFixtureWorker(t, minute(10))
	f.pods.Delete(t.Context(), event.DeleteEvent{Object: first}, f.queue)
	replacement := f.readyWorker(t, "node-b", minute(20))

	reconcileWorkload(t, f.r, f.request)
	published := requireWrite(t, f.gateway)
	if start, _ := window(published.GetSchedulerMetadata()); !start.Equal(minute(10)) ||
		!slices.Equal(published.GetAllocatedNodes(), []string{"node-b"}) {
		t.Fatalf("the earliest readiness must survive its Pod while nodes follow live Pods: start %v, %v", start, published)
	}

	clock := &manualClock{now: minute(60)}
	f.r.podPlacement.now = clock.Now
	f.deleteWorkload(t)
	f.pods.Delete(t.Context(), event.DeleteEvent{Object: replacement}, f.queue)
	clock.advance(2 * releaseGrace)
	f.pods.Create(t.Context(), event.CreateEvent{Object: &corev1.Pod{}}, f.queue)
	if len(f.r.podPlacement.starts) != 1 {
		t.Fatal("a tracked attempt keeps its execution's evidence until closure")
	}
	reconcileWorkload(t, f.r, f.request)
	if closed := requireWrite(t, f.gateway); closed.GetState() != pb.JobStatus_JOB_STATUS_DELETED || len(f.r.tracked) != 0 {
		t.Fatalf("verified deletion must close the attempt: %v", closed)
	}
	clock.advance(2 * releaseGrace)
	f.pods.Create(t.Context(), event.CreateEvent{Object: &corev1.Pod{}}, f.queue)
	if len(f.r.podPlacement.starts) != 0 {
		t.Fatalf("evidence must expire after closure and the workload's last worker: %v", f.r.podPlacement.starts)
	}
}

// deleteWorkload removes the fixture's workload, which has no finalizer, and
// delivers its informer delete event.
func (f *pyTorchFixture) deleteWorkload(t *testing.T) {
	t.Helper()
	workload := f.workload(t)
	if err := f.kube.Delete(t.Context(), workload); err != nil {
		t.Fatal(err)
	}
	f.workloads.Delete(t.Context(), event.DeleteEvent{Object: workload}, f.queue)
}

// A terminal write is resent unchanged until acknowledged, but timing seen
// meanwhile is not dropped: an earlier worker readiness and a late native end
// are held and written as an enrichment of the same outcome once the original
// write is acknowledged, whether the workload still exists or was deleted.
func TestTimingObservedDuringPendingTerminalWriteIsPublishedAfterAcknowledgment(t *testing.T) {
	for _, tc := range []struct {
		name    string
		deleted bool
	}{
		{name: "workload still exists"},
		{name: "workload is deleted before acknowledgment", deleted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPyTorchFixture(t, "Failed", "test/hold")
			f.readyFixtureWorker(t, minute(10))
			f.gateway.delayNext()
			if _, err := f.r.Reconcile(t.Context(), f.request); err == nil || isTerminalReconcileError(err) {
				t.Fatalf("an unacknowledged terminal write must be retried by the queue: %v", err)
			}
			original := proto.Clone(f.attempt(t).closure).(*pb.CreateOrUpdateJobRequest)
			if start, end := window(original.GetSchedulerMetadata()); !start.Equal(minute(10)) || !end.IsZero() {
				t.Fatalf("unexpected first terminal observation: %v", original)
			}

			// A later reconcile sees more timing while the retry fails before
			// committing. The worker carrying the earlier readiness then leaves.
			early := f.readyWorker(t, "node-b", minute(5))
			f.complete(t, minute(30))
			f.gateway.failNext(codes.Unavailable, false)
			if _, err := f.r.Reconcile(t.Context(), f.request); err == nil || isTerminalReconcileError(err) {
				t.Fatalf("a failed retry must return to the queue: %v", err)
			}
			noWrites(t, f.gateway)
			f.pods.Delete(t.Context(), event.DeleteEvent{Object: early}, f.queue)
			if tc.deleted {
				f.markDeleting(t)
				f.update(t, func(w *unstructured.Unstructured) { w.SetFinalizers(nil) })
			}

			reconcileWorkload(t, f.r, f.request)
			if resent := requireWrite(t, f.gateway); !proto.Equal(resent, original) {
				t.Fatalf("the pending terminal write must be replayed unchanged: %v", resent)
			}
			enrichment := requireWrite(t, f.gateway)
			if start, end := window(enrichment.GetSchedulerMetadata()); enrichment.GetState() != pb.JobStatus_JOB_STATUS_FAILED ||
				!start.Equal(minute(5)) || !end.Equal(minute(30)) ||
				!slices.Equal(enrichment.GetAllocatedNodes(), original.GetAllocatedNodes()) {
				t.Fatalf("held timing must enrich the same outcome and node snapshot: %v", enrichment)
			}
			noWrites(t, f.gateway)
			row := f.gateway.row(original.GetHeimdallJobId())
			if start, end := window(row.GetSchedulerMetadata()); row.GetState() != pb.JobStatus_JOB_STATUS_FAILED ||
				!start.Equal(minute(5)) || !end.Equal(minute(30)) {
				t.Fatalf("the backend must hold the outcome with the held timing: %v", row)
			}
			if tc.deleted {
				if len(f.r.tracked) != 0 {
					t.Fatal("an acknowledged enrichment of a deleted workload ends tracking")
				}
			} else if tracked := f.attempt(t); !tracked.confirmed || tracked.pending() {
				t.Fatalf("the enriched outcome must be confirmed: %+v", tracked)
			}
			f.gateway.commitDelayed()
			if late := f.gateway.row(original.GetHeimdallJobId()); !proto.Equal(late, row) {
				t.Fatalf("a late first write must not change the stored outcome or timing: %v", late)
			}
		})
	}
}

// An enrichment whose outcome is ambiguous is settled by an exact read. A row
// that already holds the same outcome is not enough: it must also hold the
// requested timestamp, or the enrichment is written again. A different stored
// outcome still fences the enrichment without a rewrite.
func TestAmbiguousEnrichmentIsAcknowledgedOnlyWithItsTimestamps(t *testing.T) {
	for _, tc := range []struct {
		name        string
		commit      bool
		beforeRead  func(*pb.Job)
		wantRewrite bool
		wantState   pb.JobStatus
		wantEnd     time.Time
	}{
		{
			name: "write fails before commit", wantRewrite: true,
			wantState: pb.JobStatus_JOB_STATUS_FAILED, wantEnd: minute(30),
		},
		{
			name: "reply is lost after commit", commit: true,
			wantState: pb.JobStatus_JOB_STATUS_FAILED, wantEnd: minute(30),
		},
		{
			name: "another outcome is stored", beforeRead: func(row *pb.Job) { row.State = pb.JobStatus_JOB_STATUS_COMPLETED },
			wantState: pb.JobStatus_JOB_STATUS_COMPLETED,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPyTorchFixture(t, "Failed")
			f.readyFixtureWorker(t, minute(10))
			reconcileWorkload(t, f.r, f.request)
			id := requireWrite(t, f.gateway).GetHeimdallJobId()

			f.complete(t, minute(30))
			f.gateway.failNext(codes.Unavailable, tc.commit)
			if _, err := f.r.Reconcile(t.Context(), f.request); err == nil || isTerminalReconcileError(err) {
				t.Fatalf("an ambiguous enrichment must be retried by the queue: %v", err)
			}
			drainWrites(f.gateway)
			if tc.beforeRead != nil {
				f.gateway.locked(func() { tc.beforeRead(f.gateway.rows[id]) })
			}

			reads := f.gateway.reads()
			reconcileWorkload(t, f.r, f.request)
			if f.gateway.reads() != reads+1 {
				t.Fatalf("the enrichment must be settled by one exact read, got %d", f.gateway.reads()-reads)
			}
			if tc.wantRewrite {
				if _, end := window(requireWrite(t, f.gateway).GetSchedulerMetadata()); !end.Equal(minute(30)) {
					t.Fatal("an unconfirmed enrichment must be written again with its end")
				}
			}
			noWrites(t, f.gateway)
			row := f.gateway.row(id)
			if start, end := window(row.GetSchedulerMetadata()); row.GetState() != tc.wantState ||
				!start.Equal(minute(10)) || !end.Equal(tc.wantEnd) {
				t.Fatalf("unexpected stored outcome and timing: %v", row)
			}
			if tracked := f.attempt(t); !tracked.confirmed || tracked.pending() {
				t.Fatalf("the enrichment must be acknowledged: %+v", tracked)
			}
			reconcileWorkload(t, f.r, f.request)
			noWrites(t, f.gateway)
		})
	}
}

// failAt sets a native Failed condition whose transition is at.
func (f *pyTorchFixture) failAt(t *testing.T, at time.Time) {
	t.Helper()
	f.update(t, func(w *unstructured.Unstructured) {
		w.Object["status"] = map[string]any{"conditions": []any{map[string]any{
			"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded",
			"lastTransitionTime": at.Format(time.RFC3339),
		}}}
	})
}

// Kubelet and workload controller clocks can disagree, so a native terminal
// time can precede a worker's sandbox readiness that was already established.
// The established start is kept and the conflicting end is neither stored nor
// remembered as published, so repeating the observation writes nothing and a
// later valid end of the same outcome is still recorded. The start may be one
// the controller published or one only the backend holds. Earlier readiness at
// 18 is still recorded although it also follows the reported end, whether it
// arrives with the end or after it.
func TestTerminalEndBeforeEstablishedStartKeepsTheStart(t *testing.T) {
	for _, tc := range []struct {
		name string
		// establish records start 20 for the open attempt.
		establish func(*testing.T, *pyTorchFixture)
		// wantSentStart expects the terminal write to carry the start.
		wantSentStart bool
		// readyWithEnd reports readiness at 18 together with the end.
		readyWithEnd bool
	}{
		{
			name:          "controller published the start",
			establish:     func(t *testing.T, f *pyTorchFixture) { f.readyFixtureWorker(t, minute(20)) },
			wantSentStart: true,
		},
		{
			name:         "earlier readiness arrives with the end",
			establish:    func(t *testing.T, f *pyTorchFixture) { f.readyFixtureWorker(t, minute(20)) },
			readyWithEnd: true,
		},
		{
			name: "only the backend holds the start",
			establish: func(t *testing.T, f *pyTorchFixture) {
				f.gateway.locked(func() {
					for _, row := range f.gateway.rows {
						row.SchedulerMetadata.Fields[kubernetesStartTime] = structpb.NewStringValue(minute(20).Format(time.RFC3339))
					}
				})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPyTorchFixture(t, "Created")
			reconcileWorkload(t, f.r, f.request)
			drainWrites(f.gateway)
			tc.establish(t, f)
			reconcileWorkload(t, f.r, f.request)
			drainWrites(f.gateway)

			if tc.readyWithEnd {
				f.readyWorker(t, "node-c", minute(18))
			}
			f.failAt(t, minute(15))
			reconcileWorkload(t, f.r, f.request)
			failed := requireWrite(t, f.gateway)
			wantStart, wantStored := time.Time{}, minute(20)
			switch {
			case tc.readyWithEnd:
				wantStart, wantStored = minute(18), minute(18)
			case tc.wantSentStart:
				wantStart = minute(20)
			}
			if start, end := window(failed.GetSchedulerMetadata()); failed.GetState() != pb.JobStatus_JOB_STATUS_FAILED ||
				(!wantStart.IsZero() && !end.IsZero()) || !start.Equal(wantStart) {
				t.Fatalf("an end before the established start must not be sent with it: %v", failed)
			}
			id := failed.GetHeimdallJobId()
			if start, end := window(f.gateway.row(id).GetSchedulerMetadata()); !start.Equal(wantStored) || !end.IsZero() {
				t.Fatalf("the stored window must keep the established start: %v %v", start, end)
			}
			reconcileWorkload(t, f.r, f.request)
			noWrites(t, f.gateway)

			if !tc.readyWithEnd {
				f.readyWorker(t, "node-c", minute(18))
				reconcileWorkload(t, f.r, f.request)
				if start, end := window(requireWrite(t, f.gateway).GetSchedulerMetadata()); !start.Equal(minute(18)) || !end.IsZero() {
					t.Fatalf("earlier readiness after an invalid end must be published: %v %v", start, end)
				}
			}

			f.complete(t, minute(25))
			reconcileWorkload(t, f.r, f.request)
			if _, end := window(requireWrite(t, f.gateway).GetSchedulerMetadata()); !end.Equal(minute(25)) {
				t.Fatal("a later valid end must be published")
			}
			if start, end := window(f.gateway.row(id).GetSchedulerMetadata()); !start.Equal(minute(18)) || !end.Equal(minute(25)) {
				t.Fatalf("the stored window must hold the established start and the valid end: %v %v", start, end)
			}
			noWrites(t, f.gateway)
		})
	}
}

// An end reported while a terminal write is pending can be invalid against
// the established start and later superseded by a valid one. The valid end
// replaces it across failed retries and is written after acknowledgment, even
// when the workload is deleted before any reconcile sees it again.
func TestHeldEndIsReplacedByALaterValidEnd(t *testing.T) {
	f := newPyTorchFixture(t, "Created")
	f.readyFixtureWorker(t, minute(20))
	reconcileWorkload(t, f.r, f.request)
	drainWrites(f.gateway)

	f.failAt(t, minute(15))
	f.gateway.delayNext()
	if _, err := f.r.Reconcile(t.Context(), f.request); err == nil {
		t.Fatal("an unacknowledged terminal write must be retried")
	}
	original := proto.Clone(f.attempt(t).closure).(*pb.CreateOrUpdateJobRequest)
	for _, change := range []func(){func() {}, func() { f.complete(t, minute(25)) }, func() {}} {
		change()
		f.gateway.failNext(codes.Unavailable, false)
		if _, err := f.r.Reconcile(t.Context(), f.request); err == nil {
			t.Fatal("a failed retry must return to the queue")
		}
	}
	noWrites(t, f.gateway)
	f.deleteWorkload(t)

	reconcileWorkload(t, f.r, f.request)
	if resent := requireWrite(t, f.gateway); !proto.Equal(resent, original) {
		t.Fatalf("the pending terminal write must be replayed unchanged: %v", resent)
	}
	if start, end := window(requireWrite(t, f.gateway).GetSchedulerMetadata()); !start.Equal(minute(20)) || !end.Equal(minute(25)) {
		t.Fatalf("the enrichment must carry the established start and the valid end: %v %v", start, end)
	}
	noWrites(t, f.gateway)
	if len(f.r.tracked) != 0 {
		t.Fatal("an acknowledged closure ends tracking")
	}
}

// A worker's earlier readiness can be reported after the last reconcile that
// saw the workload, and the worker, its workload, and a foreign Pod sharing
// the job ID can all be deleted before the next reconcile. Closure still
// records the exact attempt's earliest start, after a pending terminal write
// is acknowledged unchanged, as an enrichment of an acknowledged outcome, or in
// the DELETED closure of an open attempt. The foreign workload's earlier start
// is not attributed.
func TestRetainedStartEnrichesClosureAfterCoalescedDeletion(t *testing.T) {
	for _, tc := range []struct {
		name      string
		condition string
		pending   bool
		wantState pb.JobStatus
	}{
		{name: "terminal write in flight", condition: "Failed", pending: true, wantState: pb.JobStatus_JOB_STATUS_FAILED},
		{name: "terminal outcome acknowledged", condition: "Failed", wantState: pb.JobStatus_JOB_STATUS_FAILED},
		{name: "open attempt is deleted", condition: "Created", wantState: pb.JobStatus_JOB_STATUS_DELETED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPyTorchFixture(t, tc.condition)
			ready := f.readyFixtureWorker(t, minute(10))
			if tc.pending {
				f.gateway.delayNext()
			}
			_, err := f.r.Reconcile(t.Context(), f.request)
			if tc.pending == (err == nil) {
				t.Fatalf("unexpected first terminal write outcome: %v", err)
			}
			drainWrites(f.gateway)
			first := proto.Clone(f.attempt(t).last).(*pb.CreateOrUpdateJobRequest)
			if tc.pending {
				first = proto.Clone(f.attempt(t).closure).(*pb.CreateOrUpdateJobRequest)
			}

			early := f.readyWorker(t, "node-b", minute(5))
			foreign := sandboxReady(f.pod, minute(1))
			foreign.Name, foreign.UID = "foreign", "foreign-uid"
			foreign.OwnerReferences[0].UID = "other-workload-uid"
			f.pods.Create(t.Context(), event.CreateEvent{Object: foreign}, f.queue)
			clock := &manualClock{now: minute(60)}
			f.r.podPlacement.now = clock.Now
			for _, pod := range []*corev1.Pod{early, ready, foreign} {
				f.pods.Delete(t.Context(), event.DeleteEvent{Object: pod}, f.queue)
			}
			f.deleteWorkload(t)
			// The closure may run long after the workload's last event.
			clock.advance(2 * releaseGrace)
			f.pods.Create(t.Context(), event.CreateEvent{Object: &corev1.Pod{}}, f.queue)

			reconcileWorkload(t, f.r, f.request)
			if tc.pending {
				if resent := requireWrite(t, f.gateway); !proto.Equal(resent, first) {
					t.Fatalf("the pending terminal write must be replayed unchanged: %v", resent)
				}
			}
			enrichment := requireWrite(t, f.gateway)
			if start, _ := window(enrichment.GetSchedulerMetadata()); enrichment.GetState() != tc.wantState ||
				!start.Equal(minute(5)) || !slices.Equal(enrichment.GetAllocatedNodes(), first.GetAllocatedNodes()) {
				t.Fatalf("closure must add the exact attempt's retained start: %v", enrichment)
			}
			noWrites(t, f.gateway)
			if start, _ := window(f.gateway.row(first.GetHeimdallJobId()).GetSchedulerMetadata()); !start.Equal(minute(5)) || len(f.r.tracked) != 0 {
				t.Fatalf("the stored outcome must hold the earliest start and tracking must end: %v", start)
			}
		})
	}
}

// A rejected timestamp-only enrichment cannot undo an acknowledged outcome,
// so it does not keep a deleted workload's attempt tracked.
func TestRejectedEnrichmentOfDeletedWorkloadEndsTracking(t *testing.T) {
	f := newPyTorchFixture(t, "Failed")
	ready := f.readyFixtureWorker(t, minute(10))
	reconcileWorkload(t, f.r, f.request)
	id := requireWrite(t, f.gateway).GetHeimdallJobId()

	early := f.readyWorker(t, "node-b", minute(5))
	for _, pod := range []*corev1.Pod{early, ready} {
		f.pods.Delete(t.Context(), event.DeleteEvent{Object: pod}, f.queue)
	}
	f.deleteWorkload(t)
	f.gateway.failNext(codes.InvalidArgument, false)
	if _, err := f.r.Reconcile(t.Context(), f.request); !isTerminalReconcileError(err) {
		t.Fatalf("a rejected enrichment must be reported without retry: %v", err)
	}
	if len(f.r.tracked) != 0 {
		t.Fatal("a rejected enrichment of an acknowledged outcome must not keep the attempt tracked")
	}
	if start, _ := window(f.gateway.row(id).GetSchedulerMetadata()); f.gateway.row(id).GetState() != pb.JobStatus_JOB_STATUS_FAILED ||
		!start.Equal(minute(10)) {
		t.Fatalf("the acknowledged outcome must stand: %v", f.gateway.row(id))
	}
	reconcileWorkload(t, f.r, f.request)
	noWrites(t, f.gateway)
}

// Job Manager keeps an established start over a conflicting end, so a
// terminal row without the requested end still acknowledges a write whose end
// precedes the stored start. Without that conflict, a missing end is not
// acknowledgment.
func TestTerminalRowAcknowledgesTimestampsJobManagerKeeps(t *testing.T) {
	request := func(fields map[string]any) *pb.CreateOrUpdateJobRequest {
		fields["workload_uid"] = "uid"
		metadata, err := structpb.NewStruct(fields)
		if err != nil {
			t.Fatal(err)
		}
		return &pb.CreateOrUpdateJobRequest{JobId: firstJobID, State: pb.JobStatus_JOB_STATUS_FAILED, SchedulerMetadata: metadata}
	}
	row := func(fields map[string]any) *pb.Job {
		stored := request(fields)
		return &pb.Job{JobId: stored.GetJobId(), State: stored.GetState(), SchedulerMetadata: stored.GetSchedulerMetadata()}
	}
	at := func(m int) string { return minute(m).Format(time.RFC3339) }
	for _, tc := range []struct {
		name   string
		stored map[string]any
		want   rowAcknowledgment
	}{
		{name: "end is stored", stored: map[string]any{kubernetesStartTime: at(20), kubernetesEndTime: at(25)}, want: rowTerminal},
		{name: "end is missing", stored: map[string]any{kubernetesStartTime: at(10)}, want: rowPending},
		{name: "end is missing without a start", stored: map[string]any{}, want: rowPending},
		{name: "established start is after the end", stored: map[string]any{kubernetesStartTime: at(30)}, want: rowTerminal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyRow(row(tc.stored), "uid", request(map[string]any{kubernetesEndTime: at(25)}))
			if got != tc.want {
				t.Fatalf("classifyRow = %v, want %v", got, tc.want)
			}
		})
	}
}
