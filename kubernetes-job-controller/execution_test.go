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
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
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

// restartJobSet advances the fixture's JobSet to execution one, whose worker
// on node-b became ready at minute(20), without reconciling. It returns the
// child Job of execution one.
func (f *jobSetFixture) restartJobSet(t *testing.T) *metav1.PartialObjectMetadata {
	t.Helper()
	next := f.childJob(t, "training-workers-1", "1")
	worker := f.placeWorker(t, next, "worker-1", "node-b")
	f.pods.Update(t.Context(), event.UpdateEvent{ObjectOld: worker, ObjectNew: sandboxReady(worker, minute(20))}, f.queue)
	f.update(t, func(w *unstructured.Unstructured) {
		if err := unstructured.SetNestedField(w.Object, int64(1), "status", "restarts"); err != nil {
			t.Fatal(err)
		}
	})
	return next
}

// publishRestart publishes the running execution zero, restarts the JobSet,
// and publishes the restart. It returns the closure of execution zero, which
// has no start because its worker has not reported readiness, and the child
// Job of execution one.
func (f *jobSetFixture) publishRestart(t *testing.T) (*pb.CreateOrUpdateJobRequest, *metav1.PartialObjectMetadata) {
	t.Helper()
	f.publishRunning(t)
	next := f.restartJobSet(t)
	reconcileWorkload(t, f.r, f.request)
	closed := requireWrite(t, f.gateway)
	if start, _ := window(closed.GetSchedulerMetadata()); closed.GetAttemptIndex() != 0 ||
		closed.GetState() != pb.JobStatus_JOB_STATUS_FAILED || !start.IsZero() ||
		!slices.Equal(closed.GetAllocatedNodes(), []string{"node-a"}) {
		t.Fatalf("unexpected closure of the superseded execution: %v", closed)
	}
	if current := requireWrite(t, f.gateway); current.GetAttemptIndex() != 1 {
		t.Fatalf("unexpected publication of the current execution: %v", current)
	}
	noWrites(t, f.gateway)
	return closed, next
}

// readyOldWorker delivers execution zero's worker readiness at at through the
// Pod watch and returns the requests the event queued.
func (f *jobSetFixture) readyOldWorker(t *testing.T, at time.Time) []reconcile.Request {
	t.Helper()
	f.drainQueue()
	ready := sandboxReady(f.worker, at)
	f.pods.Update(t.Context(), event.UpdateEvent{ObjectOld: f.worker, ObjectNew: ready}, f.queue)
	f.worker = ready
	return f.drainQueue()
}

// drainQueue removes and returns the requests queued by watch events.
func (f *jobSetFixture) drainQueue() []reconcile.Request {
	var requests []reconcile.Request
	for f.queue.Len() > 0 {
		request, _ := f.queue.Get()
		f.queue.Done(request)
		f.queue.Forget(request)
		requests = append(requests, request)
	}
	return requests
}

// withStart returns a copy of req that also carries start.
func withStart(req *pb.CreateOrUpdateJobRequest, start time.Time) *pb.CreateOrUpdateJobRequest {
	updated := proto.Clone(req).(*pb.CreateOrUpdateJobRequest)
	updated.GetSchedulerMetadata().GetFields()[kubernetesStartTime] = structpb.NewStringValue(start.Format(time.RFC3339Nano))
	return updated
}

// requireSupersededRows checks that the superseded execution's row keeps the
// restart outcome, the absent end, and the nodes of its closure with the
// wanted start, and that execution one keeps its own start.
func requireSupersededRows(t *testing.T, gateway *observationGateway, closed *pb.CreateOrUpdateJobRequest, wantStart time.Time) {
	t.Helper()
	row := gateway.row(closed.GetHeimdallJobId())
	if start, end := window(row.GetSchedulerMetadata()); row.GetState() != pb.JobStatus_JOB_STATUS_FAILED ||
		row.GetSchedulerMetadata().GetFields()["termination_reason"].GetStringValue() != "JobSetRestarted" ||
		!end.IsZero() || !slices.Equal(row.GetNodes(), []string{"node-a"}) || !start.Equal(wantStart) {
		t.Fatalf("superseded row must keep its outcome, end, and nodes with start %v: %v", wantStart, row)
	}
	current := gateway.row(attemptID(firstJobID, 1))
	if start, _ := window(current.GetSchedulerMetadata()); !start.Equal(minute(20)) {
		t.Fatalf("the current execution must keep its own start: %v", current)
	}
}

// A worker of a superseded JobSet execution can report sandbox readiness
// after the restart closed that execution. The Pod watch queues the present
// JobSet, and its reconcile adds the start to the closed row without changing
// the recorded outcome, end, or nodes. Replaying the same evidence, or later
// evidence for the same execution, writes nothing.
func TestLateStartOfSupersededJobSetExecutionIsPublished(t *testing.T) {
	f := newJobSetFixture(t)
	closed, _ := f.publishRestart(t)

	if queued := f.readyOldWorker(t, minute(10)); !slices.Equal(queued, []reconcile.Request{f.request}) {
		t.Fatalf("old-execution readiness must queue its JobSet, got %v", queued)
	}
	reconcileWorkload(t, f.r, f.request)
	if enrichment := requireWrite(t, f.gateway); !proto.Equal(enrichment, withStart(closed, minute(10))) {
		t.Fatalf("the enrichment must be the closure with only the start added: %v", enrichment)
	}
	noWrites(t, f.gateway)
	requireSupersededRows(t, f.gateway, closed, minute(10))

	f.readyOldWorker(t, minute(10))
	reconcileWorkload(t, f.r, f.request)
	noWrites(t, f.gateway)

	later := f.placeWorker(t, f.child, "worker-late", "node-c")
	f.pods.Update(t.Context(), event.UpdateEvent{ObjectOld: later, ObjectNew: sandboxReady(later, minute(15))}, f.queue)
	reconcileWorkload(t, f.r, f.request)
	noWrites(t, f.gateway)
	requireSupersededRows(t, f.gateway, closed, minute(10))

	earlier := f.placeWorker(t, f.child, "worker-earlier", "node-d")
	f.pods.Update(t.Context(), event.UpdateEvent{ObjectOld: earlier, ObjectNew: sandboxReady(earlier, minute(5))}, f.queue)
	reconcileWorkload(t, f.r, f.request)
	requireWrite(t, f.gateway)
	noWrites(t, f.gateway)
	requireSupersededRows(t, f.gateway, closed, minute(5))
}

// The two watches can deliver a child Job deletion before the readiness update
// of a Pod already classified to that Job's execution.
func TestLateStartOfPreviouslyClassifiedPodAfterChildJobDeletion(t *testing.T) {
	f := newJobSetFixture(t)
	closed, _ := f.publishRestart(t)
	f.jobs.Delete(t.Context(), event.DeleteEvent{Object: f.child}, f.queue)

	workload := object(jobSetKind.GroupVersion().String(), jobSetKind.Kind, "training", "root-uid", firstJobID)
	if placement := f.r.podPlacement.execution(workload, firstJobID, 0); len(placement.nodes) != 0 || placement.running {
		t.Fatalf("the deleted Job must not contribute live placement: %+v", placement)
	}
	// A different Pod cannot borrow the deleted Job's attribution, even if it
	// has the same owner reference and reports an earlier timestamp.
	newPod := f.worker.DeepCopy()
	newPod.UID = "new-pod"
	f.pods.Create(t.Context(), event.CreateEvent{Object: sandboxReady(newPod, minute(5))}, f.queue)
	reconcileWorkload(t, f.r, f.request)
	noWrites(t, f.gateway)

	if queued := f.readyOldWorker(t, minute(10)); !slices.Equal(queued, []reconcile.Request{f.request}) {
		t.Fatalf("previously classified Pod readiness must queue the JobSet, got %v", queued)
	}
	reconcileWorkload(t, f.r, f.request)
	if got := requireWrite(t, f.gateway); !proto.Equal(got, withStart(closed, minute(10))) {
		t.Fatalf("expected only the older execution's start to change: %v", got)
	}
	noWrites(t, f.gateway)
	requireSupersededRows(t, f.gateway, closed, minute(10))
	if placement := f.r.podPlacement.execution(workload, firstJobID, 0); len(placement.nodes) != 0 || placement.running {
		t.Fatalf("late timing must not restore live placement: %+v", placement)
	}
}

// Only evidence attributed to the superseded execution of the same JobSet can
// change its row. Readiness of the current execution, of another JobSet's
// execution zero with the same job ID, or of a child Job without a usable
// generation label leaves the closed row unchanged.
func TestSupersededExecutionIgnoresOtherEvidence(t *testing.T) {
	for _, tc := range []struct {
		name  string
		place func(*testing.T, *jobSetFixture, *metav1.PartialObjectMetadata) *corev1.Pod
	}{
		{name: "current execution", place: func(t *testing.T, f *jobSetFixture, next *metav1.PartialObjectMetadata) *corev1.Pod {
			return f.placeWorker(t, next, "worker-current", "node-b")
		}},
		{name: "another workload UID", place: func(t *testing.T, f *jobSetFixture, _ *metav1.PartialObjectMetadata) *corev1.Pod {
			foreign := f.child.DeepCopy()
			foreign.Name, foreign.UID = "foreign-workers", "foreign-workers-uid"
			foreign.OwnerReferences[0].UID = "other-root-uid"
			f.jobs.Create(t.Context(), event.CreateEvent{Object: foreign}, f.queue)
			return f.placeWorker(t, foreign, "worker-foreign", "node-x")
		}},
		{name: "unclassified generation", place: func(t *testing.T, f *jobSetFixture, _ *metav1.PartialObjectMetadata) *corev1.Pod {
			return f.placeWorker(t, f.childJob(t, "training-unknown", ""), "worker-unknown", "node-u")
		}},
		{name: "direct JobSet owner without generation evidence", place: func(_ *testing.T, f *jobSetFixture, _ *metav1.PartialObjectMetadata) *corev1.Pod {
			pod := f.worker.DeepCopy()
			pod.Name, pod.UID = "worker-direct", "worker-direct-uid"
			pod.OwnerReferences = f.child.OwnerReferences
			return pod
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newJobSetFixture(t)
			closed, next := f.publishRestart(t)

			pod := tc.place(t, f, next)
			f.pods.Update(t.Context(), event.UpdateEvent{ObjectOld: pod, ObjectNew: sandboxReady(pod, minute(5))}, f.queue)
			reconcileWorkload(t, f.r, f.request)
			drainWrites(f.gateway)
			if row := f.gateway.row(closed.GetHeimdallJobId()); !proto.Equal(row.GetSchedulerMetadata(), closed.GetSchedulerMetadata()) {
				t.Fatalf("evidence of another execution must not change the superseded row: %v", row)
			}
		})
	}
}

// A duplicate pauses new writes, including late starts, while allowing a
// terminal write already sent for the exact attempt to settle.
func TestDuplicateJobIDPausesNewSupersededStart(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pending bool
		held    bool
	}{
		{name: "acknowledged closure"},
		{name: "pending closure", pending: true},
		{name: "pending closure with timing already held", pending: true, held: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newJobSetFixture(t)
			if tc.pending {
				f.publishRunning(t)
				f.restartJobSet(t)
				f.gateway.failNext(codes.Unavailable, true)
				if _, err := f.r.Reconcile(t.Context(), f.request); err == nil {
					t.Fatal("expected an ambiguous closure reply")
				}
				requireWrite(t, f.gateway)
			} else {
				f.publishRestart(t)
			}

			if tc.held {
				f.readyOldWorker(t, minute(10))
				f.gateway.locked(func() { f.gateway.getFailures = []codes.Code{codes.Unavailable} })
				if _, err := f.r.Reconcile(t.Context(), f.request); err == nil {
					t.Fatal("expected read-back to fail after holding the start")
				}
				drainWrites(f.gateway)
			}
			duplicate := enrolled(object(jobSetKind.GroupVersion().String(), "JobSet", "duplicate", "duplicate-root-uid", firstJobID))
			if err := f.kube.Create(t.Context(), duplicate); err != nil {
				t.Fatal(err)
			}
			f.readyOldWorker(t, minute(10))
			reads := f.gateway.reads()
			reconcileWorkload(t, f.r, f.request)
			noWrites(t, f.gateway)
			if tc.pending && f.gateway.reads() != reads+1 {
				t.Fatal("the pending closure must be confirmed by an exact read")
			}
			row := f.gateway.row(firstAttemptID)
			if start, _ := window(row.GetSchedulerMetadata()); !start.IsZero() {
				t.Fatalf("published a new start while the job ID was duplicated: %v", row)
			}

			if err := f.kube.Delete(t.Context(), duplicate); err != nil {
				t.Fatal(err)
			}
			reconcileWorkload(t, f.r, f.request)
			row = f.gateway.row(firstAttemptID)
			if start, _ := window(row.GetSchedulerMetadata()); !start.Equal(minute(10)) {
				t.Fatalf("the retained start must publish after the duplicate is gone: %v", row)
			}
		})
	}
}

// An exact terminal retry for the current attempt can settle under a duplicate
// job ID, but the timing that arrived while it was pending must wait.
func TestDuplicateJobIDPausesHeldCurrentTiming(t *testing.T) {
	f := newPyTorchFixture(t, "Failed", "test/hold")
	f.readyFixtureWorker(t, minute(10))
	f.gateway.failNext(codes.Unavailable, true)
	if _, err := f.r.Reconcile(t.Context(), f.request); err == nil {
		t.Fatal("expected ambiguous terminal reply")
	}
	original := requireWrite(t, f.gateway)
	f.readyWorker(t, "node-early", minute(5))
	f.complete(t, minute(30))
	f.gateway.locked(func() { f.gateway.getFailures = []codes.Code{codes.Unavailable} })
	if _, err := f.r.Reconcile(t.Context(), f.request); err == nil {
		t.Fatal("expected read-back failure while holding timing")
	}
	noWrites(t, f.gateway)

	duplicate := enrolled(object(pyTorchJobKind.GroupVersion().String(), pyTorchJobKind.Kind, "duplicate", "duplicate-uid", original.GetJobId()))
	if err := f.kube.Create(t.Context(), duplicate); err != nil {
		t.Fatal(err)
	}
	reads := f.gateway.reads()
	reconcileWorkload(t, f.r, f.request)
	if f.gateway.reads() != reads+1 {
		t.Fatal("the current terminal write must be settled by exact read")
	}
	noWrites(t, f.gateway)

	// The end was observed while the write was pending. Removing it from the
	// current observation makes this test depend on the held evidence.
	f.update(t, func(w *unstructured.Unstructured) {
		unstructured.RemoveNestedField(w.Object, "status", "completionTime")
	})
	if err := f.kube.Delete(t.Context(), duplicate); err != nil {
		t.Fatal(err)
	}
	reconcileWorkload(t, f.r, f.request)
	want := withStart(original, minute(5))
	want.GetSchedulerMetadata().GetFields()[kubernetesEndTime] = structpb.NewStringValue(minute(30).Format(time.RFC3339Nano))
	if got := requireWrite(t, f.gateway); !proto.Equal(got, want) {
		t.Fatalf("expected held timing on the original outcome after the duplicate clears: %v", got)
	}
	reconcileWorkload(t, f.r, f.request)
	noWrites(t, f.gateway)
}

// The restart's closure of the superseded execution can have an ambiguous
// outcome. Readiness reported meanwhile does not change that closure: it is
// replayed unchanged unless an exact read shows it committed, and the start
// follows as an enrichment once the closure is acknowledged.
func TestLateStartWaitsForAmbiguousSupersessionClosure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		commit bool
	}{
		{name: "closure did not commit"},
		{name: "closure reply was lost after commit", commit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newJobSetFixture(t)
			f.publishRunning(t)
			f.restartJobSet(t)
			f.gateway.failNext(codes.Unavailable, tc.commit)
			if _, err := f.r.Reconcile(t.Context(), f.request); err == nil || isTerminalReconcileError(err) {
				t.Fatalf("an ambiguous closure must be retried by the queue: %v", err)
			}
			drainWrites(f.gateway)
			original := proto.Clone(f.r.tracked[f.request.NamespacedName][attemptKey{uid: "root-uid", id: firstAttemptID}].closure).(*pb.CreateOrUpdateJobRequest)
			if start, _ := window(original.GetSchedulerMetadata()); !start.IsZero() {
				t.Fatalf("unexpected first closure: %v", original)
			}

			f.readyOldWorker(t, minute(10))
			reads := f.gateway.reads()
			reconcileWorkload(t, f.r, f.request)
			if f.gateway.reads() != reads+1 {
				t.Fatalf("the ambiguous closure must be settled by one exact read, got %d", f.gateway.reads()-reads)
			}
			if !tc.commit {
				if resent := requireWrite(t, f.gateway); !proto.Equal(resent, original) {
					t.Fatalf("the pending closure must be replayed unchanged: %v", resent)
				}
			}
			if enrichment := requireWrite(t, f.gateway); !proto.Equal(enrichment, withStart(original, minute(10))) {
				t.Fatalf("the start must follow the acknowledged closure: %v", enrichment)
			}
			if current := requireWrite(t, f.gateway); current.GetAttemptIndex() != 1 {
				t.Fatalf("the current execution must be published: %v", current)
			}
			noWrites(t, f.gateway)
			requireSupersededRows(t, f.gateway, original, minute(10))
		})
	}
}

// A failed enrichment of a superseded execution does not hold back the
// current execution's publication. An ambiguous enrichment is settled by an
// exact read and rewritten only when it did not commit; a rejected one is not
// retried and leaves the acknowledged closure as stored.
func TestSupersededEnrichmentFailureDoesNotBlockCurrentExecution(t *testing.T) {
	for _, tc := range []struct {
		name        string
		code        codes.Code
		commit      bool
		wantRewrite bool
		wantReads   int
		wantStart   time.Time
	}{
		{name: "write fails before commit", code: codes.Unavailable, wantRewrite: true, wantReads: 1, wantStart: minute(10)},
		{name: "reply is lost after commit", code: codes.Unavailable, commit: true, wantReads: 1, wantStart: minute(10)},
		{name: "write is rejected", code: codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newJobSetFixture(t)
			closed, next := f.publishRestart(t)

			f.readyOldWorker(t, minute(10))
			f.placeWorker(t, next, "worker-1c", "node-c")
			f.gateway.failNext(tc.code, tc.commit)
			_, err := f.r.Reconcile(t.Context(), f.request)
			if rejected := tc.code == codes.InvalidArgument; err == nil || isTerminalReconcileError(err) != rejected {
				t.Fatalf("unexpected enrichment failure: %v", err)
			}
			if tc.commit {
				requireWrite(t, f.gateway)
			}
			if current := requireWrite(t, f.gateway); current.GetAttemptIndex() != 1 ||
				!slices.Equal(current.GetAllocatedNodes(), []string{"node-b", "node-c"}) {
				t.Fatalf("the current execution must still be published: %v", current)
			}
			noWrites(t, f.gateway)

			reads := f.gateway.reads()
			reconcileWorkload(t, f.r, f.request)
			if tc.wantRewrite {
				if rewrite := requireWrite(t, f.gateway); !proto.Equal(rewrite, withStart(closed, minute(10))) {
					t.Fatalf("an uncommitted enrichment must be written again unchanged: %v", rewrite)
				}
			}
			if got := f.gateway.reads() - reads; got != tc.wantReads {
				t.Fatalf("got %d exact reads, want %d", got, tc.wantReads)
			}
			reconcileWorkload(t, f.r, f.request)
			noWrites(t, f.gateway)
			requireSupersededRows(t, f.gateway, closed, tc.wantStart)
		})
	}
}
