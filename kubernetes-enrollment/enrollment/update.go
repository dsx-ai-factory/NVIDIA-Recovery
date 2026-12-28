// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enrollment

import (
	"github.com/cockroachdb/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Reinstrument restores Recovery-owned fields that an update to an enrolled
// workload dropped, so that a client resubmitting its own manifest keeps the
// enrollment admission gave the workload. Server-side apply records field
// ownership before mutating admission, so admission's additions belong to no
// field manager. When the applier reapplies its manifest, atomic lists that it
// owns, such as JobSet replicatedJobs or a template's nodeSelectorTerms, are
// replaced. That drops the template job ID labels and exclusion expressions
// inside them. A full replacement drops every Recovery field.
//
// Restoration happens only when previous verifies as enrolled and next is
// still opted in. A late opt-in, a workload that missed admission, or an
// opt-out therefore gains nothing here and is left to ValidateUpdate. Restored
// values come from previous: the same job ID and exclusion key, and each
// omitted policy annotation whose persisted value equals what omission would
// parse to. Restoring that value cannot change what the request asks for, so
// ValidateUpdate still sees every real policy change, such as dropping an
// explicit restart budget or a disabled exclusion. Values present in next,
// including a different job ID or an explicit policy request, are never
// overwritten. Template instrumentation is reinstalled as Instrument installs
// it, which only adds Recovery-owned labels and expressions and preserves
// placement.
//
// It returns an error, with next possibly partially modified, when next has a
// template that cannot be instrumented with the enrolled job ID. ValidateUpdate
// rejects such an update, so callers restore a copy and discard it on error.
func Reinstrument(previous, next *unstructured.Unstructured) error {
	labels := next.GetLabels()
	if labels[EnabledLabel] != "true" {
		return nil
	}
	enrolled, err := Verify(previous)
	if err != nil {
		return nil
	}
	if id, labeled := labels[JobIDLabel]; labeled && id != enrolled.JobID {
		return nil
	}
	labels[JobIDLabel] = enrolled.JobID
	next.SetLabels(labels)

	annotations := next.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	persisted := enrolled.Policy.Annotations()
	// Disabling exclusion is the one allowed policy change. The exclusion cap
	// admission wrote is valid only while exclusion is enabled, and a client
	// that does not own it, such as a server-side applier, cannot remove it.
	// Drop the unchanged cap so the request stays valid; a different cap is
	// kept and rejected.
	if enrolled.Policy.FailedNodeExclusion && annotations[FailedNodeExclusionAnnotation] == "false" &&
		annotations[MaxExcludedNodesAnnotation] == persisted[MaxExcludedNodesAnnotation] {
		delete(annotations, MaxExcludedNodesAnnotation)
	}
	if requestedPolicy, err := ParsePolicy(annotations); err == nil {
		for key, value := range requestedPolicy.Annotations() {
			if _, requested := annotations[key]; !requested && persisted[key] == value {
				annotations[key] = value
			}
		}
	}
	next.SetAnnotations(annotations)

	templates, err := podTemplates(next)
	if err != nil {
		return err
	}
	for _, template := range templates {
		if err := checkTemplateInstrumentation(template, enrolled.JobID); err != nil {
			return err
		}
		if err := instrumentTemplate(template, enrolled.JobID, enrolled.ExclusionKey); err != nil {
			return err
		}
	}
	return nil
}

// ValidateUpdate enforces that enrollment is fixed at creation. It rejects:
//
//   - late opt-in, where an update adds EnabledLabel=true;
//   - adding a Recovery job ID to an opted-in workload that missed admission;
//   - changing or removing an admitted workload's job ID;
//   - any policy change other than disabling failed-node exclusion, and
//     in particular enabling exclusion after creation, which is rejected
//     even when another stored policy annotation is malformed;
//   - an update that leaves an admitted workload without its complete
//     Pod template instrumentation.
//
// Updates that preserve Recovery labels, policy, and instrumentation are
// allowed, including native suspend and resume and placement edits that keep
// the exclusion expression in every nonempty node selector term. Removing the
// opt-in label is allowed; the workload is then unmanaged and cannot opt in
// again. Admission applies Reinstrument before this check, so fields that an
// update merely dropped have already been restored.
func ValidateUpdate(previous, next *unstructured.Unstructured) error {
	wasEnabled := previous.GetLabels()[EnabledLabel] == "true"
	isEnabled := next.GetLabels()[EnabledLabel] == "true"
	switch {
	case !isEnabled:
		return nil
	case !wasEnabled:
		return errors.Newf("Recovery enrollment is create-time only: %s=true cannot be added to an existing workload; submit a new workload instead", EnabledLabel)
	}

	previousID, admitted := previous.GetLabels()[JobIDLabel]
	nextID, labeled := next.GetLabels()[JobIDLabel]
	if !admitted {
		if labeled {
			return errors.Newf("workload missed Recovery admission and cannot gain %s; submit a new workload to enroll it", JobIDLabel)
		}
		return nil
	}
	if !labeled || nextID != previousID {
		return errors.Newf("label %s is immutable", JobIDLabel)
	}

	previousPolicy, err := ParsePolicy(previous.GetAnnotations())
	if err != nil {
		// An unrelated malformed key, such as an invalid restart budget, must
		// not open a path to enabling exclusion. When the stored exclusion is
		// exactly "false", reject any next value other than exactly "false":
		// "true", a malformed value, and omission, which parses as enabled.
		// Reinstrument cannot hide omission, because it restores nothing for
		// a stored object that does not verify.
		//
		// Only the canonical "false" that parseBool accepts counts as a
		// disabled exclusion; this check must keep that spelling in step with
		// parseBool. Any other stored value, such as "False", is not a
		// disabled exclusion to ParsePolicy and is left to the deferred
		// general UPDATE guard.
		if previous.GetAnnotations()[FailedNodeExclusionAnnotation] == "false" &&
			next.GetAnnotations()[FailedNodeExclusionAnnotation] != "false" {
			return errors.Newf("failed-node exclusion cannot be enabled after creation: %s must remain \"false\"; submit a new workload instead",
				FailedNodeExclusionAnnotation)
		}
		// Otherwise the stored policy was not produced by admission. Keep
		// the object editable, including repairs of the malformed key;
		// Verify already reports it as unmanaged.
		return nil
	}
	nextPolicy, err := ParsePolicy(next.GetAnnotations())
	if err != nil {
		return err
	}
	if !previousPolicy.FailedNodeExclusion && nextPolicy.FailedNodeExclusion {
		return errors.New("failed-node exclusion cannot be enabled after creation; submit a new workload instead")
	}
	disablesExclusion := previousPolicy.FailedNodeExclusion && !nextPolicy.FailedNodeExclusion
	if disablesExclusion {
		// Compare the remaining policy as if exclusion had been disabled at
		// creation.
		previousPolicy.FailedNodeExclusion = false
		previousPolicy.MaxExcludedNodes = 0
	}
	if !equalPolicy(previousPolicy, nextPolicy) {
		return errors.New("Recovery policy is immutable after creation except disabling failed-node exclusion")
	}

	if _, err := Verify(previous); err != nil {
		// An incompletely instrumented workload is already unmanaged; there
		// is no instrumentation left to protect.
		return nil
	}
	if _, err := Verify(next); err != nil {
		return errors.Wrap(err, "update removes Recovery instrumentation")
	}
	return nil
}
