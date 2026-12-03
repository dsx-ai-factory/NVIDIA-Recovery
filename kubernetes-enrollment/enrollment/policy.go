// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package enrollment defines the Recovery enrollment contract for direct
// Kubernetes workloads: the opt-in label, the policy annotations and their
// single parser, the Pod template instrumentation installed at admission, and
// the verification that later components use before acting on a workload.
//
// Admission and reconciliation share this package so that the policy a
// workload was admitted with is the policy every later component reads.
package enrollment

import (
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
)

const (
	// EnabledLabel opts a workload into Recovery when its value is "true".
	// The same label on a Namespace enables admission for that namespace.
	EnabledLabel = "recovery.nvidia.com/enabled"
	// JobIDLabel carries the Recovery job identity that admission allocates
	// for each creation. Admission copies it into every Pod template.
	JobIDLabel = "recovery.nvidia.com/job-id"

	// StopOnApplicationErrorAnnotation selects whether Recovery stops a
	// workload whose failure is attributed to the application. Default true.
	StopOnApplicationErrorAnnotation = "recovery.nvidia.com/stop-on-application-error"
	// FailedNodeExclusionAnnotation selects whether Recovery may exclude
	// failed nodes from the workload's placement. Default true.
	FailedNodeExclusionAnnotation = "recovery.nvidia.com/failed-node-exclusion"
	// MaxExcludedNodesAnnotation caps how many nodes Recovery may exclude for
	// the workload. It is valid only while failed-node exclusion is enabled.
	MaxExcludedNodesAnnotation = "recovery.nvidia.com/max-excluded-nodes"
	// MaxRestartsAnnotation is the workload's Recovery restart budget. An
	// omitted budget is resolved by the recovery policy layer; see
	// Policy.EffectiveMaxRestarts.
	MaxRestartsAnnotation = "recovery.nvidia.com/max-restarts"

	// DefaultMaxExcludedNodes is the exclusion cap admission persists when a
	// workload enables failed-node exclusion without choosing a cap.
	DefaultMaxExcludedNodes int32 = 2

	recoveryPrefix = "recovery.nvidia.com/"
)

// policyAnnotations lists every annotation the policy parser understands.
var policyAnnotations = []string{
	StopOnApplicationErrorAnnotation,
	FailedNodeExclusionAnnotation,
	MaxExcludedNodesAnnotation,
	MaxRestartsAnnotation,
}

// Policy is a workload's Recovery policy after defaults are applied.
type Policy struct {
	// StopOnApplicationError reports whether Recovery stops the workload
	// after an application-attributed failure instead of restarting it.
	StopOnApplicationError bool
	// FailedNodeExclusion reports whether Recovery may activate the
	// workload's preinstalled exclusion rule by labeling failed Nodes.
	FailedNodeExclusion bool
	// MaxExcludedNodes caps excluded nodes. It is zero when exclusion is
	// disabled.
	MaxExcludedNodes int32
	// MaxRestarts is the explicit restart budget, or nil when the workload
	// omitted it. Explicit zero is valid and distinct from nil.
	MaxRestarts *int32
}

// ParsePolicy reads the Recovery policy from workload annotations and applies
// defaults for omitted keys. It is the only policy parser: admission uses it
// to validate and persist a workload's policy, and later components use it to
// read the persisted policy back. Annotations outside the policy set are
// ignored here; admission rejects unknown Recovery keys separately with
// UnknownPolicyAnnotations.
func ParsePolicy(annotations map[string]string) (Policy, error) {
	stop, err := parseBool(annotations, StopOnApplicationErrorAnnotation, true)
	if err != nil {
		return Policy{}, err
	}
	exclusion, err := parseBool(annotations, FailedNodeExclusionAnnotation, true)
	if err != nil {
		return Policy{}, err
	}
	policy := Policy{StopOnApplicationError: stop, FailedNodeExclusion: exclusion}

	if raw, ok := annotations[MaxExcludedNodesAnnotation]; ok {
		if !exclusion {
			return Policy{}, errors.Newf(
				"%s requires %s to be true", MaxExcludedNodesAnnotation, FailedNodeExclusionAnnotation)
		}
		limit, err := parseCount(MaxExcludedNodesAnnotation, raw)
		if err != nil {
			return Policy{}, err
		}
		if limit == 0 {
			return Policy{}, errors.Newf(
				"%s must be at least 1; set %s to false to disable exclusion",
				MaxExcludedNodesAnnotation, FailedNodeExclusionAnnotation)
		}
		policy.MaxExcludedNodes = limit
	} else if exclusion {
		policy.MaxExcludedNodes = DefaultMaxExcludedNodes
	}

	if raw, ok := annotations[MaxRestartsAnnotation]; ok {
		budget, err := parseCount(MaxRestartsAnnotation, raw)
		if err != nil {
			return Policy{}, err
		}
		policy.MaxRestarts = &budget
	}
	return policy, nil
}

// UnknownPolicyAnnotations returns annotation keys in the Recovery namespace
// that the policy parser does not understand, so admission can reject
// misspelled policy instead of silently applying defaults.
func UnknownPolicyAnnotations(annotations map[string]string) []string {
	var unknown []string
	for key := range annotations {
		if strings.HasPrefix(key, recoveryPrefix) && !isPolicyAnnotation(key) {
			unknown = append(unknown, key)
		}
	}
	return unknown
}

// Annotations returns the canonical persisted form of the policy. Defaults
// are written explicitly so that later components read the policy the
// workload was admitted with. An omitted restart budget stays omitted because
// the recovery policy layer, not admission, resolves it.
func (p Policy) Annotations() map[string]string {
	out := map[string]string{
		StopOnApplicationErrorAnnotation: strconv.FormatBool(p.StopOnApplicationError),
		FailedNodeExclusionAnnotation:    strconv.FormatBool(p.FailedNodeExclusion),
	}
	if p.FailedNodeExclusion {
		out[MaxExcludedNodesAnnotation] = strconv.FormatInt(int64(p.MaxExcludedNodes), 10)
	}
	if p.MaxRestarts != nil {
		out[MaxRestartsAnnotation] = strconv.FormatInt(int64(*p.MaxRestarts), 10)
	}
	return out
}

// EffectiveMaxRestarts resolves the restart budget Recovery applies: the
// explicit budget when present, otherwise defaultMaxRestarts. Every component
// that acts on or reports the budget must resolve it here with the same
// deployment default.
func (p Policy) EffectiveMaxRestarts(defaultMaxRestarts int32) int32 {
	if p.MaxRestarts != nil {
		return *p.MaxRestarts
	}
	return defaultMaxRestarts
}

// equalPolicy reports whether two parsed policies are identical, including
// whether a restart budget was given.
func equalPolicy(a, b Policy) bool {
	if (a.MaxRestarts == nil) != (b.MaxRestarts == nil) {
		return false
	}
	if a.MaxRestarts != nil && *a.MaxRestarts != *b.MaxRestarts {
		return false
	}
	return a.StopOnApplicationError == b.StopOnApplicationError &&
		a.FailedNodeExclusion == b.FailedNodeExclusion &&
		a.MaxExcludedNodes == b.MaxExcludedNodes
}

func isPolicyAnnotation(key string) bool {
	for _, known := range policyAnnotations {
		if key == known {
			return true
		}
	}
	return false
}

// parseBool accepts only the canonical spellings so that a value such as
// "yes" or "1" is rejected rather than interpreted.
func parseBool(annotations map[string]string, key string, fallback bool) (bool, error) {
	raw, ok := annotations[key]
	if !ok {
		return fallback, nil
	}
	switch raw {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, errors.Newf("%s must be \"true\" or \"false\"", key)
	}
}

// parseCount accepts a canonical non-negative decimal that fits in int32.
func parseCount(key, raw string) (int32, error) {
	value, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || value < 0 || strconv.FormatInt(value, 10) != raw {
		return 0, errors.Newf("%s must be a non-negative decimal integer", key)
	}
	return int32(value), nil
}
