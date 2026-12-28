// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enrollment_test

import (
	"maps"
	"testing"

	"github.com/dsx-ai-factory/nvidia-recovery/kubernetes-enrollment/enrollment"
)

func TestParsePolicyAppliesDefaultsAndPreservesOverrides(t *testing.T) {
	zero, three := int32(0), int32(3)
	tests := []struct {
		name        string
		annotations map[string]string
		want        enrollment.Policy
	}{
		{
			name: "omitted keys enable stop and exclusion with the default cap and no budget",
			want: enrollment.Policy{StopOnApplicationError: true, FailedNodeExclusion: true, MaxExcludedNodes: enrollment.DefaultMaxExcludedNodes},
		},
		{
			name: "explicit overrides are kept",
			annotations: map[string]string{
				enrollment.StopOnApplicationErrorAnnotation: "false",
				enrollment.MaxExcludedNodesAnnotation:       "5",
				enrollment.MaxRestartsAnnotation:            "3",
			},
			want: enrollment.Policy{FailedNodeExclusion: true, MaxExcludedNodes: 5, MaxRestarts: &three},
		},
		{
			name:        "disabled exclusion has no cap",
			annotations: map[string]string{enrollment.FailedNodeExclusionAnnotation: "false"},
			want:        enrollment.Policy{StopOnApplicationError: true},
		},
		{
			name:        "explicit zero budget is distinct from an omitted budget",
			annotations: map[string]string{enrollment.MaxRestartsAnnotation: "0"},
			want:        enrollment.Policy{StopOnApplicationError: true, FailedNodeExclusion: true, MaxExcludedNodes: enrollment.DefaultMaxExcludedNodes, MaxRestarts: &zero},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := enrollment.ParsePolicy(tt.annotations)
			if err != nil {
				t.Fatalf("ParsePolicy: %v", err)
			}
			if !samePolicy(got, tt.want) {
				t.Errorf("ParsePolicy = %+v, want %+v", got, tt.want)
			}
			// The persisted form must parse back to the same policy so that
			// later components read what admission validated.
			again, err := enrollment.ParsePolicy(got.Annotations())
			if err != nil || !samePolicy(again, got) {
				t.Errorf("persisted policy %v parses to %+v (%v), want %+v", got.Annotations(), again, err, got)
			}
		})
	}
}

func TestParsePolicyRejectsMalformedAndUnsupportedValues(t *testing.T) {
	tests := map[string]map[string]string{
		"non-canonical boolean":             {enrollment.StopOnApplicationErrorAnnotation: "yes"},
		"capitalized boolean":               {enrollment.FailedNodeExclusionAnnotation: "True"},
		"negative budget":                   {enrollment.MaxRestartsAnnotation: "-1"},
		"padded budget":                     {enrollment.MaxRestartsAnnotation: "03"},
		"fractional budget":                 {enrollment.MaxRestartsAnnotation: "1.5"},
		"budget beyond int32":               {enrollment.MaxRestartsAnnotation: "2147483648"},
		"zero exclusion cap":                {enrollment.MaxExcludedNodesAnnotation: "0"},
		"cap while exclusion is disabled":   {enrollment.FailedNodeExclusionAnnotation: "false", enrollment.MaxExcludedNodesAnnotation: "2"},
		"empty value for an explicit key":   {enrollment.MaxRestartsAnnotation: ""},
		"whitespace around a boolean value": {enrollment.StopOnApplicationErrorAnnotation: " true"},
	}
	for name, annotations := range tests {
		t.Run(name, func(t *testing.T) {
			if got, err := enrollment.ParsePolicy(annotations); err == nil {
				t.Errorf("ParsePolicy(%v) = %+v, want an error", annotations, got)
			}
		})
	}
}

func TestUnknownPolicyAnnotationsFlagsOnlyRecoveryKeys(t *testing.T) {
	annotations := map[string]string{
		enrollment.MaxRestartsAnnotation:   "1",
		"recovery.nvidia.com/max-restart":  "1",
		"example.com/recovery.nvidia.com/": "unrelated",
	}
	got := enrollment.UnknownPolicyAnnotations(annotations)
	if len(got) != 1 || got[0] != "recovery.nvidia.com/max-restart" {
		t.Errorf("UnknownPolicyAnnotations = %v, want only the misspelled Recovery key", got)
	}
}

func TestEffectiveMaxRestartsResolvesOmittedBudgetFromDefault(t *testing.T) {
	zero, five := int32(0), int32(5)
	tests := []struct {
		name     string
		explicit *int32
		fallback int32
		want     int32
	}{
		{"explicit zero ignores a nonzero default", &zero, 3, 0},
		{"explicit budget ignores the default", &five, 0, 5},
		{"omitted budget uses the default", nil, 3, 3},
		{"omitted budget with a zero default is zero", nil, 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy := enrollment.Policy{MaxRestarts: tt.explicit}
			if got := policy.EffectiveMaxRestarts(tt.fallback); got != tt.want {
				t.Errorf("EffectiveMaxRestarts(%d) = %d, want %d", tt.fallback, got, tt.want)
			}
		})
	}
}

func TestPersistedPolicyOmitsAnUnsetBudget(t *testing.T) {
	policy, err := enrollment.ParsePolicy(nil)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		enrollment.StopOnApplicationErrorAnnotation: "true",
		enrollment.FailedNodeExclusionAnnotation:    "true",
		enrollment.MaxExcludedNodesAnnotation:       "2",
	}
	if got := policy.Annotations(); !maps.Equal(got, want) {
		t.Errorf("Annotations() = %v, want %v", got, want)
	}
}

func samePolicy(a, b enrollment.Policy) bool {
	if (a.MaxRestarts == nil) != (b.MaxRestarts == nil) || (a.MaxRestarts != nil && *a.MaxRestarts != *b.MaxRestarts) {
		return false
	}
	a.MaxRestarts, b.MaxRestarts = nil, nil
	return a == b
}
