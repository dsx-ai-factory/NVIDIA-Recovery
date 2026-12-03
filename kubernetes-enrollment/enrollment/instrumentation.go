// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package enrollment

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/dsx-ai-factory/workload-map/karta/sdk/pkg/api/runai/v1alpha1"
	"github.com/dsx-ai-factory/workload-map/karta/sdk/pkg/catalog"
	"github.com/google/uuid"
	"github.com/itchyny/gojq"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// ExclusionKeyPrefix begins every Recovery-owned Node label key used for
// failed-node exclusion.
const ExclusionKeyPrefix = recoveryPrefix + "exclude-"

var (
	// JobSetKind is the qualified JobSet API.
	JobSetKind = schema.GroupVersionKind{Group: "jobset.x-k8s.io", Version: "v1alpha2", Kind: "JobSet"}
	// PyTorchJobKind is the qualified PyTorchJob API.
	PyTorchJobKind = schema.GroupVersionKind{Group: "kubeflow.org", Version: "v1", Kind: "PyTorchJob"}
	// SupportedKinds lists the workload kinds Recovery enrolls.
	SupportedKinds = []schema.GroupVersionKind{JobSetKind, PyTorchJobKind}
)

// Enrollment is the verified Recovery enrollment of one workload object.
type Enrollment struct {
	// JobID is the Recovery job identity allocated at admission.
	JobID string
	// ExclusionKey is the Node label key whose presence excludes a Node from
	// this workload's placement.
	ExclusionKey string
	// Policy is the policy persisted at admission.
	Policy Policy
}

// ExclusionKey returns the Node label key preinstalled for the workload whose
// Recovery job ID is jobID. Deriving it from the per-creation job ID gives
// every creation, including generated names, its own key without a second
// identifier to keep consistent. The key matches the qualified Workload-Map
// instrumentation shape and fits the 63-character label name limit.
func ExclusionKey(jobID string) string {
	return ExclusionKeyPrefix + strings.ReplaceAll(jobID, "-", "")
}

// Instrument enrolls an opted-in workload being created. It validates and
// persists the policy, allocates a fresh job ID with allocate, labels the
// workload and each Pod template with it, and adds a required DoesNotExist
// expression for the exclusion key to every nonempty node selector term. The
// expression is installed even when failed-node exclusion is disabled so that
// a later Node label is the only step needed to activate it. Empty selectors
// and terms already match no nodes and are left unchanged, as is all other
// placement.
//
// Every creation gets its own identity. A submitted workload that already
// carries Recovery identity, such as a manifest exported from an admitted
// workload or the output of a server-side dry run, is rejected rather than
// re-stamped: keeping the copied ID would merge two workloads in discovery and
// share an exclusion key, and stripping it would rewrite the user's placement.
// Because admission cannot tell a copy from its own earlier output, the
// webhook runs once per request (reinvocationPolicy Never); placement added by
// a later mutator is caught by Verify after persistence.
//
// It returns an error when the policy is invalid, the kind is not supported,
// no Pod template can be located, or Recovery identity is already present. On
// error w may be partially modified, so callers instrument a copy.
func Instrument(w *unstructured.Unstructured, allocate func() uuid.UUID) error {
	policy, err := admissionPolicy(w)
	if err != nil {
		return err
	}
	templates, err := podTemplates(w)
	if err != nil {
		return err
	}

	const resubmit = "Recovery allocates a job ID for each creation; remove the copied %s label and " +
		ExclusionKeyPrefix + "* node affinity expressions before submitting"
	if _, present := w.GetLabels()[JobIDLabel]; present {
		return errors.Newf("workload already carries Recovery identity: "+resubmit, JobIDLabel)
	}
	for _, template := range templates {
		if err := checkTemplateInstrumentation(template, ""); err != nil {
			return errors.Wrapf(err, resubmit, JobIDLabel)
		}
	}
	id := allocate().String()
	key := ExclusionKey(id)
	for _, template := range templates {
		if err := checkTemplateInstrumentation(template, id); err != nil {
			return err
		}
		if err := instrumentTemplate(template, id, key); err != nil {
			return err
		}
	}

	labels := w.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels[JobIDLabel] = id
	w.SetLabels(labels)
	annotations := w.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	for k, v := range policy.Annotations() {
		annotations[k] = v
	}
	w.SetAnnotations(annotations)
	return nil
}

// Verify reports the enrollment of a persisted workload. It succeeds only
// when the workload is opted in and carries the complete admission
// instrumentation: a canonical job ID, the persisted policy, and the job ID
// label and exclusion expression in every Pod template. A workload that
// missed admission, opted in late, or lost instrumentation fails
// verification and is unmanaged for its UID.
func Verify(w *unstructured.Unstructured) (Enrollment, error) {
	if w.GetLabels()[EnabledLabel] != "true" {
		return Enrollment{}, errors.Newf("workload is not opted in with %s=true", EnabledLabel)
	}
	id, ok := w.GetLabels()[JobIDLabel]
	if !ok {
		return Enrollment{}, errors.New("workload has no Recovery job ID from admission")
	}
	if !canonicalUUID(id) {
		return Enrollment{}, errors.Newf("label %s is not a canonical UUID", JobIDLabel)
	}
	policy, err := ParsePolicy(w.GetAnnotations())
	if err != nil {
		return Enrollment{}, err
	}
	for k, v := range policy.Annotations() {
		if w.GetAnnotations()[k] != v {
			return Enrollment{}, errors.Newf("workload policy annotation %s was not persisted at admission", k)
		}
	}
	templates, err := podTemplates(w)
	if err != nil {
		return Enrollment{}, err
	}
	key := ExclusionKey(id)
	for _, template := range templates {
		if err := verifyTemplate(template, id, key); err != nil {
			return Enrollment{}, err
		}
	}
	return Enrollment{JobID: id, ExclusionKey: key, Policy: policy}, nil
}

// AuthorizeRecovery is the action guard for recovery of a live workload. It
// returns the workload's enrollment only when Verify succeeds, the workload
// carries jobID, and schedulerMetadata, from that job's record, names the
// live object's Kubernetes UID in workload_uid. A same-name replacement or a
// workload that missed admission therefore cannot be acted on.
func AuthorizeRecovery(live *unstructured.Unstructured, jobID string, schedulerMetadata map[string]any) (Enrollment, error) {
	enrollment, err := Verify(live)
	if err != nil {
		return Enrollment{}, err
	}
	if enrollment.JobID != jobID {
		return Enrollment{}, errors.New("workload job ID does not match the job record")
	}
	recorded, _ := schedulerMetadata["workload_uid"].(string)
	if live.GetUID() == "" || types.UID(recorded) != live.GetUID() {
		return Enrollment{}, errors.New("workload UID does not match workload_uid in the job's scheduler metadata")
	}
	return enrollment, nil
}

// admissionPolicy validates the policy of a workload being created.
func admissionPolicy(w *unstructured.Unstructured) (Policy, error) {
	if unknown := UnknownPolicyAnnotations(w.GetAnnotations()); len(unknown) != 0 {
		slices.Sort(unknown)
		return Policy{}, errors.Newf("unsupported Recovery annotations: %s", strings.Join(unknown, ", "))
	}
	return ParsePolicy(w.GetAnnotations())
}

// podTemplate is one Pod template inside a workload object, addressed in
// place so that instrumentation edits only Recovery-owned fields.
type podTemplate map[string]any

// podTemplates locates the workload's Pod templates through the qualified
// Workload-Map definition. The definition's template expressions are
// evaluated as jq paths on a JSON copy, and the templates are then addressed
// in the original object. Writing typed templates back would drop fields
// unknown to this build's Kubernetes API and add serialization defaults,
// both of which would leave Recovery-owned additions.
func podTemplates(w *unstructured.Unstructured) ([]podTemplate, error) {
	gvk := w.GroupVersionKind()
	if !slices.Contains(SupportedKinds, gvk) {
		return nil, errors.Newf("unsupported workload kind %s", gvk.String())
	}
	definition, err := catalog.Get(gvk)
	if err != nil {
		return nil, errors.Wrap(err, "resolve Workload-Map definition")
	}
	encoded, err := json.Marshal(w.Object)
	if err != nil {
		return nil, errors.Wrap(err, "encode workload")
	}
	var document any
	if err := json.Unmarshal(encoded, &document); err != nil {
		return nil, errors.Wrap(err, "decode workload")
	}

	structure := definition.Spec.StructureDefinition
	var templates []podTemplate
	for _, component := range append([]v1alpha1.ComponentDefinition{structure.RootComponent}, structure.ChildComponents...) {
		spec := component.SpecDefinition
		if spec == nil || (spec.PodTemplateSpecPath == nil && spec.PodSpecPath == nil) {
			continue
		}
		if spec.PodTemplateSpecPath == nil {
			return nil, errors.Newf("Workload-Map component %s has no Pod template path", component.Name)
		}
		paths, err := templatePaths(document, *spec.PodTemplateSpecPath)
		if err != nil {
			return nil, errors.Wrapf(err, "locate Pod templates for %s", component.Name)
		}
		for _, path := range paths {
			value, found := lookup(w.Object, path)
			if !found || value == nil {
				// An optional replica type, such as an omitted PyTorchJob Master.
				continue
			}
			template, ok := value.(map[string]any)
			if !ok {
				return nil, errors.Newf("Pod template for %s is not an object", component.Name)
			}
			templates = append(templates, template)
		}
	}
	if len(templates) == 0 {
		return nil, errors.New("workload has no Pod templates to instrument")
	}
	return templates, nil
}

// templatePaths evaluates path(expression) and returns each concrete path.
func templatePaths(document any, expression string) ([][]any, error) {
	query, err := gojq.Parse("path(" + expression + ")")
	if err != nil {
		return nil, errors.Wrap(err, "parse template path")
	}
	var paths [][]any
	iter := query.Run(document)
	for {
		value, ok := iter.Next()
		if !ok {
			return paths, nil
		}
		if err, isErr := value.(error); isErr {
			return nil, errors.Wrap(err, "evaluate template path")
		}
		path, ok := value.([]any)
		if !ok {
			return nil, errors.New("template path is not a path")
		}
		paths = append(paths, path)
	}
}

// lookup follows a jq path through decoded Kubernetes JSON.
func lookup(object map[string]any, path []any) (any, bool) {
	var current any = object
	for _, element := range path {
		switch step := element.(type) {
		case string:
			m, ok := current.(map[string]any)
			if !ok {
				return nil, false
			}
			current, ok = m[step]
			if !ok {
				return nil, false
			}
		case int:
			s, ok := current.([]any)
			if !ok || step < 0 || step >= len(s) {
				return nil, false
			}
			current = s[step]
		default:
			return nil, false
		}
	}
	return current, true
}

// checkTemplateInstrumentation rejects template instrumentation that
// conflicts with jobID. An empty jobID means none is allowed.
func checkTemplateInstrumentation(template podTemplate, jobID string) error {
	labels, err := nestedMap(template, "metadata", "labels")
	if err != nil {
		return err
	}
	if value, ok := labels[JobIDLabel]; ok && value != jobID {
		return errors.Newf("Pod template label %s conflicts with the workload job ID", JobIDLabel)
	}
	terms, _, err := nodeSelectorTerms(template)
	if err != nil {
		return err
	}
	key := ""
	if jobID != "" {
		key = ExclusionKey(jobID)
	}
	for _, term := range terms {
		expressions, err := matchExpressions(term)
		if err != nil {
			return err
		}
		for _, expression := range expressions {
			k, _ := expression["key"].(string)
			if !strings.HasPrefix(k, ExclusionKeyPrefix) {
				continue
			}
			if k != key {
				return errors.New("Pod template carries another workload's Recovery exclusion key")
			}
			if !isExclusionExpression(expression) {
				return errors.New("Pod template constrains the Recovery exclusion key with another operator")
			}
		}
	}
	return nil
}

// instrumentTemplate adds the job ID label and the exclusion expression.
func instrumentTemplate(template podTemplate, jobID, key string) error {
	labels, err := ensureMap(template, "metadata", "labels")
	if err != nil {
		return err
	}
	labels[JobIDLabel] = jobID

	terms, required, err := nodeSelectorTerms(template)
	if err != nil {
		return err
	}
	if required == nil {
		affinity, err := ensureMap(template, "spec", "affinity", "nodeAffinity")
		if err != nil {
			return err
		}
		affinity["requiredDuringSchedulingIgnoredDuringExecution"] = map[string]any{
			"nodeSelectorTerms": []any{map[string]any{"matchExpressions": []any{exclusionExpression(key)}}},
		}
		return nil
	}
	for _, term := range terms {
		if emptyTerm(term) {
			continue
		}
		expressions, err := matchExpressions(term)
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(expressions, func(e map[string]any) bool { return e["key"] == key }) {
			existing, _ := term["matchExpressions"].([]any)
			term["matchExpressions"] = append(existing, exclusionExpression(key))
		}
	}
	return nil
}

// verifyTemplate checks the instrumentation Instrument installs.
func verifyTemplate(template podTemplate, jobID, key string) error {
	if err := checkTemplateInstrumentation(template, jobID); err != nil {
		return err
	}
	labels, err := nestedMap(template, "metadata", "labels")
	if err != nil {
		return err
	}
	if labels[JobIDLabel] != jobID {
		return errors.Newf("Pod template is missing label %s", JobIDLabel)
	}
	terms, required, err := nodeSelectorTerms(template)
	if err != nil {
		return err
	}
	if required == nil {
		return errors.New("Pod template is missing the Recovery exclusion affinity")
	}
	for _, term := range terms {
		if emptyTerm(term) {
			continue
		}
		expressions, err := matchExpressions(term)
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(expressions, func(e map[string]any) bool { return e["key"] == key }) {
			return errors.New("a Pod template node selector term is missing the Recovery exclusion expression")
		}
	}
	return nil
}

// nodeSelectorTerms returns the template's required node selector terms and
// the selector holding them, or a nil selector when none is set.
func nodeSelectorTerms(template podTemplate) ([]map[string]any, map[string]any, error) {
	required, err := nestedMap(template, "spec", "affinity", "nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution")
	if err != nil || required == nil {
		return nil, nil, err
	}
	raw, ok := required["nodeSelectorTerms"]
	if !ok || raw == nil {
		return nil, required, nil
	}
	list, ok := raw.([]any)
	if !ok {
		return nil, nil, errors.New("nodeSelectorTerms is not a list")
	}
	terms := make([]map[string]any, 0, len(list))
	for _, item := range list {
		term, ok := item.(map[string]any)
		if !ok {
			return nil, nil, errors.New("node selector term is not an object")
		}
		terms = append(terms, term)
	}
	return terms, required, nil
}

func matchExpressions(term map[string]any) ([]map[string]any, error) {
	raw, ok := term["matchExpressions"]
	if !ok || raw == nil {
		return nil, nil
	}
	list, ok := raw.([]any)
	if !ok {
		return nil, errors.New("matchExpressions is not a list")
	}
	expressions := make([]map[string]any, 0, len(list))
	for _, item := range list {
		expression, ok := item.(map[string]any)
		if !ok {
			return nil, errors.New("node selector requirement is not an object")
		}
		expressions = append(expressions, expression)
	}
	return expressions, nil
}

// emptyTerm reports a term with no requirements. Kubernetes treats it as
// matching no nodes, so adding an expression would change its meaning.
func emptyTerm(term map[string]any) bool {
	expressions, _ := term["matchExpressions"].([]any)
	fields, _ := term["matchFields"].([]any)
	return len(expressions) == 0 && len(fields) == 0
}

func exclusionExpression(key string) map[string]any {
	return map[string]any{"key": key, "operator": "DoesNotExist"}
}

func isExclusionExpression(expression map[string]any) bool {
	if expression["operator"] != "DoesNotExist" {
		return false
	}
	switch values := expression["values"].(type) {
	case nil:
		return true
	case []any:
		return len(values) == 0
	default:
		return false
	}
}

// nestedMap returns the object at path, nil when any step is absent, or an
// error when a step is not an object.
func nestedMap(object map[string]any, path ...string) (map[string]any, error) {
	current := object
	for _, step := range path {
		raw, ok := current[step]
		if !ok || raw == nil {
			return nil, nil
		}
		next, ok := raw.(map[string]any)
		if !ok {
			return nil, errors.Newf("Pod template field %s is not an object", step)
		}
		current = next
	}
	return current, nil
}

// ensureMap returns the object at path, creating absent objects.
func ensureMap(object map[string]any, path ...string) (map[string]any, error) {
	current := object
	for _, step := range path {
		raw, ok := current[step]
		if !ok || raw == nil {
			created := map[string]any{}
			current[step] = created
			current = created
			continue
		}
		next, ok := raw.(map[string]any)
		if !ok {
			return nil, errors.Newf("Pod template field %s is not an object", step)
		}
		current = next
	}
	return current, nil
}

func canonicalUUID(value string) bool {
	parsed, err := uuid.Parse(value)
	return err == nil && parsed != uuid.Nil && parsed.String() == value
}
