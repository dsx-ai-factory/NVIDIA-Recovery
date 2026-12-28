# ADR 0069: Enroll Direct Kubernetes Workloads at Admission

Status: proposed

Date: 2026-11-23

> **Implementation note (2026-12-03):** The [enrollment service](../../kubernetes-enrollment/README.md)
> scopes admission and Events to one configured namespace and the supported kinds served at startup,
> runs CREATE mutation once, and fails UPDATE validation closed while restoring Recovery-owned fields
> during reapply.

## Context

Workload owners need to opt in before the first Pod is created. The native
controllers may make Pod templates immutable, so the exclusion rule must be
present before they act. [ADR 0058](0058-qualify-workload-map-independently.md)
qualifies pre-create transformation and propagation to initial and replacement
Pods for JobSet and PyTorchJob under default and KAI scheduling. That
qualification establishes feasibility for preinstalled exclusion affinity.
Installed webhook behavior and actual excluded-node avoidance are verified
during implementation.

## Decision

The direct Kubernetes Recovery integration owns admission, outside the vendored
Advice Operator. Scope CREATE mutation to opted-in
`jobset.x-k8s.io/v1alpha2` JobSets and `kubeflow.org/v1` PyTorchJobs in enabled
namespaces. Use `failurePolicy: Ignore` for Recovery CREATE webhooks so a
webhook outage lets workloads proceed through native admission. Any final
CREATE validator must allow creation despite missing Recovery instrumentation
when the mutator was skipped or a later mutator removed it. Recovery
treats the resulting workload as unmanaged. Unlabeled
workloads follow native admission, and native controllers retain lifecycle
ownership. Use one shared policy parser for admission and reconciliation.
Default stop-on-application-error and failed-node exclusion to enabled,
preserve explicit overrides, and support a configurable exclusion cap. A
responding mutator rejects malformed values, unsupported configurations, and
opted-in workloads it cannot instrument.

Use the qualified Workload-Map definitions to locate Pod templates. Admission
allocates a fresh Recovery job UUID and a Recovery-owned exclusion key per
creation, including for generated names.
Reject conflicting Recovery instrumentation. For every enrolled workload, add
a required `DoesNotExist` expression for that key to each nonempty node selector
term, even when exclusion is disabled, so verification and restoration use
one instrumentation shape regardless of policy.
If required node affinity is absent, create a term containing the expression.
Preserve empty selectors and terms, which already match no nodes, along with
all other placement settings. Limit the patch to Recovery-owned additions and
make repeated mutation idempotent. The recovery reconciler labels Nodes with
the exclusion key only for workloads whose policy enables exclusion.
Keep admission side-effect-free and
independent of reconciler and backend availability.

Admission establishes enrollment and policy at CREATE. Reject updates that
add, remove, or change a policy annotation on an opted-in workload that carries
a Recovery job ID. Changing policy for an enrolled workload requires a fresh
submission. Removing the opt-in label permanently ends Recovery management and
may include a policy edit in the same request. The workload cannot opt in
again, and Recovery ignores its later edits. Reject late opt-in. Protect the
exclusion key and required instrumentation on updates. UPDATE validation must
allow native suspend and resume operations that leave Recovery policy and
instrumentation intact. Discovery records the persisted workload's Kubernetes UID as
`scheduler_metadata.workload_uid` on the corresponding job record. Before
authorizing recovery, the reconciler verifies enrollment instrumentation,
persisted policy, and every applicable template. It requires the live job UUID
and Kubernetes UID to match the job record. This prevents applying an existing
job record to a different workload that carries the same job UUID.

Recovery treats an opted-in workload as unmanaged while its persisted
instrumentation fails verification. The reconciler emits a workload-associated
`RecoveryUnmanaged` Event explaining the verification failure. Submitting a
fresh workload is the supported way to rerun CREATE enrollment.
On an opted-in workload that carries a Recovery job ID, a persisted policy
that fails verification cannot be corrected by UPDATE.

Discovery retains attempt history for identifiable workloads even when
verification fails. It uses that history to reconcile after a restart.
A running attempt describes execution and grants no recovery authority.
Discovery requires both a canonical job UUID and a Kubernetes object UID
to publish an attempt. For now, operators use
the Event to diagnose failed verification. The jobs API and dashboard
cannot distinguish unmanaged attempts from lifecycle state alone. Add a
separate management status when a remote consumer needs that distinction.

Admission accepts an explicit zero or an omitted restart budget. The recovery
policy layer resolves the effective budget. An enrolled workload with an
effective budget of zero remains observable and eligible for failure reporting.
Recovery issues no restart and emits a distinct Kubernetes Event explaining the
zero budget. The enrollment
reconciler writes both Events after persistence, using the workload UID and
reason to deduplicate while the Event exists.

## Consequences

- During implementation, verify this contract through the installed webhook
  and Kubernetes API on the [qualified matrix](../../tests/workload_map/README.md).
  Cover opt-in, defaults, explicit overrides, invalid configurations,
  acceptance of zero and omitted budgets, zero-budget Events, dry runs,
  generated names, and preserved placement on initial and replacement Pods.
  Verify that exclusion-disabled workloads receive the affinity at CREATE
  and that an UPDATE to an opted-in workload cannot change policy.
  Submit an opted-in workload without enrollment instrumentation during a
  webhook outage. After Recovery returns, verify the same UID remains
  unmanaged while instrumentation is missing and receives the unmanaged Event.
  If a final CREATE validator is installed, repeat with only the mutator
  unavailable. Verify that suspend and resume pass UPDATE validation.
  Verify that late opt-in and missing instrumentation cannot authorize recovery.
  Verify that a workload carrying an existing job UUID fails authorization
  when its Kubernetes UID differs from the recorded `workload_uid`.
- **Policy.** Choose metadata keys, allowed controller settings, the cap
  default and exhaustion behavior.
- **Enrollment.** Choose the per-create key scheme and whether Event
  redelivery after expiry is acceptable. The
  reconciler must be able to observe opted-in workloads without admission
  metadata to report an unmanaged workload.
- **Deployment.** Decide whether admission needs a separate Deployment to
  stay available through reconciler disruptions.

## Alternatives Rejected

- Edit policy in place after CREATE, such as disabling exclusion. Submit a
  fresh workload to change its policy.
- Block opted-in CREATE requests while the webhook is unavailable. The
  availability contract allows these workloads to start unmanaged.
- Mutate the parent after creation. The controller can create the first Pods
  before reconciliation, and existing templates may be immutable.
- Mutate child Pods on CREATE. Recovery would need to resolve ownership and
  enrollment on every child admission across distinct controller hierarchies.
  Parent admission installs the rule once and lets native controllers propagate it.
