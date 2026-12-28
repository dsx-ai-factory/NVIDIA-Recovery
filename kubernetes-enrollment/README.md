# Kubernetes enrollment

`kubernetes-enrollment` implements
[ADR 0069](../docs/decisions/0069-enroll-direct-kubernetes-workloads-at-admission.md):
Recovery admission for direct Kubernetes workloads and the Events that report
each workload's enrollment outcome. It supports `jobset.x-k8s.io/v1alpha2`
JobSets and `kubeflow.org/v1` PyTorchJobs.

## Workload contract

A workload opts in with the label `recovery.nvidia.com/enabled: "true"` in the
namespace set by `KUBERNETES_ENROLLMENT_NAMESPACE`, which must carry the same
label. Workloads in any other namespace follow native admission and receive no
Events, even when that namespace carries the label. Policy is set with
annotations:

| Annotation | Values | When omitted |
| --- | --- | --- |
| `recovery.nvidia.com/stop-on-application-error` | `true`, `false` | `true` |
| `recovery.nvidia.com/failed-node-exclusion` | `true`, `false` | `true` |
| `recovery.nvidia.com/max-excluded-nodes` | integer >= 1; only with exclusion enabled | `2` when exclusion is enabled |
| `recovery.nvidia.com/max-restarts` | integer >= 0 | resolved by the recovery policy layer |

Use canonical decimal strings for both integer annotations. Use digits only,
with no leading zeros except for `"0"` itself. The maximum is `2147483647`.

On CREATE, admission rejects malformed values, unknown `recovery.nvidia.com/`
annotations, workloads it cannot instrument, and workloads that already carry
Recovery identity, such as a manifest exported from an admitted workload.
Remove the copied `recovery.nvidia.com/job-id` labels and
`recovery.nvidia.com/exclude-*` affinity expressions before resubmitting.

Otherwise admission writes the resolved policy back as annotations and
allocates a job ID in
`recovery.nvidia.com/job-id` on the workload and every Pod template. It also
adds a required `DoesNotExist` node affinity expression for
`recovery.nvidia.com/exclude-<job ID without dashes>` to every nonempty node
selector term, including when exclusion is disabled. All other placement is
preserved.

Admission establishes enrollment at CREATE. UPDATE validation rejects late
opt-in, adding a job ID to a workload that missed admission, changing the job
ID, and adding, removing, or changing a policy annotation on an opted-in workload
that carries a Recovery job ID. To change policy, submit a new workload. UPDATE
validation also protects required instrumentation and allows native writes such
as suspend and resume. Removing the opt-in label permanently ends Recovery
management and may include a policy edit in the same request. The workload
cannot opt in again, and Recovery ignores its later edits.

Clients may resubmit their own manifest, for example by server-side apply with
the same field manager or by a full replacement. Before validation, UPDATE
admission restores the Recovery fields such an update drops from a workload
that is enrolled and still opted in. It restores the same job ID, the template
labels and exclusion expressions, and each omitted policy annotation whose
value equals the default. Other placement is unchanged. Values in the request
are never overwritten. Omitting a non-default policy value, such as a disabled
exclusion or an explicit restart budget, is still a policy change and is
rejected. Late opt-ins and workloads that missed admission get nothing restored.

The [`enrollment`](enrollment) package is the shared parser and verifier.
Components that act on a workload must call `enrollment.AuthorizeRecovery`
with the live object, the job ID, and the job's scheduler metadata. That
check also requires the live UID to match `workload_uid`.

The mutating webhook runs once per request. If a later mutating webhook adds a
node selector term, that term lacks the exclusion expression, and the workload
is reported as unmanaged.

## Events

These Events only report enrollment and restart-budget status. Workload
recovery currently supports Slurm and Slurm-on-Kubernetes through Slinky. See
the [project README](../README.md).

For opted-in workloads in its configured namespace, the process writes one
Event per workload UID and reason.

- `RecoveryUnmanaged` (Warning) explains why the persisted workload failed
  enrollment verification. Recovery stays inactive while verification fails.
  A policy annotation that fails verification cannot be corrected in place
  on an opted-in workload that carries a Recovery job ID. Submit a new workload to rerun CREATE
  enrollment.
- `RecoveryRestartBudgetZero` (Normal) reports an effective restart budget of zero.

The Event name is derived from the reason and UID, so the API server
deduplicates while the Event exists. After the Event expires, it can be written
again the next time the workload is reconciled.

## Deployment

[`config/webhooks.yaml`](config/webhooks.yaml) registers the webhooks. Before
applying it, render `${KUBERNETES_ENROLLMENT_NAMESPACE}` with the same value as
the process's `KUBERNETES_ENROLLMENT_NAMESPACE`:

```sh
KUBERNETES_ENROLLMENT_NAMESPACE=training \
  envsubst '${KUBERNETES_ENROLLMENT_NAMESPACE}' < config/webhooks.yaml > webhooks.rendered.yaml
```

Both registrations select that namespace by its `kubernetes.io/metadata.name`
label together with the opt-in label. The API server rejects the unrendered
placeholder, so a missed rendering step fails instead of falling back to a
default namespace. The handlers also ignore requests from any other namespace.
If the rendered namespace and the process setting differ, workloads in the
configured namespace miss admission and receive `RecoveryUnmanaged` Events.
Also set the Service namespace and CA bundle for your installation.

The mutating webhook fails open. Workloads still start during an outage and
stay unmanaged, and UPDATE restoration is skipped. The validating webhook fails
closed for opted-in workloads in the configured namespace.

Admission and Event reporting use the supported kinds whose CRDs the API server
serves at startup. If you install a supported CRD later, restart enrollment to
enable both for that kind. After the restart, opted-in workloads created
without the required instrumentation receive a `RecoveryUnmanaged` Event.
Submit a fresh workload to run CREATE enrollment.

| Variable | Default | Meaning |
| --- | --- | --- |
| `KUBERNETES_ENROLLMENT_NAMESPACE` | required | The single namespace this process enrolls and reports Events for; render `config/webhooks.yaml` with the same value. |
| `KUBERNETES_ENROLLMENT_DEFAULT_MAX_RESTARTS` | required | Budget used when `max-restarts` is omitted; must match the component that applies restarts. Zero is valid. |
| `KUBERNETES_ENROLLMENT_WEBHOOK_PORT` | `9443` | Admission HTTPS port. |
| `KUBERNETES_ENROLLMENT_CERT_DIR` | `/tmp/k8s-webhook-server/serving-certs` | Directory containing `tls.crt` and `tls.key`. |
| `KUBERNETES_ENROLLMENT_PROBE_ADDRESS` | `:8081` | `/readyz` address; `0` disables it. |

The service account needs `get`, `list`, and `watch` on `jobsets` and
`pytorchjobs`, plus `create` on `events`, in the configured namespace.

## Verification

Run both commands from the repository root.

```sh
make GO_PACKAGES=kubernetes-enrollment verify-go
make test-go-envtest
```
