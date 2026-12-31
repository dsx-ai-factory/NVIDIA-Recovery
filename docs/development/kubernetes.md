# Direct Kubernetes development

[ADR 0056](../decisions/0056-establish-kubernetes-local-development-foundation.md)
defines this CPU-only environment: Kind, JobSet, the default Kubernetes scheduler,
and isolated staged scenarios. The profile also deploys Advice Operator with a
stateful mock API Gateway to test Advice custom-resource reconciliation. It does
not prove workload recovery correctness. The existing [Slurm/Slinky tutorial](../getting-started.md)
continues to use the root Tiltfile.

Install Make, Docker, Kind (0.31.0 or later), kubectl, Helm, Tilt, and uv. The
opt-in recovery stack below also needs Docker Buildx, Git, and OpenSSL. The profile pins
Kubernetes to `kindest/node:v1.35.0` and JobSet to `v0.12.0`; network access is
needed for their public images and release manifests. JobSet is installed with
the upstream [server-side apply procedure](https://jobset.sigs.k8s.io/docs/installation/).

From the repository root:

```bash
# Start Kind and keep Tilt running for interactive development.
make dev-k8s

# In another terminal, run the workload and Advice Operator scenarios.
make dev-k8s-test

# Exercise concurrent ownership/isolation, then repeat against the same cluster.
make dev-k8s-test K8S_TEST_ARGS="-n 2"
make dev-k8s-test K8S_TEST_ARGS="-n 2"

# Stop Tilt with Ctrl-C, then delete this profile's cluster.
make dev-k8s-down
```

For automation, `make dev-k8s-ci`
converges the environment and exits; use `make dev-k8s-test` and
`make dev-k8s-down` afterward.
Override its default 10-minute convergence timeout with `K8S_DEV_CI_TIMEOUT`.
Pass pytest options through `K8S_TEST_ARGS`.

Tilt installs the upstream Alloy and Loki charts for the Pod log smoke test.
The [reference Alloy values](../../deploy/tilt/kubernetes/alloy-values.yaml)
run Alloy as a DaemonSet that tails, through the Kubernetes API, only Pods on
its own node carrying the enrollment job label. The label value becomes
`job_id`; Pod UID, container, and node become labels, and each line keeps the
Kubernetes-reported source timestamp. Application output is not parsed, so its
content cannot change these labels. Lines use `appName="kubernetes-app-log"`,
separate from Slurm's `slurm-app-log`, which every repository-provided Watcher
and recovery query selects by default. Only the opt-in recovery stack's
overlay below points Watcher and attribution at `kubernetes-app-log`. By
default, Kubernetes logs are not recovery-eligible and this profile deploys no
Watcher or Job Manager.
Run just the collector test with
`make dev-k8s-test K8S_TEST_ARGS="-k enrolled_pod_stdout"`.
The fixture supplies the enrollment label in place of the enrollment webhook.
It prints one JSON-shaped stdout line with conflicting identity fields and
requires Loki to return it unchanged, at its source timestamp, under the Pod's
metadata.

### Recovery stack and attribution scenario

Set `KUBERNETES_DEV_RECOVERY_STACK=1` on `make dev-k8s` and `make dev-k8s-test`
to add the [recovery stack](../../deploy/tilt/kubernetes/recovery.Tiltfile). It
installs these components in the `nvidia-recovery` namespace:

- enrollment admission for `recovery-dev`;
- workload discovery;
- the Slurm E2E backend: MySQL, RabbitMQ, Job Manager, Watcher, the anomaly
  detection isolator, API Gateway, Notifications, the attribution adapter, and
  the upstream attribution service at the pinned revision.

It also adds a second Alloy release in `recovery-dev` that tails the Kind
node's `/var/log/syslog` as `component="journal"`, with the node in
`node_name` and no workload identity. Kind nodes log to the journal, so the file
holds only lines that fault injection appends. That collector starts at the
end of the file, so a restart does not ingest earlier faults again. Tilt
applies the enrollment webhook registration, rendered with a local CA, together
with the enrollment server, so `tilt down` removes both.

Building the attribution service needs network access to its public source
repository. By default the attribution images are built for `linux/amd64`, the
default and authoritative platform, and their charts schedule them only on
amd64 nodes. On an arm64 host such as Apple Silicon, opt into native arm64
attribution images for local functional testing:

```bash
KUBERNETES_DEV_RECOVERY_STACK=1 ATTRIBUTION_BUILD_PLATFORM=linux/arm64 make dev-k8s
```

That setting builds both attribution images for `linux/arm64` and applies
[an overlay](../../deploy/tilt/kubernetes/recovery-values-arm64.yaml) that lifts
the amd64 node selector. arm64 attribution is unqualified, and results from it
show functional behavior only. The local runs of this scenario so far used these
arm64 builds; amd64 results are authoritative. The test wrapper reports the
platform requirement if the attribution Deployments do not become ready.

The recovery stack adds many file watchers. When several Kind clusters share
one Docker VM, as with colima or Docker Desktop, raise
`fs.inotify.max_user_instances` to at least 1024 inside that VM, for example
with `sudo sysctl -w fs.inotify.max_user_instances=1024`. Otherwise Pods and
controllers can fail to start their file watches.

The [overlay values](../../deploy/tilt/kubernetes/recovery-values.yaml) point
Watcher and attribution at this profile's Loki: Pod stdout for application
logs, and node syslog for system logs. Two Job Manager settings govern
discovered attempts:

- `adi_kubernetes_rank_estimate_enabled` is on by default: while
  `adi_attribution_request_emit_enabled` is on, discovered Kubernetes attempts
  request attribution. The Job Manager chart turns emission on; the packaged
  `job_manager_config.yaml` leaves it off. Set the rank estimate to `false` to
  opt discovered attempts out; Slurm attempts are unaffected. Job Manager
  claims at most one attribution request per attempt, so changing the setting
  later does not trigger a second request. Discovery publishes no GPU count,
  so the attribution adapter always assigns `fact_default_ranks_per_node` (8)
  contiguous ranks to each allocated node. Node-named signals, such as the
  node syslog Xid this E2E injects, attribute from the log stream's node and
  do not depend on ranks. Rank-named application signals can map to the wrong
  node when a node has other than 8 GPUs, or when the allocated-node order
  differs from the launcher's rank order.
- `kubernetes_discovery_restart_advice_enabled` is off by default; the overlay
  turns it on. It gives discovered attempts a requeue spec, so attribution
  can finalize restart Advice. Job Manager refuses to start with it unless
  Advice management and attribution request emission are on and the rank
  estimate is not set to `false`.

With the default settings, the lifecycle recommendations Job Manager writes
for discovered Kubernetes attempts, such as terminate or release Advice, keep
`scheduler=kubernetes`, where Job Manager previously stamped
`scheduler=slurm`. This is a behavior change with default settings. Lifecycle
recommendations for other attempts are still stamped `scheduler=slurm`, and
hidden issue-only Advice records still copy the attempt's scheduler metadata
unchanged. Chart installs with default settings also now send attribution
requests for discovered Kubernetes attempts. After an upgrade, an open
discovered attempt whose anomaly was skipped while the setting was off can
request attribution on its next update. With
`kubernetes_discovery_restart_advice_enabled` on, discovered attempts that end
can be counted by Job Manager's `unexpected_early_stopp_requeue_jobs` gauge,
like other requeue-managed attempts, because nothing restarts them.

`kubernetes_discovery_restart_advice_enabled` is off by default and intended
for development and test stacks until a Kubernetes restart consumer and
enrolled-policy checks exist; Job Manager does not enforce that. With it on,
restart decisions neither evaluate the workload's enrolled restart budget nor
verify its enrollment, so a workload with a zero restart budget or unverified
enrollment can still receive restart Advice.

Let held restarts finalize before turning these settings off. Turning them
off stops new restart decisions, and a restart already held can still be
finalized. But if Job Manager stops after holding a restart and before
claiming its attribution request, and the settings are then turned off, that
hold is never finalized.

The overlay also turns off Watcher's no-output hang workflow (`noprogress`,
which raises `HANGNOOUTPUT`) for Kubernetes workloads. It stays off until
Watcher is qualified to scope its silence timers to the current attempt's Pods
and to reject a stale source.

With the variable set, the test wrapper waits for the stack and for a
server-side dry run of an opted-in JobSet to be stamped by admission. It also
passes `--recovery-stack`, which runs the recovery-stack cases. Without that
option they are skipped. Run only the enrollment and attribution cases with
`KUBERNETES_DEV_RECOVERY_STACK=1 make dev-k8s-test K8S_TEST_ARGS="-k 'jobset_enrollment or attribution'"`.

The enrollment case submits an opted-in JobSet without a job ID. It checks
that the UUID assigned at admission reaches the Pod template, the worker Pod,
and the Loki stream.

The attribution case submits an enrolled JobSet and waits until discovery
records attempt 0 with its start time. A short-lived root Pod on the worker's
node then runs the shared injector with Slurm scenario 42's XID 79 kernel
fixture. That Pod mounts only the node's syslog file. Once Loki serves the
fault record for this run, the worker prints a crash line and keeps running.
The scenario requires:

- a Watcher CRASH bound to attempt 0 whose file identity is the worker Pod UID;
- a CONFIRMED `XID-79-GPU_HAS_FALLEN_OFF_THE_BUS` attribution for the worker's
  node;
- finalized Restarted Advice that keeps `scheduler=kubernetes` and excludes
  that node;
- one Advice update audit event whose old snapshot is the held restart
  (`finalized=false`) and whose new snapshot is finalized under a higher
  generation, and the audited attribution request and response.

It runs alone, because a node fault affects every attempt on that node. Its
Kubernetes access and loopback port-forwards to Job Manager, Notifications,
API Gateway, and Loki run only after the profile's ownership check passes. Nothing applies
the Advice; the workload is deleted at the end. Injected faults stay in the
node's syslog for the cluster's life, so a negative-control scenario (no
fault, no Advice) needs a fresh cluster.

In CI, the [Kubernetes recovery E2E](../../.github/workflows/e2e-kubernetes-recovery.yml)
workflow runs `make dev-k8s-ci` and `make dev-k8s-test` with the recovery stack
on an amd64 runner. It uses the default amd64 attribution build and publishes
the JUnit report and the `run-*` directories. It is informational and runs only
when dispatched manually from `main` or from a copy-pr-bot `pull-request/<number>`
branch.

GitHub can dispatch the workflow only after its file exists on `main`, so a
small precursor PR must add it first. Only copy-pr-bot creates the
`pull-request/<number>` mirror, under the [CI approval policy](../governance/ci-approval.md).
It mirrors a ready-for-review PR automatically only when its author and signed
committers are trusted. It mirrors a draft PR, or an untrusted head, only after a
vetter listed in [`.github/copy-pr-bot.yaml`](../../.github/copy-pr-bot.yaml)
comments `/ok to test <full-current-head-sha>`, and each later push to that
head needs a fresh approval. Until a mirror of the current head exists, run the
same `make` commands manually on an amd64 host.
The stack pulls many public images; on shared runners, anonymous Docker Hub
rate limits can make runs fail intermittently.

Cluster creation and controller readiness are outside pytest. The test wrapper
waits for JobSet, the mock gateway, Advice Operator, Alloy, and Loki, then opens a temporary
loopback-only port-forward to the mock fixture API. It closes the port-forward
when pytest exits. A failed run
leaves the cluster available for diagnosis until explicit teardown.

The default cluster is `nvr-kubernetes-dev`. Set `KUBERNETES_DEV_CLUSTER` on
every command to use another name. The wrapper stores its kubeconfig and
ownership identity under `deploy/tilt/tmp/<cluster>/`, without touching the
user's kubeconfig. It refuses to adopt an existing unowned cluster or delete a
replacement cluster with a different identity. Repeating `up` reuses the owned
cluster. Teardown deletes the entire owned development cluster, including any
additional workloads deliberately deployed there.

If cluster creation fails after the API becomes reachable, the wrapper records
the cluster identity and returns the creation error. Retry `make dev-k8s` or
remove it with `make dev-k8s-down`. If the new cluster's identity cannot be read,
the wrapper attempts to delete that bootstrap attempt instead. A cleanup failure
is reported and preserves the kubeconfig for manual recovery; existing unowned
clusters are still refused.

Each test invocation writes a separate `run-*` directory beneath that state
directory: JUnit output, trace timeline, and pytest artifacts with failure
diagnostics (workload and Pod state, Events, and logs). Teardown preserves these
reports. For manual inspection, use:

```bash
KUBECONFIG="$PWD/deploy/tilt/tmp/nvr-kubernetes-dev/kubeconfig" kubectl get pods -A
```

To exercise failure reporting, set `KUBERNETES_SMOKE_IMAGE` to a nonexistent
image tag and select one case with
`make dev-k8s-test K8S_TEST_ARGS="-k '[0]'"`. The scenario fails after
its 180-second readiness deadline, records the image-pull Events and Pod state,
and still cleans up its owned workload. Unavailable container logs are recorded
as diagnostic errors, rather than hiding the original scenario failure.

The workload smoke scenario submits a small CPU JobSet, observes its expected
Pods running, then removes only its own resources. Advice scenarios supply
scoped fixture records to the mock gateway and observe the operator's Advice
resources for creation, updates, removal, and owner validation. Owner-guard
scenarios replay Kubernetes watch events from before source changes, detecting
invalid writes even when garbage collection immediately removes them. The operator
consumes the unchanged public gRPC `ListAdvice` API; fixture control belongs to
the mock, not to a production service. Each scenario has its own fixture scope
and workload identity so concurrent runs cannot replace each other's advice.

Tilt builds the production Advice Operator image and renders its standalone
Helm chart. It separately builds the existing mock gateway executable without
Slurm. The standalone chart grants the operator `get` on JobSets so it can validate
their owner UIDs; no additional development-only RBAC is needed. The
operator polls the mock every second across namespaces. Both services live in
`recovery-dev`, and the fixture API is exposed only through a cluster-internal
Service and the test wrapper's temporary loopback port-forward.

These tests qualify the operator's public gRPC-to-Kubernetes boundary against a
controlled backend, not the real API Gateway/backend stack or full recovery.
No Slurm attempts, GPU drivers, or alternative scheduler are required. Further
components can add ordinary Tilt builds and resources as dependencies arrive. Set
`KUBERNETES_DEV_KIND_CONFIG` to a Kind config with additional worker nodes
before creating a new cluster for placement experiments. The optional
[Workload-Map qualification profile](../../tests/workload_map/README.md) installs
PyTorchJob and KAI controllers and exercises the Recovery-relevant CRD lifecycle.

JobSet ownership is the current integration contract. The backend supplies the
owner API version, kind, name, and UID in Advice scheduler metadata; the
operator validates that identity before writing the owner reference. Kubernetes
garbage collection removes Advice when the JobSet is deleted, while owner
validation skips creation when its lookup finds a missing, mismatched, or
terminating owner. The lookup and Advice write are not atomic, so deletion
starting between them can still race an in-flight write. Advice routing may
require revisiting this ownership and lifecycle relationship; this integration
does not establish a general routing policy.

## Workload-Map qualification

The [Workload-Map experiment](../../tests/workload_map/README.md) uses this
foundation to qualify upstream definition interpretation and JobSet lifecycle
behavior without Recovery services. `make verify-workload-map` runs the
cluster-free checks; `make test-workload-map-live` uses an explicitly selected
existing test cluster. Its test entry point is independent of Advice Operator
fixtures and environment provisioning.
