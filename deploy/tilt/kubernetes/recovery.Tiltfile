# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Opt-in recovery stack for the direct Kubernetes profile, included by
# ./Tiltfile when KUBERNETES_DEV_RECOVERY_STACK is set. It deploys enrollment
# admission, workload discovery, and the Job Manager, Watcher, attribution and
# API Gateway backend into the nvidia-recovery namespace. Workloads stay in
# recovery-dev and Pod and node logs come from that namespace's Loki. The stack
# stops at Advice: nothing here applies Advice to a workload.

# When KUBERNETES_DEV_RECOVERY_STACK includes this file, refuse an unowned
# cluster before it registers anything, including under a direct `tilt up`; a
# failed Tiltfile load applies nothing, including ./Tiltfile's resources. Its
# allow_k8s_contexts matches only a context name, and Tilt itself allows any
# cluster it detects as Kind. owned-cluster.sh checks the ownership record
# against the profile's own kubeconfig, but Tilt deploys through its own
# kubeconfig, which it hands to local() as KUBECONFIG (possibly as a copy). So
# also require Tilt's context to be the owned one, and the cluster identity
# read through Tilt's kubeconfig to match the record.
local(
    ['bash', '-c', '\n'.join([
        'source "$1" && require_owned_cluster || exit 1',
        'expected="$(cat "$owned_state/owned")"',
        'observed=""',
        'if [[ "$2" == "$owned_context" ]]; then',
        '  observed="$(kubectl --context "$2" --request-timeout=30s \\',
        "    get namespace kube-system -o jsonpath='{.metadata.uid}')\" || observed=''",
        'fi',
        'if [[ "$2" != "$owned_context" || -z "$observed" || "$observed" != "$expected" ]]; then',
        '  echo "Tilt does not target the owned cluster: KUBECONFIG=${KUBECONFIG:-<unset>}," \\',
        '    "context ${2:-<none>} (want $owned_context), kube-system UID ${observed:-<unreadable>}" \\',
        '    "(want $expected). Run deploy/tilt/kubernetes/dev.sh up." >&2',
        '  exit 1',
        'fi',
    ]), 'owned-cluster', os.path.abspath('owned-cluster.sh'), k8s_context()],
    quiet=True,
    echo_off=True,
)

repo = '../../..'
release = 'nvidia-recovery'
namespace = 'nvidia-recovery'

# Keep a developer's shared Docker caches intact during interactive runs. Under
# `tilt ci`, keep Tilt's default pruning so CI runners do not accumulate images.
if config.tilt_subcommand != 'ci':
    docker_prune_settings(disable=True)

k8s_yaml(blob('\n'.join([
    'apiVersion: v1',
    'kind: Namespace',
    'metadata:',
    '  name: ' + namespace,
])))

# Same attribution provider as the Slurm E2E: the upstream service at the
# repository's pinned revision, built locally.
attribution_ref = str(local(['bash', repo + '/scripts/ci/resolve-attribution-source-ref.sh'], quiet=True)).strip()
attribution_dir = os.environ.get('ATTRIBUTION_SOURCE_DIR', '/tmp/heimdall-attribution-source-' + attribution_ref[:12])
local([
    repo + '/deploy/tilt/prepare-attribution-source.sh',
    attribution_dir,
    os.environ.get('ATTRIBUTION_SOURCE_URL', 'https://github.com/dsx-ai-factory/attribution.git'),
    attribution_ref,
])
# Attribution images are built for linux/amd64, the qualified platform, as in
# the Slurm E2E. ATTRIBUTION_BUILD_PLATFORM=linux/arm64 opts into native arm64
# images for local functional testing on arm64 hosts; that platform is
# unqualified and its overlay lifts the charts' amd64 node selector.
attribution_platform = os.environ.get('ATTRIBUTION_BUILD_PLATFORM', 'linux/amd64')
if attribution_platform not in ['linux/amd64', 'linux/arm64']:
    fail('ATTRIBUTION_BUILD_PLATFORM must be linux/amd64 or linux/arm64, not ' + attribution_platform)
attribution_build_env = {'ATTRIBUTION_BUILD_PLATFORM': attribution_platform}
custom_build(
    'attribution-adapter',
    command=[repo + '/deploy/tilt/build-attribution-adapter.sh', attribution_dir],
    env=attribution_build_env,
    deps=[
        repo + '/attribution_adapter',
        repo + '/recovery_libs',
        repo + '/pyproject.toml',
        repo + '/uv.lock',
        repo + '/deploy/tilt/build-attribution-adapter.sh',
        attribution_dir + '/service/service-app/nvidia_attribution_client',
    ],
)
custom_build(
    'attribution-service',
    command=[repo + '/deploy/tilt/build-attribution-service.sh', attribution_dir],
    env=attribution_build_env,
    deps=[
        repo + '/deploy/tilt/build-attribution-service.sh',
        attribution_dir + '/LICENSE',
        attribution_dir + '/service/service-app/Dockerfile',
        attribution_dir + '/service/service-app/Dockerfile.dockerignore',
        attribution_dir + '/service/attribution-lib',
        attribution_dir + '/service/service-app',
    ],
)

docker_build('job-manager', repo, dockerfile=repo + '/job_manager/Dockerfile')
docker_build('watcher', repo, dockerfile=repo + '/watcher/Dockerfile')
docker_build('anomaly-detection-isolator', repo, dockerfile=repo + '/anomaly_detection_isolator/Dockerfile')
docker_build('api-gateway', repo + '/api-gateway', dockerfile=repo + '/api-gateway/Dockerfile')
docker_build('notifications', repo, dockerfile=repo + '/notifications/Dockerfile')
for component in ['kubernetes-job-controller', 'kubernetes-enrollment']:
    docker_build(
        component, repo,
        dockerfile='Dockerfile.go-component',
        build_args={'COMPONENT': component},
        only=[component, 'api-gateway/go.mod', 'api-gateway/go.sum', 'api-gateway/gen/go/heimdall/v1'],
    )

# The chart's local and Bitnami dependencies are resolved from the repository root.
local(['bash', '-c', 'cd "$1" && deploy/tilt/refresh-nvidia-recovery-deps.sh', 'refresh', repo])
k8s_yaml(helm(
    repo + '/deploy/helm/nvidia-recovery',
    name=release,
    namespace=namespace,
    values=[
        repo + '/scripts/ci/e2e/values/stack-local.yaml',
        repo + '/deploy/tilt/services/attribution/stack-values.yaml',
        'recovery-values.yaml',
    ] + (['recovery-values-arm64.yaml'] if attribution_platform == 'linux/arm64' else []),
))

# Tilt owns the serving Secret and the webhook registration together with the
# enrollment server, so `tilt down` cannot leave a fail-closed validating
# webhook without its server. The rendered Secret carries the local dev key.
watch_file('install-enrollment-webhook.sh')
watch_file(repo + '/kubernetes-enrollment/config/webhooks.yaml')
k8s_yaml(blob(str(local(['bash', './install-enrollment-webhook.sh', 'render'], quiet=True, echo_off=True))))
k8s_yaml('enrollment.yaml')
k8s_resource(
    'nvidia-recovery-enrollment',
    objects=[
        'nvidia-recovery-enrollment:serviceaccount',
        'nvidia-recovery-enrollment:role',
        'nvidia-recovery-enrollment:rolebinding',
        'nvidia-recovery-enrollment-tls:secret',
        'nvidia-recovery-enrollment:mutatingwebhookconfiguration',
        'nvidia-recovery-enrollment:validatingwebhookconfiguration',
    ],
    resource_deps=['jobset'],
    labels=['recovery'],
)
local_resource(
    'enrollment-namespace',
    cmd=['bash', './install-enrollment-webhook.sh', 'enable-namespace'],
    deps=['install-enrollment-webhook.sh', 'owned-cluster.sh'],
    resource_deps=['jobset'],
    labels=['recovery'],
)
local_resource(
    'node-syslog',
    cmd=['bash', './install-node-syslog.sh'],
    deps=['install-node-syslog.sh', 'owned-cluster.sh', 'alloy-node-syslog-values.yaml'],
    resource_deps=['pod-logs'],
    labels=['recovery'],
)

k8s_yaml('discovery.yaml')
k8s_resource(
    'kubernetes-job-controller',
    objects=[
        'kubernetes-job-controller:serviceaccount',
        'kubernetes-job-controller:role',
        'kubernetes-job-controller:rolebinding',
    ],
    # Discovery reads open attempts from the backend before it starts watching.
    resource_deps=['jobset', release + '-api-gateway', release + '-job-manager'],
    labels=['recovery'],
)
for workload in ['job-manager', 'watcher', 'anomaly-detection-isolator', 'api-gateway', 'attribution-adapter']:
    k8s_resource(release + '-' + workload, resource_deps=['pod-logs'], labels=['recovery'])
