# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

def advisor_gateway_endpoint(manifests):
    """Read the gateway's internal gRPC endpoint from the rendered stack."""
    endpoints = []
    for obj in decode_yaml_stream(manifests):
        if not obj or obj.get('kind') != 'Service':
            continue
        metadata = obj['metadata']
        labels = metadata.get('labels', {})
        if not labels.get('helm.sh/chart', '').startswith('api-gateway-'):
            continue
        if metadata['name'] == labels.get('app.kubernetes.io/full-name'):
            continue
        for port in obj['spec']['ports']:
            if port['name'] == 'grpc':
                endpoints.append(metadata['name'] + ':' + str(port['port']))
    if len(endpoints) != 1:
        fail('expected one internal API Gateway gRPC endpoint, got ' + str(endpoints))
    return endpoints[0]
