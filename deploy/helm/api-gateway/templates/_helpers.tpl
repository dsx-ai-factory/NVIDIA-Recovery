{{/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
*/ -}}
{{/* vim: set filetype=mustache: */}}
{{/*
Expand the name of the chart.
*/}}
{{- define "api-gateway.name" -}}
  {{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "api-gateway.fullname" -}}
  {{- if .Values.fullnameOverride -}}
    {{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
  {{- else -}}
    {{- $name := default .Chart.Name .Values.nameOverride -}}
    {{- if contains $name .Release.Name -}}
      {{- .Release.Name | trunc 63 | trimSuffix "-" -}}
    {{- else -}}
      {{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
    {{- end -}}
  {{- end -}}
{{- end -}}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "api-gateway.chart" -}}
  {{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}


{{/*
Create the name of the service account to use
*/}}
{{- define "api-gateway.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "api-gateway.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Keep direct numeric targets that reached the old process defaults on
upgrade. Other targetPorts can belong to a proxy and do not select bindings.
*/}}
{{- define "api-gateway.listenerPort" -}}
{{- $port := index . 0 -}}
{{- $target := get (default dict (index . 1)) (index . 2) -}}
{{- $legacy := index . 3 -}}
{{- if and (not (kindIs "string" $target)) (eq (int $target) $legacy) -}}
{{- $legacy -}}
{{- else -}}
{{- $port -}}
{{- end -}}
{{- end -}}

{{- define "api-gateway.listenerPorts" -}}
{{- $ports := .Values.ports -}}
{{- $publicTargets := .Values.externalService.targetPorts -}}
{{- if .Values.auth.trustHeaderBasedIdentity -}}
  {{- $publicTargets = dict -}}
{{- end -}}
rest: {{ include "api-gateway.listenerPort" (list $ports.rest $publicTargets "rest" 8080) }}
grpc: {{ include "api-gateway.listenerPort" (list $ports.grpc $publicTargets "grpc" 9090) }}
restInternal: {{ include "api-gateway.listenerPort" (list $ports.restInternal .Values.internalService.targetPorts "rest" 8081) }}
grpcInternal: {{ include "api-gateway.listenerPort" (list $ports.grpcInternal .Values.internalService.targetPorts "grpc" 9091) }}
{{- if and .Values.otel.enabled .Values.metricsTelemetry.enabled }}
  {{- $endpoint := .Values.metricsTelemetry.serverEndpoint }}
  {{- $portSuffix := regexFind ":[0-9]+$" $endpoint }}
  {{- $endpointHost := trimSuffix $portSuffix $endpoint }}
  {{- if or (eq $portSuffix "") (not (regexMatch `^([^\[\]:[:space:]]*|\[[^\[\][:space:]]+\])$` $endpointHost)) }}
    {{- fail "metricsTelemetry.serverEndpoint must be a TCP listen address with a numeric port, such as :9092 or [::]:9092" }}
  {{- end }}
  {{- $metricsBindPort := trimPrefix ":" $portSuffix | atoi }}
  {{- if or (lt $metricsBindPort 1) (gt $metricsBindPort 65535) }}
    {{- fail "metricsTelemetry.serverEndpoint port must be between 1 and 65535" }}
  {{- end }}
  {{- $host := trimAll "[]" $endpointHost | lower }}
  {{- $ip := regexReplaceAll "%[^%]+$" $host "" }}
  {{- $mapped := regexReplaceAll "^(0{0,4}:){2,5}ffff:" $ip "" }}
  {{- $ipv4Loopback := regexMatch "^127([.][0-9]{1,3}){3}$" $mapped }}
  {{- $mappedLoopback := and (ne $mapped $ip) (regexMatch "^7f[0-9a-f]{2}:[0-9a-f]{1,4}$" $mapped) }}
  {{- $ipv6Loopback := regexMatch "^[:0]+1$" $ip }}
  {{- $wildcard := or (eq $mapped "0.0.0.0") (regexMatch "^[:0]+$" $mapped) }}
  {{- $publicLoopback := or (eq $mapped "127.0.0.1") (and (ne $mapped $ip) (regexMatch "^7f00:0{0,3}1$" $mapped)) }}
  {{- $numericAddress := or (regexMatch "^[0-9]{1,3}([.][0-9]{1,3}){3}$" $ip) (and (contains ":" $ip) (regexMatch "^[0-9a-f:.]+$" $ip)) }}
metricsLocal: {{ or $ipv4Loopback $mappedLoopback $ipv6Loopback (eq (trimSuffix "." $host) "localhost") }}
metricsDistinctFromPublic: {{ and $numericAddress (not $wildcard) (not $publicLoopback) }}
metrics: {{ $metricsBindPort }}
{{- end }}
{{- end -}}

{{- define "api-gateway.validateListenerPorts" -}}
{{- $ports := .listeners -}}
{{- $active := dict "ports.restInternal" $ports.restInternal "ports.grpcInternal" $ports.grpcInternal -}}
{{- if .root.Values.externalService.enabled -}}
  {{- $_ := set $active "ports.rest" $ports.rest -}}
  {{- $_ := set $active "ports.grpc" $ports.grpc -}}
{{- end -}}
{{- $seen := dict -}}
{{- range $source, $port := $active -}}
  {{- $key := toString $port -}}
  {{- if hasKey $seen $key -}}
    {{- fail (printf "%s and %s both bind port %s" (get $seen $key) $source $key) -}}
  {{- end -}}
  {{- $_ := set $seen $key $source -}}
{{- end -}}
{{- with $ports.metrics -}}
  {{- $other := get $seen (toString .) -}}
  {{- if $other -}}
    {{- $trustedPublic := and $.root.Values.auth.trustHeaderBasedIdentity (or (eq $other "ports.rest") (eq $other "ports.grpc")) -}}
    {{- if not $trustedPublic -}}
      {{- fail (printf "metricsTelemetry.serverEndpoint and %s both bind port %v" $other .) -}}
    {{- else if not $ports.metricsDistinctFromPublic -}}
      {{- fail (printf "metricsTelemetry.serverEndpoint must use a distinct numeric address to share bind port %v with %s" . $other) -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/*
Use a numeric Service target when metrics share a port number with a gateway
listener. Kubernetes keys container ports by number and protocol.
*/}}
{{- define "api-gateway.metricsTargetPort" -}}
{{- $listeners := .listeners -}}
{{- $port := int $listeners.metrics -}}
{{- $internal := or (eq $port (int $listeners.restInternal)) (eq $port (int $listeners.grpcInternal)) -}}
{{- $public := and .root.Values.externalService.enabled (or (eq $port (int $listeners.rest)) (eq $port (int $listeners.grpc))) -}}
{{- if or $internal $public -}}
  {{- $port -}}
{{- else -}}
  {{- "metrics" -}}
{{- end -}}
{{- end -}}

{{- define "api-gateway.validate" -}}
{{/* The Service connects to the Pod IP, never to the gateway's loopback address. */}}
{{- if and .Values.auth.trustHeaderBasedIdentity .Values.externalService.enabled }}
{{- $targets := .Values.externalService.targetPorts | default dict }}
{{- $rest := toString .Values.ports.rest }}
{{- $grpc := toString .Values.ports.grpc }}
{{- range $protocol := list "rest" "grpc" }}
{{- $target := default $protocol (get $targets $protocol) | toString }}
{{- if or (eq $target "rest") (eq $target "grpc") (eq $target $rest) (eq $target $grpc) }}
{{- fail (printf "externalService.targetPorts.%s must target a distinct same-Pod proxy port when auth.trustHeaderBasedIdentity=true; %q targets a loopback-only gateway listener" $protocol $target) }}
{{- end }}
{{- end }}
{{- end }}
{{- if and .Values.auth.oidc.enabled .Values.auth.oidc.clientIdSecretName .Values.auth.oidc.clientId }}
{{- fail "auth.oidc.clientId and auth.oidc.clientIdSecretName are mutually exclusive" }}
{{- end }}
{{- if .Values.auth.kubernetes.enabled }}
{{- if eq (.Values.auth.kubernetes.audience | trim) "" }}
{{- fail "auth.kubernetes.audience is required when auth.kubernetes.enabled=true" }}
{{- end }}
{{- if eq (.Values.auth.kubernetes.expectedServiceAccount | trim) "" }}
{{- fail "auth.kubernetes.expectedServiceAccount is required when auth.kubernetes.enabled=true" }}
{{- end }}
{{- $serviceAccountName := include "api-gateway.serviceAccountName" . | trim }}
{{- if eq $serviceAccountName "default" }}
{{- fail "auth.kubernetes.enabled=true requires a named non-default ServiceAccount (set serviceAccount.create=true or serviceAccount.name)" }}
{{- end }}
{{- end }}
{{- $tlsSecretName := .Values.ingress.tls.secretName | trim }}
{{- if ne $tlsSecretName "" }}
{{- if or (not .Values.ingress.enabled) (eq (.Values.ingress.fqdn | trim) "") }}
{{- fail "ingress.tls.secretName requires ingress.enabled=true and ingress.fqdn" }}
{{- end }}
{{- if eq (default "ingress" ((.Values.global).routing).type) "gateway" }}
{{- fail "ingress.tls is only supported when global.routing.type is ingress" }}
{{- end }}
{{- end }}
{{- if .Values.ingress.tls.certManager.enabled }}
{{- if eq $tlsSecretName "" }}
{{- fail "ingress.tls.certManager.enabled=true requires ingress.tls.secretName" }}
{{- end }}
{{- if eq (.Values.ingress.tls.certManager.issuerRef.name | trim) "" }}
{{- fail "ingress.tls.certManager.issuerRef.name is required when ingress.tls.certManager.enabled=true" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "api-gateway.tokenReviewRoleName" -}}
{{- $base := include "api-gateway.fullname" . | trunc 23 | trimSuffix "-" -}}
{{- $namespace := .Release.Namespace | trunc 16 | trimSuffix "-" -}}
{{- $identity := printf "%s/%s/%s" (include "api-gateway.fullname" .) .Release.Name .Release.Namespace -}}
{{- $identityHash := sha256sum $identity | trunc 8 -}}
{{- printf "%s-tokenreviewer-%s-%s" $base $namespace $identityHash -}}
{{- end }}

{{/*
Create the name of the nvsentinel config map
*/}}
{{- define "api-gateway.nvsentinelConfigMapName" -}}
  {{- printf "%s-nvs-config" (include "api-gateway.fullname" .) -}}
{{- end -}}

{{/*
Common labels
*/}}
{{- define "api-gateway.labels" -}}
app.kubernetes.io/full-name: {{ include "api-gateway.fullname" . }}
helm.sh/chart: {{ include "api-gateway.chart" . }}
{{ include "api-gateway.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "api-gateway.selectorLabels" -}}
app.kubernetes.io/name: {{ include "api-gateway.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Fully qualified container image reference. Precedence for the registry
prefix: chart-local image.repository, else global.registry (shared
across all NVIDIA Recovery subcharts). Neither ships a default; an empty
registry yields a bare "name:tag" reference.
*/}}
{{- define "api-gateway.image" -}}
{{- $registry := default ((.Values.global).registry) .Values.image.repository -}}
{{- $tag := default (default $.Chart.Version ((.Values.global).appVersion)) .Values.image.tag -}}
{{- if $registry -}}
{{- printf "%s/%s:%s" $registry .Values.image.name $tag -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.name $tag -}}
{{- end -}}
{{- end -}}

{{/*
Renders a Service targetPort from a list of (targetPorts map, key, default
name). Falls back to the default name when the key is unset or empty. Port
names render as quoted strings and port numbers as integers.
*/}}
{{- define "api-gateway.targetPort" -}}
{{- $value := default (index . 2) (get (default dict (index . 0)) (index . 1)) -}}
{{- if kindIs "string" $value -}}{{ quote $value }}{{- else -}}{{ $value }}{{- end -}}
{{- end -}}
