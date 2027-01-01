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
Keep valid Service names stable. For longer names reserve 9 characters
for "-internal" and 9 for a separator and hash of the full gateway name
so releases sharing a prefix can coexist in one namespace.
*/}}
{{- define "api-gateway.internalServiceName" -}}
  {{- $name := include "api-gateway.fullname" . -}}
  {{- if gt (len $name) 54 -}}
    {{- $name = printf "%s-%s" ($name | trunc 45 | trimSuffix "-") ($name | sha256sum | trunc 8) -}}
  {{- end -}}
  {{- printf "%s-internal" $name -}}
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
