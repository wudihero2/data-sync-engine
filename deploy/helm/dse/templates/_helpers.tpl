{{/*
Validate coordination and state store modes.
*/}}
{{- define "dse.metaMode" -}}
{{- if .Values.metaStore.mode -}}{{ .Values.metaStore.mode }}{{- else if eq .Values.coordination.mode "k8s" -}}doris{{- else -}}pg{{- end -}}
{{- end -}}

{{- define "dse.auditMode" -}}
{{- default (include "dse.metaMode" .) .Values.auditStore.mode -}}
{{- end -}}

{{/*
"true" when any role (coordination, metaStore, auditStore, stateStore) uses the given backend.
Call with (dict "ctx" . "store" "pg").
*/}}
{{- define "dse.uses" -}}
{{- $c := .ctx -}}
{{- $modes := list (include "dse.metaMode" $c) (include "dse.auditMode" $c) $c.Values.stateStore.mode -}}
{{- if eq .store "pg" -}}{{- $modes = append $modes $c.Values.coordination.mode -}}{{- end -}}
{{- if has .store $modes -}}true{{- end -}}
{{- end -}}

{{- define "dse.validateValues" -}}
{{- if and (ne .Values.coordination.mode "pg") (ne .Values.coordination.mode "k8s") -}}
{{- fail (printf "coordination.mode must be 'pg' or 'k8s', got '%s' ('local' is the single-node SQLite mode for one host with docker or bare metal, not for this chart)" .Values.coordination.mode) -}}
{{- end -}}
{{- $roles := dict "metaStore.mode" (include "dse.metaMode" .) "auditStore.mode" (include "dse.auditMode" .) "stateStore.mode" .Values.stateStore.mode -}}
{{- range $role := list "metaStore.mode" "auditStore.mode" "stateStore.mode" -}}
{{- $m := get $roles $role -}}
{{- if or (eq $m "sqlite") (eq $m "local") -}}
{{- fail (printf "%s=%s is single-node only: the chart runs the server and the workers in separate pods (and k8s mode on several), which cannot share one SQLite file or process memory; use pg, doris or s3" $role $m) -}}
{{- end -}}
{{- if not (has $m (list "pg" "doris" "s3")) -}}
{{- fail (printf "%s must be 'pg', 'doris', or 's3', got '%s'" $role $m) -}}
{{- end -}}
{{- end -}}
{{- if eq .Values.coordination.mode "k8s" -}}
{{- if not .Values.coordination.k8s.rpcSecret.existingSecret -}}
{{- fail "coordination.k8s.rpcSecret.existingSecret is required in k8s mode" -}}
{{- end -}}
{{- if ge (int .Values.coordination.k8s.renewDeadlineSeconds) (int .Values.coordination.k8s.leaseDurationSeconds) -}}
{{- fail "coordination.k8s.renewDeadlineSeconds must be strictly less than leaseDurationSeconds" -}}
{{- end -}}
{{- end -}}
{{- if and (include "dse.uses" (dict "ctx" . "store" "pg")) (not .Values.secrets.postgres.existingSecret) -}}
{{- fail "secrets.postgres.existingSecret is required: a store uses pg (DSE_PG_URL), whatever the coordination mode" -}}
{{- end -}}
{{- if and (include "dse.uses" (dict "ctx" . "store" "doris")) (not .Values.secrets.doris.enabled) -}}
{{- fail "secrets.doris.enabled is required when a store uses doris (server and workers read the Doris password from it)" -}}
{{- end -}}
{{- if include "dse.uses" (dict "ctx" . "store" "s3") -}}
{{- if not .Values.secrets.s3.existingSecret -}}
{{- fail "secrets.s3.existingSecret is required when a store uses s3" -}}
{{- end -}}
{{- if or (not .Values.secrets.s3.endpoint) (not .Values.secrets.s3.bucket) -}}
{{- fail "secrets.s3.endpoint and secrets.s3.bucket are required when a store uses s3" -}}
{{- end -}}
{{- end -}}
{{- /* Single-writer meta backends: only k8s mode has a leader to route their writes through. */ -}}
{{- if eq .Values.coordination.mode "pg" -}}
{{- range $pair := list (list "metaStore" (include "dse.metaMode" .)) (list "auditStore" (include "dse.auditMode" .)) -}}
{{- $role := index $pair 0 -}}{{- $m := index $pair 1 -}}
{{- $single := or (eq $m "doris") (and (eq $m "s3") (not $.Values.metaStore.s3.conditionalWrites)) -}}
{{- if and $single (or (ne (int $.Values.server.replicas) 1) (ne (int $.Values.worker.replicas) 1) $.Values.keda.enabled) -}}
{{- fail (printf "%s.mode=%s%s with coordination.mode=pg allows only one writer and pg mode has no leader to route meta writes through, so server.replicas and worker.replicas must be 1 (and keda.enabled false); for several replicas use coordination.mode=k8s (writes go through the leader), metaStore.mode=pg, or s3 with conditional writes (scripts/s3-cas-check.sh)" $role $m (ternary " without conditional writes" "" (eq $m "s3"))) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $cookieSecure := toString .Values.server.cookieSecure -}}
{{- if and (ne $cookieSecure "") (ne $cookieSecure "true") (ne $cookieSecure "false") -}}
{{- fail (printf "server.cookieSecure must be empty, true or false, got '%s'" $cookieSecure) -}}
{{- end -}}
{{- if .Values.server.oidc.enabled -}}
{{- if not (include "dse.publicUrl" .) -}}
{{- fail "OIDC needs a public URL for its redirect URI: set server.publicUrl or server.ingress.host" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "dse.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "dse.fullname" -}}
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

{{- define "dse.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "dse.labels" -}}
helm.sh/chart: {{ include "dse.chart" . }}
app.kubernetes.io/name: {{ include "dse.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "dse.selectorLabels" -}}
app.kubernetes.io/name: {{ include "dse.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "dse.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "dse.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "dse.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{- define "dse.automountSaToken" -}}
{{- if not (kindIs "invalid" .Values.serviceAccount.automountServiceAccountToken) -}}
{{- .Values.serviceAccount.automountServiceAccountToken -}}
{{- else if eq .Values.coordination.mode "k8s" -}}
true
{{- else -}}
false
{{- end -}}
{{- end -}}

{{/*
Common Downward API + coordination + stateStore environment variables shared by
server and worker pods. All credentials come strictly from SecretKeyRef.
*/}}
{{- define "dse.commonEnv" -}}
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: POD_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: POD_IP
  valueFrom:
    fieldRef:
      fieldPath: status.podIP
- name: DSE_COORD_MODE
  value: {{ .Values.coordination.mode | quote }}
- name: DSE_STATE_STORE_MODE
  value: {{ .Values.stateStore.mode | quote }}
- name: DSE_META_STORE_MODE
  value: {{ include "dse.metaMode" . | quote }}
- name: DSE_AUDIT_STORE_MODE
  value: {{ include "dse.auditMode" . | quote }}
{{- if include "dse.uses" (dict "ctx" . "store" "pg") }}
# The worker reads the URL through this reference, the server from DSE_PG_URL directly.
- name: DSE_PG_URL_SECRET_REF
  value: "env:DSE_PG_URL"
- name: DSE_PG_URL
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.postgres.existingSecret }}
      key: {{ .Values.secrets.postgres.urlKey }}
{{- end }}
{{- if eq .Values.coordination.mode "pg" }}
- name: DSE_STORE_MODE
  value: "pg"
{{- else if eq .Values.coordination.mode "k8s" }}
- name: DSE_K8S_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: DSE_K8S_LEASE_NAME
  value: {{ .Values.coordination.k8s.leaseName | quote }}
- name: DSE_K8S_LEASE_DURATION_SECS
  value: {{ .Values.coordination.k8s.leaseDurationSeconds | quote }}
- name: DSE_K8S_RENEW_DEADLINE_SECS
  value: {{ .Values.coordination.k8s.renewDeadlineSeconds | quote }}
- name: DSE_K8S_RETRY_PERIOD_SECS
  value: {{ .Values.coordination.k8s.retryPeriodSeconds | quote }}
- name: DSE_K8S_RPC_BIND
  value: "$(POD_IP):{{ .Values.coordination.k8s.rpcPort }}"
- name: DSE_K8S_RPC_ADVERTISE_ADDR
  value: "http://$(POD_IP):{{ .Values.coordination.k8s.rpcPort }}"
- name: DSE_K8S_RPC_SECRET
  valueFrom:
    secretKeyRef:
      name: {{ .Values.coordination.k8s.rpcSecret.existingSecret }}
      key: {{ .Values.coordination.k8s.rpcSecret.key }}
{{- end }}
{{- if include "dse.uses" (dict "ctx" . "store" "doris") }}
{{- with .Values.stateStore.doris }}
{{- if .host }}
- name: DSE_DORIS_MYSQL_HOST
  value: {{ .host | quote }}
{{- end }}
{{- if .port }}
- name: DSE_DORIS_MYSQL_PORT
  value: {{ .port | quote }}
{{- end }}
{{- if .user }}
- name: DSE_DORIS_USER
  value: {{ .user | quote }}
{{- end }}
- name: DSE_DORIS_META_DB
  value: {{ .metaDb | default "dse_meta" | quote }}
- name: DSE_DORIS_PASSWORD_SECRET_REF
  # Passwordless Doris users are allowed (empty secret value).
  value: "env-allow-empty:DSE_DORIS_PASSWORD"
{{- end }}
{{- end }}
{{- if or .Values.secrets.s3.enabled (include "dse.uses" (dict "ctx" . "store" "s3")) }}
- name: DSE_S3_META_PREFIX
  value: {{ .Values.metaStore.s3.prefix | quote }}
- name: DSE_S3_ENDPOINT
  value: {{ .Values.secrets.s3.endpoint | quote }}
- name: DSE_S3_BUCKET
  value: {{ .Values.secrets.s3.bucket | quote }}
- name: DSE_S3_REGION
  value: {{ .Values.secrets.s3.region | quote }}
- name: DSE_S3_PATH_STYLE
  value: {{ .Values.secrets.s3.pathStyle | quote }}
- name: DSE_S3_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.s3.existingSecret }}
      key: {{ .Values.secrets.s3.accessKeyKey }}
- name: DSE_S3_SECRET_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.s3.existingSecret }}
      key: {{ .Values.secrets.s3.secretKeyKey }}
{{- end }}
{{- end -}}

{{/*
Public URL of the console: server.publicUrl, else derived from the ingress host and TLS.
*/}}
{{- define "dse.publicUrl" -}}
{{- if .Values.server.publicUrl -}}
{{- .Values.server.publicUrl -}}
{{- else if and .Values.server.ingress.enabled .Values.server.ingress.host -}}
{{- if .Values.server.ingress.tls.enabled -}}https://{{- else -}}http://{{- end -}}{{ .Values.server.ingress.host }}
{{- end -}}
{{- end -}}

{{/*
OIDC role map rendered as "value=role,value=role" (order is precedence).
*/}}
{{- define "dse.oidcRoleMap" -}}
{{- $out := list -}}
{{- range .Values.server.oidc.roleMap -}}
{{- $out = append $out (printf "%s=%s" .value .role) -}}
{{- end -}}
{{- join "," $out -}}
{{- end -}}
